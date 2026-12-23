"""T20 — cột/JSON đúng data contract và foreachBatch ghi Parquet (không cần Kafka/HDFS)."""
import json
import os
import subprocess
import sys
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.models.registry import score
from src.streaming.sinks import (
    ALERT_FIELDS,
    alert_messages,
    alerts_only,
    fraud_alerts_frame,
    predictions_frame,
    write_batch,
)

PRED_COLS = ["tx_id", "step", "type", "amount", "ae_score", "hybrid_score", "is_fraud_pred",
             "is_fraud_label", "event_time", "processed_time", "kafka_ts", "dt"]
ALERT_COLS = ["tx_id", "nameOrig", "nameDest", "amount", "hybrid_score", "reason", "alert_time",
              "dt"]


@pytest.fixture(scope="module")
def spark():
    if subprocess.run(["java", "-version"], check=False, capture_output=True).returncode != 0:
        pytest.skip("Java not installed (CI runs this test)")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (SparkSession.builder.master("local[1]").appName("test-sinks")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def scored(spark):
    ev = datetime(2026, 1, 1, 1, 0, 0)
    proc = datetime(2026, 12, 6, 8, 0, 1)
    kts = datetime(2026, 12, 6, 8, 0, 0)
    base = ("TRANSFER", 181.0, "C1", 181.0, 0.0, "C2", 0.0, 0.0)
    rows = [("a", ev, 1) + base + (1, 0, 0.81, 0.92, 1, proc, kts, 9.0, 3.0, 1, 1),
            ("b", ev, 1) + base + (0, 0, 0.10, 0.05, 0, proc, kts, 9.0, 3.0, 1, 1)]
    schema = ("tx_id string, event_time timestamp, step int, type string, amount double, "
              "nameOrig string, oldbalanceOrg double, newbalanceOrig double, nameDest string, "
              "oldbalanceDest double, newbalanceDest double, isFraud int, isFlaggedFraud int, "
              "ae_score double, hybrid_score double, is_fraud_pred int, processed_time timestamp, "
              "kafka_ts timestamp, errorBalanceOrig double, errorBalanceDest double, "
              "is_transfer int, hour_of_day int")
    return spark.createDataFrame(rows, schema)


def test_predictions_columns_match_hive(scored):
    df = predictions_frame(scored)
    assert df.columns == PRED_COLS
    r = {x["tx_id"]: x for x in df.collect()}
    assert r["a"]["is_fraud_label"] == 1 and r["a"]["dt"] == "2026-01-01"


def test_alerts_only_flagged_and_hive_columns(scored):
    alerts = alerts_only(scored)
    assert [r["tx_id"] for r in alerts.collect()] == ["a"]
    assert fraud_alerts_frame(alerts).columns == ALERT_COLS


def test_alert_message_has_exact_contract_fields(scored):
    msg = alert_messages(alerts_only(scored)).collect()
    assert len(msg) == 1 and msg[0]["key"] == "C1"
    value = json.loads(msg[0]["value"])
    assert list(value) == ALERT_FIELDS  # không có trường ngoài contract (feature, kafka_ts…)
    assert value["reason"] == "high_hybrid_score" and value["is_fraud_pred"] == 1
    assert value["event_time"].startswith("2026-01-01T01:00:00") and value["event_time"].endswith("Z")


def test_write_batch_writes_parquet(spark, scored, tmp_path):
    write_batch(scored, 0, curated_path=str(tmp_path), kafka_bootstrap=None)
    pred = spark.read.parquet(str(tmp_path / "predictions"))
    alerts = spark.read.parquet(str(tmp_path / "fraud_alerts"))
    assert pred.count() == 2 and alerts.count() == 1
    assert (tmp_path / "predictions" / "dt=2026-01-01").is_dir()


def test_dummy_score_consistent_after_alert_filter(spark):
    """#75: ở chế độ giả, cảnh báo sau khi lọc phải giữ đúng điểm đã quyết định cảnh báo."""
    df = spark.range(20000).select(F.concat(F.lit("tx-"), F.col("id").cast("string")).alias("tx_id"))
    scored = score(df.repartition(4), dummy=True)
    alerts = alerts_only(scored.repartition(3)).collect()
    assert 100 < len(alerts) < 300  # khoảng 1% giao dịch
    assert all(r["hybrid_score"] > 0.99 and r["hybrid_score"] == r["ae_score"] for r in alerts)
    again = {r["tx_id"]: r["hybrid_score"] for r in score(df.repartition(7), dummy=True).collect()}
    assert all(again[r["tx_id"]] == r["hybrid_score"] for r in alerts)  # cùng tx_id luôn cùng điểm
