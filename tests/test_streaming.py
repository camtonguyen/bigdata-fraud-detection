"""T19 — parse message Kafka và chấm điểm (chạy dạng batch, không cần Kafka)."""
import json
import os
import subprocess
import sys
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

from src.common.schema import PAYSIM_SCHEMA
from src.streaming.fraud_stream import parse_transactions, score_stream, use_dummy

MSG = {"tx_id": "7b0f9f0e-5c1a-4d6e-9a53-1f2b6c1d0a11", "event_time": "2026-01-01T01:00:00Z",
       "step": 1, "type": "TRANSFER", "amount": 181.0, "nameOrig": "C1305486145",
       "oldbalanceOrg": 181.0, "newbalanceOrig": 0.0, "nameDest": "C553264065",
       "oldbalanceDest": 0.0, "newbalanceDest": 0.0, "isFraud": 1, "isFlaggedFraud": 0}


@pytest.fixture(scope="module")
def spark():
    if subprocess.run(["java", "-version"], check=False, capture_output=True).returncode != 0:
        pytest.skip("Java not installed (CI runs this test)")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (SparkSession.builder.master("local[1]").appName("test-stream")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield s
    s.stop()


def kafka_df(spark, messages):
    ts = datetime(2026, 12, 6, 8, 0, 0)
    rows = [(json.dumps(m).encode() if isinstance(m, dict) else m, ts) for m in messages]
    return spark.createDataFrame(rows, "value binary, timestamp timestamp")


def test_parse_keeps_contract_fields_and_kafka_ts(spark):
    payment = dict(MSG, tx_id="t2", type="PAYMENT")
    out = parse_transactions(kafka_df(spark, [MSG, payment, b"not json"])).collect()
    assert len(out) == 2  # message hỏng bị bỏ
    r = out[0].asDict()
    assert set(PAYSIM_SCHEMA.fieldNames()) <= set(r)
    assert r["tx_id"] == MSG["tx_id"] and r["amount"] == 181.0 and r["isFraud"] == 1
    assert r["event_time"] == datetime(2026, 1, 1, 1, 0, 0)
    assert r["kafka_ts"] == datetime(2026, 12, 6, 8, 0, 0)


def test_parse_drops_messages_with_bad_numbers(spark):
    bad_amount = dict(MSG, tx_id="t3", amount="abc")  # sai kiểu → from_json trả null
    no_balance = {k: v for k, v in MSG.items() if k != "oldbalanceOrg"}
    out = parse_transactions(kafka_df(spark, [MSG, bad_amount, no_balance])).collect()
    assert [r["tx_id"] for r in out] == [MSG["tx_id"]]


def test_tx_schema_does_not_mutate_paysim_schema():
    assert "tx_id" not in PAYSIM_SCHEMA.fieldNames()


def test_score_stream_dummy_adds_score_columns(spark):
    payment = dict(MSG, tx_id="t2", type="PAYMENT")
    out = score_stream(parse_transactions(kafka_df(spark, [MSG, payment])), dummy=True).collect()
    assert [r["tx_id"] for r in out] == [MSG["tx_id"]]  # chỉ TRANSFER/CASH_OUT được chấm
    r = out[0]
    assert 0.0 <= r["hybrid_score"] <= 1.0 and 0.0 <= r["ae_score"] <= 1.0
    assert r["is_fraud_pred"] in (0, 1)
    assert r["processed_time"] is not None and r["kafka_ts"] is not None


def test_use_dummy_modes(tmp_path):
    assert use_dummy("dummy", str(tmp_path)) is True
    assert use_dummy("model", str(tmp_path)) is False
    assert use_dummy("auto", str(tmp_path)) is True  # registry rỗng
    (tmp_path / "vtest").mkdir()  # không đúng dạng vNNN
    assert use_dummy("auto", str(tmp_path)) is True
    (tmp_path / "v001").mkdir()
    assert use_dummy("auto", str(tmp_path)) is False
