"""T27 (Phúc, hỗ trợ: Hoà) — Kiểm thử end-to-end: Producer → Kafka → Spark Streaming → Parquet/Hive + topic fraud-alerts.

Không chạy trong `make test`/CI vì cần hạ tầng đang chạy. Cách chạy:
    make up && make topics
    make stream          # để chạy ở terminal khác; `make stream SCORE_MODE=dummy` để ép điểm giả
    make e2e
Mỗi lần chạy phát 2.000 giao dịch giả với --start-time riêng ở năm 2090 trở đi, nên partition `dt`
của lần chạy không lẫn với dữ liệu khác và chạy lại nhiều lần được.
"""
import json
import os
import random
import subprocess
import time
from datetime import datetime, timedelta, timezone

import pytest

from src.common.config import KAFKA_BOOTSTRAP, ROOT, TOPIC_ALERTS, TOPIC_TX

pytestmark = pytest.mark.skipif(os.getenv("E2E") != "1", reason="cần hạ tầng đang chạy: chạy bằng `make e2e`")

COMPOSE = ["docker", "compose", "-f", str(ROOT / "infra" / "docker-compose.yml")]
N_STEPS, PER_STEP = 20, 100
SCORED_TYPES = ("TRANSFER", "CASH_OUT")  # streaming chỉ chấm điểm hai loại này
TIMEOUT = int(os.getenv("E2E_TIMEOUT", "300"))  # giây chờ streaming ghi xong


def synthetic_rows(rng: random.Random) -> list[dict]:
    """Dòng CSV giả theo cột PaySim (chuỗi, như csv.DictReader), đã sắp theo step."""
    rows = []
    for step in range(1, N_STEPS + 1):
        for _ in range(PER_STEP):
            t = rng.choice(["TRANSFER", "CASH_OUT", "CASH_OUT", "PAYMENT", "CASH_IN", "DEBIT"])
            fraud = int(t in SCORED_TYPES and rng.random() < 0.05)
            amount = round(rng.uniform(10, 2e5), 2)
            old = amount if fraud else round(rng.uniform(0, 3e5), 2)
            rows.append({"step": str(step), "type": t, "amount": str(amount), "nameOrig": f"C{rng.randint(1, 10**9)}",
                         "oldbalanceOrg": str(old), "newbalanceOrig": str(round(max(old - amount, 0), 2)),
                         "nameDest": f"C{rng.randint(1, 10**9)}", "oldbalanceDest": "0.0",
                         "newbalanceDest": "0.0" if fraud else str(amount), "isFraud": str(fraud),
                         "isFlaggedFraud": "0"})
    return rows


class Recorder:
    """Bọc KafkaProducer để ghi lại message đã gửi (lấy tx_id, type)."""

    def __init__(self, producer):
        self.producer, self.sent = producer, []

    def send(self, topic, key, value):
        self.sent.append(value)
        return self.producer.send(topic, key=key, value=value)


def parquet_counts(dt_from: str, dt_to: str) -> dict:
    cmd = COMPOSE + ["exec", "-T", "-u", "root", "-e", "PYTHONPATH=/opt/app", "spark-master", "spark-submit",
                     "--conf", "spark.jars.ivy=/tmp/.ivy2", "/opt/app/tests/e2e_count_parquet.py", dt_from, dt_to]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=300, check=False)
    line = next((x for x in out.stdout.splitlines() if x.startswith("E2E_RESULT ")), None)
    if line is None:
        raise AssertionError(f"Đếm Parquet trong spark-master lỗi:\n{out.stderr[-3000:]}")
    return json.loads(line.removeprefix("E2E_RESULT "))


@pytest.fixture(scope="module")
def run():
    from kafka import KafkaConsumer, KafkaProducer, TopicPartition

    from src.producer.paysim_producer import replay

    rng = random.Random()
    start = datetime(2090, 1, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 3650))
    dt_from = (start + timedelta(hours=1)).strftime("%Y-%m-%d")
    dt_to = (start + timedelta(hours=N_STEPS)).strftime("%Y-%m-%d")

    # Đánh dấu cuối topic fraud-alerts trước khi gửi: chỉ đọc cảnh báo của lần chạy này
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=None,
                             value_deserializer=lambda v: json.loads(v.decode()))
    tps = [TopicPartition(TOPIC_ALERTS, p) for p in consumer.partitions_for_topic(TOPIC_ALERTS) or []]
    assert tps, f"chưa có topic {TOPIC_ALERTS}: chạy `make topics`"
    consumer.assign(tps)
    consumer.seek_to_end(*tps)
    for tp in tps:
        consumer.position(tp)

    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP, value_serializer=lambda v: json.dumps(v).encode())
    rec = Recorder(producer)
    t0 = time.monotonic()
    sent = replay(rec, synthetic_rows(rng), TOPIC_TX, start, rate=500)
    producer.flush()
    scored = {m["tx_id"] for m in rec.sent if m["type"] in SCORED_TYPES}
    print(f"\n[e2e] gửi {sent} giao dịch ({len(scored)} TRANSFER/CASH_OUT), dt {dt_from}..{dt_to}")

    alerts, counts = [], {}
    while time.monotonic() - t0 < TIMEOUT:
        for batch in consumer.poll(timeout_ms=1000).values():
            alerts += [r.value for r in batch]
        counts = parquet_counts(dt_from, dt_to)
        print(f"[e2e] {time.monotonic() - t0:.0f}s: predictions {counts['predictions']['tx']}/{len(scored)}, "
              f"cảnh báo Kafka {len(alerts)}")
        if counts["predictions"]["tx"] >= len(scored):
            break
    for _ in range(10):  # cảnh báo của micro-batch cuối có thể đến sau khi Parquet đã ghi
        for batch in consumer.poll(timeout_ms=1000).values():
            alerts += [r.value for r in batch]
    consumer.close()
    producer.close()
    return {"sent": rec.sent, "scored": scored, "alerts": alerts, "counts": counts}


def test_every_scored_transaction_lands_in_predictions(run):
    p = run["counts"]["predictions"]
    assert p["tx"] == len(run["scored"]), "thiếu giao dịch trong predictions (streaming chưa chạy, hoặc hết thời gian chờ?)"
    assert p["rows"] >= p["tx"]  # foreachBatch at-least-once: có thể trùng khi job khởi động lại


def test_alerts_follow_contract_and_agree_with_hive(run):
    from src.streaming.sinks import ALERT_FIELDS

    alerts = run["alerts"]
    assert all(list(a) == ALERT_FIELDS for a in alerts), "message fraud-alerts sai trường/thứ tự (contract mục 2)"
    assert all(a["is_fraud_pred"] == 1 and a["tx_id"] in run["scored"] for a in alerts)
    in_kafka = len({a["tx_id"] for a in alerts})
    counts = run["counts"]
    # Cùng một quyết định cảnh báo phải xuất hiện như nhau ở 3 nơi (đều đếm theo tx_id riêng)
    assert in_kafka == counts["fraud_alerts"]["tx"] == counts["predictions"]["alerts"]
    print(f"\n[e2e] {in_kafka} cảnh báo khớp giữa topic, bảng fraud_alerts và predictions")


def test_latency_is_recorded(run):
    p50, p95 = run["counts"]["predictions"]["latency_ms_p50_p95"]
    assert 0 < p50 <= p95
    print(f"\n[e2e] latency processed_time − kafka_ts: p50 {p50} ms, p95 {p95} ms (500 tx/s, chỉ để tham khảo; đo chuẩn ở T26)")
