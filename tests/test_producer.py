"""T18 — message của producer đúng data contract mục 1 (không cần Kafka)."""
import argparse
import csv
import io
import json
import time

import pytest

pytest.importorskip("pyspark")  # PAYSIM_SCHEMA dùng kiểu của pyspark
from src.producer.paysim_producer import CASTS, parse_start_time, replay, to_message

START = parse_start_time("2026-01-01T00:00:00Z")
CSV_TEXT = """step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud
1,TRANSFER,181.0,C1305486145,181.0,0.0,C553264065,0.0,0.0,1,0
1,PAYMENT,9839.64,C1231006815,170136.0,160296.36,M1979787155,0.0,0.0,0,0
25,CASH_OUT,229133.94,C905080434,15325.0,0.0,C476402209,5083.0,51513.44,0,0
"""


class FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))


def rows():
    return list(csv.DictReader(io.StringIO(CSV_TEXT)))


def test_message_matches_contract_example():
    msg = to_message(rows()[0], START)
    assert msg.pop("tx_id")
    assert msg == {"event_time": "2026-01-01T01:00:00Z", "step": 1, "type": "TRANSFER", "amount": 181.0,
                   "nameOrig": "C1305486145", "oldbalanceOrg": 181.0, "newbalanceOrig": 0.0,
                   "nameDest": "C553264065", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
                   "isFraud": 1, "isFlaggedFraud": 0}
    assert all(type(msg[c]) is t for c, t in CASTS.items())  # số là number, không phải chuỗi
    assert json.loads(json.dumps(msg)) == msg


def test_event_time_hour_matches_step():
    assert to_message(rows()[2], START)["event_time"] == "2026-01-02T01:00:00Z"  # step 25 → 25 % 24 = 1 giờ


def test_start_time_must_be_midnight_utc():
    assert parse_start_time("2026-01-01T07:00:00+07:00") == START
    assert parse_start_time("2026-01-01") == START
    with pytest.raises(argparse.ArgumentTypeError):
        parse_start_time("2026-01-01T08:00:00Z")


def test_replay_key_limit_and_unique_tx_id():
    p = FakeProducer()
    assert replay(p, rows(), "transactions", START, limit=2) == 2
    assert [(t, k) for t, k, _ in p.sent] == [("transactions", b"C1305486145"), ("transactions", b"C1231006815")]
    assert len({v["tx_id"] for _, _, v in p.sent}) == 2


def test_replay_rejects_file_not_sorted_by_step():
    with pytest.raises(SystemExit):
        replay(FakeProducer(), rows()[::-1], "transactions", START)


def test_rate_limits_average_speed():
    t0 = time.monotonic()
    replay(FakeProducer(), rows(), "transactions", START, rate=20)  # message thứ 3 gửi sau 2/20 = 0,1 s
    assert time.monotonic() - t0 >= 0.09
