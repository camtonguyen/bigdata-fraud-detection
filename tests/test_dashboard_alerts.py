"""T22 — message fraud-alerts cho dashboard: cảnh báo giả đúng contract, KPI, đếm theo phút."""
import json
import random
from datetime import datetime, timezone

import pytest

pytest.importorskip("pandas")  # CI chỉ cài pyspark/pytest/ruff: chạy đầy đủ ở local (make test)
from src.dashboard.alerts import ALERT_FIELDS, fake_alert, kpis, per_minute, to_frame


def test_alert_fields_match_streaming_sink():
    pytest.importorskip("pyspark")
    from src.streaming.sinks import ALERT_FIELDS as SINK_FIELDS
    assert ALERT_FIELDS == SINK_FIELDS


def test_fake_alert_matches_contract():
    a = fake_alert(random.Random(0), now=datetime(2026, 12, 14, 8, 0, 1, tzinfo=timezone.utc), step=25)
    assert list(a) == ALERT_FIELDS
    assert a["event_time"] == "2026-01-02T01:00:00Z" and a["processed_time"] == "2026-12-14T08:00:01Z"
    assert a["type"] in ("TRANSFER", "CASH_OUT") and a["is_fraud_pred"] == 1 and a["reason"] == "high_hybrid_score"
    assert 0 <= a["ae_score"] <= 1 and 0 <= a["hybrid_score"] <= 1 and 0 < a["amount"] <= 1e7
    assert json.loads(json.dumps(a)) == a


def test_kpis_and_per_minute():
    alerts = [dict(fake_alert(random.Random(i)), amount=100.0, hybrid_score=s, isFraud=f,
                   processed_time=t)
              for i, (s, f, t) in enumerate([(0.6, 1, "2026-12-14T08:00:05Z"), (0.8, 0, "2026-12-14T08:00:50Z"),
                                             (1.0, 1, "2026-12-14T08:02:10Z")])]
    df = to_frame(alerts)
    assert kpis(df) == {"count": 3, "amount": 300.0, "mean_score": pytest.approx(0.8), "precision": pytest.approx(2 / 3)}
    m = per_minute(df)
    assert list(m["alerts"]) == [2, 0, 1]  # có cả phút 08:01 không có cảnh báo


def test_empty_and_missing_fields_do_not_crash():
    assert kpis(to_frame([]))["count"] == 0 and per_minute(to_frame([])).empty
    df = to_frame([{"tx_id": "x", "amount": "12.5"}])  # message thiếu trường: cột vẫn đủ, giá trị NaN
    assert list(df.columns) == ALERT_FIELDS and df["amount"].item() == 12.5
