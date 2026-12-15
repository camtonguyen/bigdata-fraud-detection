"""T22 (Phúc) — Xử lý message fraud-alerts cho dashboard (data contract mục 2) và sinh cảnh báo giả.

Tách khỏi app.py để test được mà không cần Streamlit hay Kafka.
"""
import random
import uuid
from datetime import datetime, timedelta, timezone

import pandas as pd

# Trường của message fraud-alerts, đúng thứ tự ALERT_FIELDS trong src/streaming/sinks.py (không import để khỏi kéo pyspark)
ALERT_FIELDS = ["tx_id", "event_time", "step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
                "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud",
                "ae_score", "hybrid_score", "is_fraud_pred", "reason", "processed_time"]
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
START_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)  # mặc định --start-time của producer


def fake_alert(rng: random.Random, now: datetime | None = None, step: int | None = None) -> dict:
    """Một message fraud-alerts giả, đủ trường và đúng kiểu như contract (dùng khi chưa có Kafka/streaming)."""
    now = now or datetime.now(timezone.utc)
    step = step or rng.randint(1, 743)
    amount = round(min(rng.lognormvariate(13, 1.2), 1e7), 2)  # gian lận PaySim bị chặn ở 10 triệu
    transfer = rng.random() < 0.5
    old_dest = 0.0 if transfer else round(rng.uniform(0, 2e6), 2)
    return {
        "tx_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "event_time": (START_TIME + timedelta(hours=step)).strftime(TS_FORMAT),
        "step": step, "type": "TRANSFER" if transfer else "CASH_OUT", "amount": amount,
        "nameOrig": f"C{rng.randint(10**8, 2 * 10**9)}", "oldbalanceOrg": amount, "newbalanceOrig": 0.0,
        "nameDest": f"C{rng.randint(10**8, 2 * 10**9)}", "oldbalanceDest": old_dest,
        "newbalanceDest": old_dest if transfer else round(old_dest + amount, 2),
        "isFraud": int(rng.random() < 0.9), "isFlaggedFraud": 0,
        "ae_score": round(rng.uniform(0.3, 1.0), 4), "hybrid_score": round(rng.uniform(0.6, 1.0), 4),
        "is_fraud_pred": 1, "reason": "high_hybrid_score", "processed_time": now.strftime(TS_FORMAT),
    }


def to_frame(alerts: list[dict]) -> pd.DataFrame:
    """Danh sách message → DataFrame đủ cột contract; thời gian thành datetime UTC, số thành float."""
    df = pd.DataFrame(alerts).reindex(columns=ALERT_FIELDS)
    for c in ("event_time", "processed_time"):
        df[c] = pd.to_datetime(df[c], utc=True, errors="coerce")
    for c in ("amount", "ae_score", "hybrid_score"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def kpis(df: pd.DataFrame) -> dict:
    """Số cảnh báo, tổng tiền nghi gian lận, điểm hybrid trung bình, tỷ lệ cảnh báo đúng (theo nhãn isFraud)."""
    if df.empty:
        return {"count": 0, "amount": 0.0, "mean_score": None, "precision": None}
    return {"count": len(df), "amount": float(df["amount"].sum()), "mean_score": float(df["hybrid_score"].mean()),
            "precision": float(pd.to_numeric(df["isFraud"], errors="coerce").mean())}


def per_minute(df: pd.DataFrame) -> pd.DataFrame:
    """Số cảnh báo theo phút của processed_time (lúc Spark chấm điểm), có cả phút không có cảnh báo."""
    if df.empty or df["processed_time"].isna().all():
        return pd.DataFrame({"minute": pd.Series(dtype="datetime64[ns, UTC]"), "alerts": pd.Series(dtype=int)})
    s = df.set_index("processed_time").resample("1min").size()
    return s.rename("alerts").rename_axis("minute").reset_index()
