"""T20 (Hoà) — Một query foreachBatch: ghi predictions + fraud_alerts (Parquet trên HDFS/Hive)
và gửi cảnh báo sang topic fraud-alerts. Checkpoint trên HDFS để phục hồi khi lỗi.

Đúng docs/data_contract.md mục 2 (message fraud-alerts) và mục 3 (bảng Hive):
- predictions: mọi giao dịch đã chấm điểm; fraud_alerts + topic: chỉ `is_fraud_pred = 1`.
- Sink không tự so ngưỡng: ngưỡng chỉ nằm trong score().
- foreachBatch là at-least-once: nếu job chết giữa micro-batch, batch đó có thể ghi lại khi chạy lại.
"""
from functools import partial

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import (
    CHECKPOINT_PATH,
    CURATED_PATH,
    KAFKA_BOOTSTRAP,
    TOPIC_ALERTS,
)

# Thứ tự trường của message transactions (mục 1) — giữ nguyên trong message fraud-alerts
TX_FIELDS = ["tx_id", "event_time", "step", "type", "amount", "nameOrig", "oldbalanceOrg",
             "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud",
             "isFlaggedFraud"]
ALERT_FIELDS = TX_FIELDS + ["ae_score", "hybrid_score", "is_fraud_pred", "reason", "processed_time"]
ALERT_REASON = "high_hybrid_score"
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"  # ISO-8601, session time zone UTC → hậu tố Z


def _dt(df: DataFrame) -> DataFrame:
    return df.withColumn("dt", F.date_format("event_time", "yyyy-MM-dd"))


def predictions_frame(df: DataFrame) -> DataFrame:
    """Cột đúng bảng fraud.predictions (+ dt để partition)."""
    return _dt(df).select(
        "tx_id", "step", "type", "amount", "ae_score", "hybrid_score", "is_fraud_pred",
        F.col("isFraud").alias("is_fraud_label"), "event_time", "processed_time", "kafka_ts", "dt")


def alerts_only(df: DataFrame) -> DataFrame:
    return (df.filter(F.col("is_fraud_pred") == 1)
              .withColumn("reason", F.lit(ALERT_REASON)))


def fraud_alerts_frame(alerts: DataFrame) -> DataFrame:
    """Cột đúng bảng fraud.fraud_alerts (+ dt)."""
    return _dt(alerts).select("tx_id", "nameOrig", "nameDest", "amount", "hybrid_score", "reason",
                              F.col("processed_time").alias("alert_time"), "dt")


def alert_messages(alerts: DataFrame) -> DataFrame:
    """key = nameOrig, value = JSON chỉ gồm các trường của contract mục 2."""
    return alerts.select(
        F.col("nameOrig").alias("key"),
        F.to_json(F.struct(*ALERT_FIELDS), {"timestampFormat": TS_FORMAT}).alias("value"))


def write_batch(batch: DataFrame, batch_id: int, curated_path: str = CURATED_PATH,
                kafka_bootstrap: str | None = KAFKA_BOOTSTRAP, topic: str = TOPIC_ALERTS) -> None:
    batch.persist()
    try:
        predictions_frame(batch).write.mode("append").partitionBy("dt").parquet(
            f"{curated_path}/predictions")
        alerts = alerts_only(batch).persist()
        try:
            if alerts.take(1):
                fraud_alerts_frame(alerts).write.mode("append").partitionBy("dt").parquet(
                    f"{curated_path}/fraud_alerts")
                if kafka_bootstrap:
                    (alert_messages(alerts).write.format("kafka")
                     .option("kafka.bootstrap.servers", kafka_bootstrap)
                     .option("topic", topic).save())
        finally:
            alerts.unpersist()
    finally:
        batch.unpersist()


def start_sink(scored: DataFrame, checkpoint_path: str = CHECKPOINT_PATH, **kwargs):
    """Query tên `predictions`: T26 lấy numInputRows từ StreamingQueryProgress của query này."""
    return (scored.writeStream.queryName("predictions")
                  .foreachBatch(partial(write_batch, **kwargs))
                  .option("checkpointLocation", f"{checkpoint_path}/sink")
                  .trigger(processingTime="5 seconds")
                  .start())
