"""T19 (Hoà, hỗ trợ: Tố) — Spark Structured Streaming: Kafka → parse → features → score() → sinks.

Theo docs/data_contract.md (mục 1, 2, 4):
- value Kafka là JSON theo message `transactions`; giữ timestamp Kafka thành `kafka_ts` để T26 đo latency.
- Không dùng watermark: pipeline không còn phép tính có trạng thái (chỉ chấm điểm từng giao dịch).
- Chấm điểm bằng `src.models.registry.score()`; chưa có model trong registry thì dùng điểm giả
  (`dummy=True`) để streaming/dashboard chạy được trước T17.
"""
import re
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from src.common.config import KAFKA_BOOTSTRAP, MODEL_DIR, SCORE_MODE, TOPIC_TX
from src.common.schema import PAYSIM_SCHEMA
from src.common.spark import get_spark
from src.features.build_features import build_features
from src.models.registry import score
from src.streaming.sinks import start_sink

# Tạo schema mới, không dùng PAYSIM_SCHEMA.add(): add() sửa luôn schema dùng chung của batch.
TX_SCHEMA = StructType(PAYSIM_SCHEMA.fields + [
    StructField("tx_id", StringType()),
    StructField("event_time", TimestampType()),
])
# Message thiếu hoặc sai kiểu ở các cột này (from_json trả null) thì không chấm điểm được
REQUIRED = ["tx_id", "step", "type", "nameOrig", "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]
VERSION_RE = re.compile(r"v\d{3}")  # thư mục version trong registry: v001, v002… (data contract mục 5)


def parse_transactions(raw: DataFrame) -> DataFrame:
    """DataFrame đọc từ Kafka (cột value, timestamp) → cột theo message `transactions` + `kafka_ts`."""
    return (raw.select(F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("t"),
                       F.col("timestamp").alias("kafka_ts"))
               .select("t.*", "kafka_ts")
               .dropna(subset=REQUIRED))  # bỏ message không parse được hoặc thiếu số liệu


def use_dummy(mode: str = SCORE_MODE, model_dir: str = MODEL_DIR) -> bool:
    """auto: dùng model thật nếu registry đã có thư mục v001…, ngược lại dùng điểm giả."""
    if mode in ("dummy", "model"):
        return mode == "dummy"
    d = Path(model_dir)
    return not (d.is_dir() and any(p.is_dir() and VERSION_RE.fullmatch(p.name) for p in d.iterdir()))


def score_stream(tx: DataFrame, dummy: bool) -> DataFrame:
    """features → score() → processed_time (lúc Spark chấm điểm xong, mục 2 data contract)."""
    return (score(build_features(tx), dummy=dummy)
            .withColumn("processed_time", F.current_timestamp()))


def main() -> None:
    spark = get_spark("fraud-stream")
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # contract: thời gian UTC
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC_TX)
           .option("startingOffsets", "latest")
           .option("failOnDataLoss", "false")
           .load())

    dummy = use_dummy()
    print(f"[fraud-stream] score mode: {'dummy' if dummy else 'model'}")
    scored = score_stream(parse_transactions(raw), dummy=dummy)

    start_sink(scored).awaitTermination()


if __name__ == "__main__":
    main()
