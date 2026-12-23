"""T27 — chạy TRONG container spark-master (test_e2e.py gọi qua spark-submit): đếm dòng predictions,
fraud_alerts trên HDFS trong khoảng partition dt của một lần chạy e2e, in một dòng `E2E_RESULT {json}`.

Đọc Parquet theo đường dẫn, không qua Hive metastore (Derby chỉ cho 1 phiên).
"""
import json
import sys

from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from src.common.config import CURATED_PATH
from src.common.spark import get_spark


def main(dt_from: str, dt_to: str) -> None:
    spark = get_spark("e2e-count")
    spark.sparkContext.setLogLevel("ERROR")
    res = {}
    for table in ("predictions", "fraud_alerts"):
        try:
            df = spark.read.parquet(f"{CURATED_PATH}/{table}").filter(F.col("dt").between(dt_from, dt_to))
        except AnalysisException:  # chưa có batch nào được ghi
            res[table] = {"rows": 0, "tx": 0}
            continue
        aggs = [F.count("*").alias("rows"), F.countDistinct("tx_id").alias("tx")]
        if table == "predictions":
            latency = F.unix_millis("processed_time") - F.unix_millis("kafka_ts")
            # Đếm tx_id riêng, không sum(is_fraud_pred): foreachBatch at-least-once nên có thể trùng dòng
            aggs += [F.countDistinct(F.when(F.col("is_fraud_pred") == 1, F.col("tx_id"))).alias("alerts"),
                     F.percentile_approx(latency, [0.5, 0.95]).alias("latency_ms_p50_p95")]
        res[table] = df.agg(*aggs).first().asDict()
    print("E2E_RESULT " + json.dumps(res, default=str))
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
