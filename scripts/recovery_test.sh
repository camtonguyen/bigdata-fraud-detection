#!/usr/bin/env bash
# T36 (Hoà) — Tắt đột ngột (kill -9) job streaming nhiều lần khi đang có tải, chạy lại từ checkpoint,
# rồi đếm số giao dịch mất/trùng. Dùng topic và thư mục HDFS riêng. Cần make up và model trong registry.
# Dùng: bash scripts/recovery_test.sh   (RATE=500 SECONDS_SENT=180 KILLS=5 để đổi tham số)
# Kết quả: results/benchmark/recovery_${KILLS}_kills.json
set -euo pipefail
RATE=${RATE:-500}; SECONDS_SENT=${SECONDS_SENT:-180}; KILLS=${KILLS:-5}
TOTAL=$((RATE * SECONDS_SENT)); RUN=$(date +%Y%m%d-%H%M%S)
BASE=hdfs://namenode:9000/recovery/$RUN; TX=recovery-tx-$RUN; ALERTS=recovery-alerts-$RUN
LOG=$(mktemp -d); PY=${PY:-.venv/bin/python}  # Windows: PY=.venv/Scripts/python
CSV=$(ls data/raw/*.csv | head -n1)
C="docker compose -f infra/docker-compose.yml"
kafka() { $C exec -T kafka "$@"; }
hdfs_() { $C exec -T namenode hdfs dfs "$@" 2>/dev/null; }
start() {
  $C exec -T -u root -e PYTHONPATH=/opt/app -e KAFKA_BOOTSTRAP=kafka:29092 -e SCORE_MODE=model \
    -e TOPIC_TX="$TX" -e TOPIC_ALERTS="$ALERTS" -e HDFS_URI="$BASE" spark-master spark-submit \
    --conf spark.executorEnv.PYTHONPATH=/opt/app --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
    /opt/app/src/streaming/fraud_stream.py </dev/null >>"$LOG/stream.log" 2>&1 &
}
# số message đã commit: đọc offset của micro-batch mới nhất đã có trong commits/
committed() {
  local n; n=$(hdfs_ -ls "$BASE/checkpoints/sink/commits" | grep -oE 'commits/[0-9]+$' | cut -d/ -f2 | sort -n | tail -1) || true
  [ -n "$n" ] || { echo -1; return; }
  hdfs_ -cat "$BASE/checkpoints/sink/offsets/$n" | tail -1 | $PY -c 'import sys,json; print(sum(sum(v.values()) for v in json.load(sys.stdin).values()))'
}
for t in "$TX" "$ALERTS"; do kafka kafka-topics --bootstrap-server kafka:29092 --create --topic "$t" --partitions 3 --replication-factor 1 >/dev/null 2>&1; done
start
for _ in $(seq 60); do [ "$(committed)" = 0 ] && break; sleep 2; done
[ "$(committed)" = 0 ] || { echo "job không khởi động được, xem $LOG/stream.log"; exit 1; }
echo "Phát $TOTAL giao dịch ở $RATE tx/s"
TOPIC_TX=$TX $PY -m src.producer.paysim_producer --file "$CSV" --rate "$RATE" --limit "$TOTAL" >"$LOG/producer.log" &
PRODUCER=$!
for i in $(seq "$KILLS"); do
  sleep $((SECONDS_SENT / (KILLS + 1)))
  $C exec -T -u root spark-master pkill -9 -f fraud_stream.py || { echo "không thấy job để tắt"; exit 1; }
  echo "Lần $i: kill -9 sau khi đã commit $(committed) giao dịch, chạy lại"
  start
done
wait $PRODUCER
for _ in $(seq 60); do [ "$(committed)" = "$TOTAL" ] && break; sleep 3; done
echo "Đã commit $(committed)/$TOTAL"
$C exec -T -u root spark-master pkill -f fraud_stream.py || true
sleep 5
mkdir -p results/benchmark
$C exec -T -u root -e BASE="$BASE" -e TOTAL="$TOTAL" -e KILLS="$KILLS" -e RATE="$RATE" spark-master \
  sh -c 'PYTHONPATH=/opt/app:$PYTHONPATH python -' >"$LOG/recovery.json" 2>"$LOG/count.log" <<'P' || { tail "$LOG/count.log"; exit 1; }
import json, os
from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from src.streaming.benchmark import count_scored
spark = SparkSession.builder.master("local[2]").getOrCreate()
p = spark.read.parquet(os.environ["BASE"] + "/data/curated/predictions").cache()
total, rows, ids = int(os.environ["TOTAL"]), p.count(), p.select("tx_id").distinct().count()
expected = count_scored(next(Path("/opt/app/data/raw").glob("*.csv")), total)
wait = F.max(F.col("processed_time").cast("double") - F.col("kafka_ts").cast("double"))
print(json.dumps({"rate_tx_per_s": int(os.environ["RATE"]), "sent": total, "kills": int(os.environ["KILLS"]),
                  "expected_predictions": expected, "rows": rows, "lost": expected - ids, "duplicated": rows - ids,
                  "max_latency_s": round(p.select(wait).first()[0], 1)}, indent=1))
P
OUT=results/benchmark/recovery_${KILLS}_kills.json
mv "$LOG/recovery.json" "$OUT"
cat "$OUT"
