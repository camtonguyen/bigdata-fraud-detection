"""T26 (Hoà) — Đo throughput và latency của streaming ở nhiều tốc độ producer. Chạy: make benchmark

Chạy đúng luồng của fraud_stream (Kafka → score() → start_sink) nhưng dùng topic và thư mục HDFS riêng,
không lẫn vào bảng fraud.*. Mỗi tốc độ phát `rate × duration` giao dịch đầu của PaySim rồi đợi xử lý hết.

- throughput = tổng numInputRows của query `predictions` / (lúc xong micro-batch cuối − message đầu tiên).
  Tính cả thời gian xử lý nốt phần tồn nên khi hệ thống đuối, throughput thấp hơn hẳn tốc độ phát.
- p50/p95_latency_ms = processed_time − kafka_ts (data contract). processed_time là lúc BẮT ĐẦU micro-batch,
  nên file chi tiết có thêm *_done_latency_ms tính tới lúc micro-batch ghi xong.
Kết quả: results/benchmark/<name>.csv (cột theo data contract mục 5, trung bình các lần lặp) và <name>_detail.json.
"""
import argparse
import csv
import json
import math
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from src.common.config import HDFS_URI, KAFKA_BOOTSTRAP, ROOT

PARTITIONS = 3  # cố định theo đề bài T26
MAX_PRODUCER_RATE = 5000  # mỗi tiến trình producer; cao hơn thì chạy nhiều tiến trình để producer không là điểm nghẽn
CSV_COLS = ["rate_tx_per_s", "throughput", "p50_latency_ms", "p95_latency_ms"]


def percentile(values, q: float) -> float:
    """Phân vị nearest-rank."""
    xs = sorted(values)
    return xs[max(math.ceil(q / 100 * len(xs)), 1) - 1]


def summarize(rate: int, batches: list[dict], preds: list[tuple], expected: int) -> dict:
    """batches: {start, seconds, rows}; preds: (tx_id, kafka_ts, processed_time); thời gian là epoch giây.

    expected = số giao dịch TRANSFER/CASH_OUT đã gửi, tức số dòng phải có trong predictions.
    """
    if not batches or not preds:
        raise ValueError(f"rate={rate}: không có micro-batch hoặc kết quả nào để đo")
    start = min(p[1] for p in preds)
    end = max(b["start"] + b["seconds"] for b in batches)
    rows = sum(b["rows"] for b in batches)
    latency = [(done - ts) * 1000 for _, ts, done in preds]
    # batch của một dòng = batch có mốc bắt đầu gần processed_time nhất
    seconds = {done: min(batches, key=lambda b: abs(b["start"] - done))["seconds"] for done in {p[2] for p in preds}}
    done_latency = [(done + seconds[done] - ts) * 1000 for _, ts, done in preds]
    unique = len({p[0] for p in preds})
    sending = max(p[1] for p in preds) - start
    return {
        "rate_tx_per_s": rate,
        "offered_rate": round(rows / sending, 1) if sending else None,  # tốc độ phát thực tế
        "throughput": round(rows / (end - start), 1),
        "p50_latency_ms": round(percentile(latency, 50)),
        "p95_latency_ms": round(percentile(latency, 95)),
        "p50_done_latency_ms": round(percentile(done_latency, 50)),
        "p95_done_latency_ms": round(percentile(done_latency, 95)),
        "input_rows": rows,
        "measured_seconds": round(end - start, 1),
        "batches": len(batches),
        "avg_batch_seconds": round(sum(b["seconds"] for b in batches) / len(batches), 2),
        "max_batch_seconds": round(max(b["seconds"] for b in batches), 2),
        "expected_predictions": expected,
        "lost": expected - unique,
        "duplicated": len(preds) - unique,
    }


def average(results: list[dict]) -> list[dict]:
    """Trung bình các lần lặp theo từng tốc độ, chỉ gồm các cột của benchmark.csv."""
    rows = []
    for rate in dict.fromkeys(r["rate_tx_per_s"] for r in results):
        same = [r for r in results if r["rate_tx_per_s"] == rate]
        mean = {c: sum(r[c] for r in same) / len(same) for c in CSV_COLS[1:]}
        rows.append({"rate_tx_per_s": rate, "throughput": round(mean["throughput"], 1),
                     "p50_latency_ms": round(mean["p50_latency_ms"]), "p95_latency_ms": round(mean["p95_latency_ms"])})
    return rows


def count_scored(path: Path, limit: int) -> int:
    """Số giao dịch thuộc loại được chấm điểm trong `limit` dòng đầu của file."""
    from src.features.build_features import FRAUD_TYPES

    with path.open(newline="", encoding="utf-8") as f:
        return sum(row["type"] in FRAUD_TYPES for _, row in zip(range(limit), csv.DictReader(f)))


def create_topics(topics: list[str]) -> None:
    from kafka.admin import KafkaAdminClient, NewTopic

    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP)
    admin.create_topics([NewTopic(t, PARTITIONS, 1) for t in topics])
    admin.close()


class Batches:
    """Gom StreamingQueryProgress của query (recentProgress chỉ giữ một số bản ghi gần nhất)."""

    def __init__(self, query):
        self.query, self.seen = query, {}

    def poll(self) -> dict[int, dict]:
        if not self.query.isActive:
            raise RuntimeError(f"query đã dừng: {self.query.exception()}")
        for p in self.query.recentProgress:
            if p["numInputRows"]:
                start = datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")).timestamp()
                self.seen[p["batchId"]] = {"start": start, "rows": p["numInputRows"],
                                           "seconds": p["durationMs"]["triggerExecution"] / 1000}
        return self.seen


def producers(rate: int) -> int:
    n = math.ceil(rate / MAX_PRODUCER_RATE)
    if rate % n:
        raise ValueError(f"rate={rate} không chia đều được cho {n} producer")
    return n


def run_rate(batches: Batches, topic: str, path: Path, rate: int, seconds: int, timeout: int) -> list[dict]:
    """Phát rate × seconds giao dịch, đợi Spark đọc hết, trả các micro-batch của lượt này."""
    limit, before = rate * seconds, set(batches.poll())
    n = producers(rate)
    cmd = [sys.executable, "-m", "src.producer.paysim_producer", "--file", str(path),
           "--rate", str(rate / n), "--limit", str(limit // n)]
    env = {**os.environ, "TOPIC_TX": topic, "KAFKA_BOOTSTRAP": KAFKA_BOOTSTRAP}
    procs = [subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.DEVNULL) for _ in range(n)]
    if any(p.wait() for p in procs):
        raise RuntimeError(f"rate={rate}: producer lỗi")
    deadline = time.monotonic() + timeout
    while True:
        mine = [b for i, b in sorted(batches.poll().items()) if i not in before]
        rows = sum(b["rows"] for b in mine)
        if rows == limit:
            return mine
        if rows > limit or time.monotonic() > deadline:
            raise RuntimeError(f"rate={rate}: Spark đọc {rows} message, đã gửi {limit}")
        time.sleep(1)


def main() -> None:
    ap = argparse.ArgumentParser(description="Đo throughput/latency của streaming")
    ap.add_argument("--rates", type=int, nargs="+", default=[100, 1000, 5000], help="tốc độ producer (tx/s)")
    ap.add_argument("--duration", type=int, default=120, help="số giây phát ở mỗi tốc độ")
    ap.add_argument("--warmup", type=int, default=30, help="số giây chạy nóng ở 100 tx/s, không tính vào kết quả")
    ap.add_argument("--timeout", type=int, default=300, help="số giây đợi xử lý nốt sau khi phát xong")
    ap.add_argument("--file", type=Path, help="mặc định: file CSV trong data/raw")
    ap.add_argument("--repeat", type=int, default=1, help="số lần đo lặp lại mỗi tốc độ")
    ap.add_argument("--trigger", default="5 seconds", help="chu kỳ micro-batch")
    ap.add_argument("--name", default="benchmark", help="tên file kết quả")
    ap.add_argument("--out", type=Path, default=ROOT / "results" / "benchmark")
    args = ap.parse_args()
    path = args.file or next(iter(sorted((ROOT / "data" / "raw").glob("*.csv"))), None)
    if path is None:
        raise SystemExit("Không thấy CSV trong data/raw: chạy make data")

    from pyspark.sql import functions as F

    from src.common.spark import get_spark
    from src.streaming.fraud_stream import (
        parse_transactions,
        read_kafka,
        score_stream,
        use_dummy,
    )
    from src.streaming.sinks import start_sink

    if use_dummy():
        raise SystemExit("Registry chưa có model (hoặc SCORE_MODE=dummy): chạy make train trước khi benchmark")
    run = time.strftime("%Y%m%d-%H%M%S")
    base = f"{HDFS_URI}/benchmark/{run}"
    tx, alerts = f"benchmark-tx-{run}", f"benchmark-alerts-{run}"
    create_topics([tx, alerts])

    spark = get_spark("fraud-benchmark")
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", "1000")
    query = start_sink(score_stream(parse_transactions(read_kafka(spark, tx)), dummy=False),
                       checkpoint_path=f"{base}/checkpoints", trigger=args.trigger, curated_path=f"{base}/curated", topic=alerts)
    while not query.recentProgress:  # query đọc từ offset mới nhất: phải chạy rồi mới phát
        if not query.isActive:
            raise RuntimeError(f"query không khởi động được: {query.exception()}")
        time.sleep(1)

    batches, results = Batches(query), []
    if args.warmup:
        print(f"Chạy nóng {args.warmup}s", flush=True)
        run_rate(batches, tx, path, 100, args.warmup, args.timeout)
    for rate in args.rates * args.repeat:  # xen kẽ các tốc độ để nhiễu theo thời gian không dồn vào một mức
        t0 = time.time()
        mine = run_rate(batches, tx, path, rate, args.duration, args.timeout)
        preds = (spark.read.parquet(f"{base}/curated/predictions")
                 .select("tx_id", F.col("kafka_ts").cast("double"), F.col("processed_time").cast("double"))
                 .filter(F.col("kafka_ts") >= t0).collect())
        results.append(summarize(rate, mine, [tuple(p) for p in preds], producers(rate) * count_scored(path, rate * args.duration // producers(rate))))
        print(json.dumps(results[-1]), flush=True)
    query.stop()

    args.out.mkdir(parents=True, exist_ok=True)
    with (args.out / f"{args.name}.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, CSV_COLS, lineterminator="\n")
        w.writeheader()
        w.writerows(average(results))
    detail = {"run": run, "duration_s": args.duration, "trigger": args.trigger, "partitions": PARTITIONS,
              "master": spark.sparkContext.master, "cores": spark.sparkContext.defaultParallelism, "results": results}
    (args.out / f"{args.name}_detail.json").write_text(json.dumps(detail, indent=1) + "\n")
    print(f"Đã ghi {args.out}/{args.name}.csv; dữ liệu đo ở {base}, topic {tx}, {alerts}")


if __name__ == "__main__":
    main()
