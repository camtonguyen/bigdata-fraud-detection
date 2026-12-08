"""T18 (Phúc, hỗ trợ: Hoà) — Phát lại PaySim vào Kafka theo thứ tự step, điều chỉnh tốc độ.

Message theo docs/data_contract.md mục 1: trường số ép kiểu theo PAYSIM_SCHEMA (csv đọc ra toàn chuỗi),
event_time = start_time + step giờ, key = nameOrig.
"""
import argparse
import csv
import json
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.common.config import KAFKA_BOOTSTRAP, TOPIC_TX
from src.common.schema import PAYSIM_SCHEMA

# Kiểu Python của từng cột theo PAYSIM_SCHEMA: integer → int, double → float, còn lại giữ chuỗi
CASTS = {f.name: {"integer": int, "double": float}.get(f.dataType.typeName(), str)
         for f in PAYSIM_SCHEMA.fields}
LOG_EVERY = 10_000


def parse_start_time(value: str) -> datetime:
    """--start-time phải là 00:00 UTC để giờ của event_time khớp feature hour_of_day = step % 24."""
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    t = t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)
    if t != t.replace(hour=0, minute=0, second=0, microsecond=0):
        raise argparse.ArgumentTypeError(f"{value}: phải là 00:00 UTC, vd 2026-01-01T00:00:00Z")
    return t


def to_message(row: dict[str, str], start_time: datetime) -> dict:
    """Một dòng CSV → message `transactions`: đúng các trường trong contract, không thêm trường khác."""
    event_time = start_time + timedelta(hours=int(row["step"]))
    return {"tx_id": str(uuid.uuid4()), "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
            **{name: cast(row[name]) for name, cast in CASTS.items()}}


def replay(producer, rows, topic: str, start_time: datetime, rate: float = 0, limit: int = 0) -> int:
    """Gửi lần lượt từng dòng, trả về số message đã gửi. rate = tx/s (0 = nhanh nhất có thể)."""
    sent, last_step, t0 = 0, 0, time.monotonic()
    try:
        for row in rows:
            if limit and sent >= limit:
                break
            msg = to_message(row, start_time)
            if msg["step"] < last_step:
                raise SystemExit(f"File chưa sắp theo step: step {msg['step']} đứng sau step {last_step}")
            last_step = msg["step"]
            if rate:
                # Hẹn theo mốc t0 thay vì sleep(1/rate) mỗi lần: thời gian send() và độ trễ của sleep
                # không cộng dồn, nên tốc độ trung bình đúng bằng rate kể cả khi rate cao
                wait = t0 + sent / rate - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
            producer.send(topic, key=msg["nameOrig"].encode(), value=msg)
            sent += 1
            if sent % LOG_EVERY == 0:
                print(f"đã gửi {sent} giao dịch, tới step {last_step}, {sent / (time.monotonic() - t0):.0f} tx/s")
    except KeyboardInterrupt:
        print("Dừng theo Ctrl+C")
    return sent


def main() -> None:
    ap = argparse.ArgumentParser(description="Phát lại PaySim vào topic Kafka transactions")
    ap.add_argument("--file", default="data/sample/paysim_sample.csv")
    ap.add_argument("--rate", type=float, default=100, help="giao dịch / giây, 0 = nhanh nhất có thể")
    ap.add_argument("--limit", type=int, default=0, help="số giao dịch tối đa, 0 = cả file")
    ap.add_argument("--start-time", type=parse_start_time, default="2026-01-01T00:00:00Z",
                    help="mốc của step 0, phải là 00:00 UTC (event_time = start_time + step giờ)")
    args = ap.parse_args()

    path = Path(args.file)
    if not path.is_file():
        raise SystemExit(f"Không thấy {path}: tạo file mẫu theo data/sample/README.md hoặc truyền --file")

    # Import ở đây để test các hàm ở trên không cần kafka-python (CI không cài)
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP,
                             value_serializer=lambda v: json.dumps(v).encode(),
                             linger_ms=10)
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        missing = set(CASTS) - set(reader.fieldnames or [])
        if missing:
            raise SystemExit(f"{path} thiếu cột {sorted(missing)}")
        t0 = time.monotonic()
        sent = replay(producer, reader, TOPIC_TX, args.start_time, args.rate, args.limit)
    producer.flush()
    secs = time.monotonic() - t0
    print(f"Xong: {sent} giao dịch vào topic {TOPIC_TX} trong {secs:.1f}s ({sent / max(secs, 1e-9):.0f} tx/s)")


if __name__ == "__main__":
    main()
