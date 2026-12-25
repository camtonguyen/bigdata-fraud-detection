"""T26 — công thức throughput/latency của benchmark (không cần Kafka, Spark)."""
import pytest

from src.streaming.benchmark import average, percentile, producers, summarize


def test_percentile_nearest_rank():
    xs = list(range(1, 101))
    assert percentile(xs, 50) == 50 and percentile(xs, 95) == 95 and percentile([7], 95) == 7


def test_summarize():
    # 2 micro-batch: bắt đầu giây 5 và 10, mỗi batch chạy 2 s; message đầu tiên lúc giây 0
    batches = [{"start": 5.0, "seconds": 2.0, "rows": 60}, {"start": 10.0, "seconds": 2.0, "rows": 40}]
    preds = [("a", 0.0, 5.0), ("b", 4.0, 5.0), ("c", 9.0, 10.0), ("c", 9.0, 10.0)]  # c bị ghi 2 lần
    r = summarize(10, batches, preds, expected=4)
    assert r["throughput"] == pytest.approx(100 / 12, abs=0.1)  # 100 message / (12 - 0) giây
    assert r["p50_latency_ms"] == 1000 and r["p95_latency_ms"] == 5000
    assert r["p50_done_latency_ms"] == 3000 and r["p95_done_latency_ms"] == 7000  # cộng thời gian chạy batch
    assert r["offered_rate"] == pytest.approx(100 / 9, abs=0.1)
    assert r["lost"] == 1 and r["duplicated"] == 1


def test_summarize_rejects_empty():
    with pytest.raises(ValueError):
        summarize(10, [], [], expected=1)


def test_average_groups_repeats_by_rate():
    row = {"rate_tx_per_s": 10, "throughput": 9.0, "p50_latency_ms": 100, "p95_latency_ms": 200, "lost": 0}
    out = average([row, {**row, "rate_tx_per_s": 20}, {**row, "throughput": 10.0, "p50_latency_ms": 300}])
    assert out == [{"rate_tx_per_s": 10, "throughput": 9.5, "p50_latency_ms": 200, "p95_latency_ms": 200},
                   {"rate_tx_per_s": 20, "throughput": 9.0, "p50_latency_ms": 100, "p95_latency_ms": 200}]


def test_producers_split_high_rates():
    assert [producers(r) for r in (100, 5000, 10000, 20000)] == [1, 1, 2, 4]
    with pytest.raises(ValueError):
        producers(5001)
