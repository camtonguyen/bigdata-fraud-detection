"""T24 — đọc metrics.json, benchmark.csv theo data contract mục 5 (không cần Streamlit)."""
import json

import pytest

pytest.importorskip("pandas")  # CI chỉ cài pyspark/pytest/ruff: chạy đầy đủ ở local (make test)
from src.dashboard.results import best_model, load_benchmark, load_metrics


def test_missing_files_fall_back_to_sample(tmp_path):
    m, m_sample = load_metrics(tmp_path / "none.json")
    b, b_sample = load_benchmark(tmp_path / "none.csv")
    assert m_sample and b_sample and len(m) and len(b)


def test_metrics_ordered_labeled_and_best_skips_rule(tmp_path):
    p = tmp_path / "metrics.json"
    rows = [{"model": m, "pr_auc": s, "roc_auc": 0.9, "precision": 0.5, "recall": 0.5, "f1": 0.5}
            for m, s in [("XGBoost", 0.8), ("Rule_isFlaggedFraud", 0.99), ("Hybrid", 0.85), ("LR", 0.3)]]
    p.write_text(json.dumps(rows))
    df, sample = load_metrics(p)
    assert not sample
    assert list(df["model"]) == ["Rule_isFlaggedFraud", "LR", "XGBoost", "Hybrid"]
    assert df.loc[df["model"] == "Hybrid", "label"].item() == "XGBoost + ae_log_error"
    assert best_model(df)["model"] == "Hybrid"  # luật cũ không tính dù PR-AUC cao


def test_metrics_missing_column_raises(tmp_path):
    p = tmp_path / "metrics.json"
    p.write_text(json.dumps([{"model": "LR", "pr_auc": 0.5}]))
    with pytest.raises(ValueError, match="roc_auc"):
        load_metrics(p)


def test_benchmark_sorted_by_rate_and_checked(tmp_path):
    p = tmp_path / "benchmark.csv"
    p.write_text("rate_tx_per_s,throughput,p50_latency_ms,p95_latency_ms\n500,450,900,2000\n100,98.5,420,910\n")
    df, sample = load_benchmark(p)
    assert not sample and list(df["rate_tx_per_s"]) == [100, 500]
    p.write_text("rate_tx_per_s,throughput\n100,98\n")
    with pytest.raises(ValueError):
        load_benchmark(p)
