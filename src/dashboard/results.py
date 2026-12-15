"""T24 (Phúc) — Đọc file kết quả cho hai trang phụ theo docs/data_contract.md mục 5.

Chưa có file thật (T25, T26 chưa chạy) thì trả dữ liệu mẫu và cờ `is_sample` để trang ghi rõ đó là mẫu.
"""
import json
from pathlib import Path

import pandas as pd

from src.common.config import ROOT

METRICS_PATH = ROOT / "results" / "experiments" / "metrics.json"
BENCHMARK_PATH = ROOT / "results" / "benchmark" / "benchmark.csv"
METRIC_COLS = ["pr_auc", "roc_auc", "precision", "recall", "f1"]
BENCH_COLS = ["rate_tx_per_s", "throughput", "p50_latency_ms", "p95_latency_ms"]
# Thứ tự hiển thị: luật cũ, baseline, rồi các mô hình chính (model lạ xếp cuối)
MODEL_ORDER = ["Rule_isFlaggedFraud", "LR", "RF", "Autoencoder", "XGBoost", "Hybrid"]
MODEL_LABELS = {"Rule_isFlaggedFraud": "Luật isFlaggedFraud", "Hybrid": "XGBoost + ae_log_error"}

# Chỉ để xem bố cục khi chưa có kết quả thật; trang luôn ghi rõ "dữ liệu mẫu"
SAMPLE_METRICS = [
    {"model": "Rule_isFlaggedFraud", "pr_auc": 0.01, "roc_auc": 0.50, "precision": 1.0, "recall": 0.002, "f1": 0.004},
    {"model": "LR", "pr_auc": 0.60, "roc_auc": 0.95, "precision": 0.55, "recall": 0.60, "f1": 0.57},
    {"model": "RF", "pr_auc": 0.80, "roc_auc": 0.98, "precision": 0.75, "recall": 0.78, "f1": 0.76},
    {"model": "Autoencoder", "pr_auc": 0.70, "roc_auc": 0.94, "precision": 0.60, "recall": 0.65, "f1": 0.62},
    {"model": "XGBoost", "pr_auc": 0.85, "roc_auc": 0.99, "precision": 0.90, "recall": 0.80, "f1": 0.85},
    {"model": "Hybrid", "pr_auc": 0.88, "roc_auc": 0.99, "precision": 0.90, "recall": 0.84, "f1": 0.87},
]
SAMPLE_BENCHMARK = [
    {"rate_tx_per_s": 100, "throughput": 98.5, "p50_latency_ms": 420, "p95_latency_ms": 910},
    {"rate_tx_per_s": 300, "throughput": 290.0, "p50_latency_ms": 650, "p95_latency_ms": 1400},
    {"rate_tx_per_s": 500, "throughput": 455.0, "p50_latency_ms": 1100, "p95_latency_ms": 2600},
]


def _check(df: pd.DataFrame, cols: list[str], path: Path) -> None:
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"{path} thiếu cột {missing} (xem docs/data_contract.md mục 5)")


def load_metrics(path: Path = METRICS_PATH) -> tuple[pd.DataFrame, bool]:
    """(bảng metrics xếp theo MODEL_ORDER, is_sample)."""
    path = Path(path)
    if not path.exists():
        df, sample = pd.DataFrame(SAMPLE_METRICS), True
    else:
        df, sample = pd.DataFrame(json.loads(path.read_text(encoding="utf-8"))), False
        _check(df, ["model", *METRIC_COLS], path)
    rank = {m: i for i, m in enumerate(MODEL_ORDER)}
    df = df.assign(_r=df["model"].map(lambda m: rank.get(m, len(rank)))).sort_values("_r", kind="stable")
    df["label"] = df["model"].map(lambda m: MODEL_LABELS.get(m, m))
    return df.drop(columns="_r").reset_index(drop=True), sample


def load_benchmark(path: Path = BENCHMARK_PATH) -> tuple[pd.DataFrame, bool]:
    """(bảng benchmark xếp theo tốc độ producer, is_sample)."""
    path = Path(path)
    if not path.exists():
        df, sample = pd.DataFrame(SAMPLE_BENCHMARK), True
    else:
        df, sample = pd.read_csv(path), False
        _check(df, BENCH_COLS, path)
    return df.sort_values("rate_tx_per_s").reset_index(drop=True), sample


def best_model(metrics: pd.DataFrame) -> pd.Series:
    """Mô hình có PR-AUC cao nhất (độ đo chính trên dữ liệu mất cân bằng), bỏ qua luật cũ."""
    models = metrics[metrics["model"] != "Rule_isFlaggedFraud"]
    return models.loc[models["pr_auc"].idxmax()]
