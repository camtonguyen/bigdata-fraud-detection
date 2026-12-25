"""T25 (Tố, hỗ trợ: Phúc) — So sánh LR / RF / XGBoost / Autoencoder / Hybrid và luật isFlaggedFraud trên cùng tập test.

Cùng cách chia theo step (T12), cùng `val` để chọn ngưỡng, cùng `test` để báo cáo; LR, RF, XGBoost học trên `xgb_fit`.
Hybrid không huấn luyện lại: nạp model đã ghi trong registry (T16) để số liệu là của đúng model streaming sẽ dùng.
Model đó phải được huấn luyện bằng `train.py` (cùng `split_by_step`); metrics.md ghi version và mốc step của test.
Chạy: `python -m src.models.experiments [--csv data/raw/<file>.csv] [--version v001]`
(không có --csv thì đọc Parquet như train.py). Ghi results/experiments/metrics.json (data contract mục 5) và metrics.md.
"""
import argparse
import json
from pathlib import Path

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import CURATED_PATH, MODEL_DIR, ROOT
from src.features.build_features import FEATURE_COLS
from src.models.baseline import (
    choose_threshold,
    evaluate,
    label_prob,
    run,
    threshold_metrics,
)
from src.models.hybrid import AE_FEATURE, with_ae_log_error
from src.models.registry import latest_version
from src.models.sampling import LABEL, Splits, scale_pos_weight, split_by_step
from src.models.xgb_model import tune

OUT = ROOT / "results" / "experiments"
COLS = ["pr_auc", "roc_auc", "precision", "recall", "f1"]
ORDER = ["Rule_isFlaggedFraud", "LR", "RF", "XGBoost", "Autoencoder", "Hybrid"]
LABELS = {"Rule_isFlaggedFraud": "Luật isFlaggedFraud", "Hybrid": "XGBoost + ae_log_error"}


def _collect(df: DataFrame, col: str) -> tuple[np.ndarray, np.ndarray]:
    """(nhãn, điểm) của cả `df`. Lưu ý: toPandas() cả val/test (≈ 50 nghìn dòng); lấy mẫu nếu dữ liệu lớn hơn nhiều."""
    rows = df.select(F.col(LABEL).cast("int").alias("y"), F.col(col).cast("double").alias("p")).toPandas()
    return rows["y"].to_numpy(), rows["p"].to_numpy()


def evaluate_score(df: DataFrame, col: str, threshold: float) -> dict:
    """Độ đo cho mô hình chỉ có một cột điểm (Autoencoder, luật): PR-AUC, ROC-AUC không phụ thuộc ngưỡng,
    Precision/Recall/F1 tại `threshold` (cảnh báo khi điểm >= threshold), cùng cách tính với `baseline.evaluate`."""
    d = df.select(F.col(LABEL).cast("double").alias(LABEL), F.col(col).cast("double").alias("p"))  # evaluator cần double
    ev = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="p")
    return {"pr_auc": ev.evaluate(d, {ev.metricName: "areaUnderPR"}),
            "roc_auc": ev.evaluate(d, {ev.metricName: "areaUnderROC"}),
            **threshold_metrics(*_collect(df, col), threshold)}


def rule_metrics(df: DataFrame, col: str = "isFlaggedFraud") -> dict:
    """Luật chỉ có điểm 0/1. `areaUnderPR` của Spark nội suy từ điểm (Recall 0, Precision 1) nên thổi phồng
    (≈ 0,5 dù Recall < 1 %): thay bằng Average Precision (bậc thang). Ngoài điểm ngưỡng 1 (Precision P, Recall R)
    còn ngưỡng 0 (Recall 1, Precision = tỷ lệ gian lận): AP = P×R + (1−R)×base_rate."""
    m = evaluate_score(df, col, 1.0)
    base = df.agg(F.mean(F.col(LABEL).cast("double"))).first()[0]
    return {**m, "pr_auc": m["precision"] * m["recall"] + (1 - m["recall"]) * base, "threshold": 1.0}


def score_threshold(df: DataFrame, col: str) -> float:
    """Ngưỡng F1 cao nhất trên đường PR của `df` (val), như T13/T16."""
    return choose_threshold(*_collect(df, col))[0]


def check_registry(version_dir: Path) -> None:
    """Hybrid phải dùng đúng cột đặc trưng của lần chạy này (feature_cols.json theo data contract mục 4)."""
    cols = json.loads((version_dir / "feature_cols.json").read_text())
    if cols != FEATURE_COLS:
        raise ValueError(f"{version_dir.name}: feature_cols {cols} khác FEATURE_COLS {FEATURE_COLS}: huấn luyện lại bằng train.py")


def to_markdown(rows: list[dict], meta: dict) -> str:
    head = "| Mô hình | PR-AUC | ROC-AUC | Precision | Recall | F1 |\n|---|---|---|---|---|---|\n"
    body = "".join(f"| {LABELS.get(r['model'], r['model'])} | " + " | ".join(f"{r[c]:.4f}" for c in COLS) + " |\n"
                   for r in rows)
    note = (f"\nTập test: step >= {meta['test_from_step']}, {meta['n_test']} giao dịch TRANSFER/CASH_OUT, "
            f"tỷ lệ gian lận {meta['base_rate']:.4f} (cũng là PR-AUC của mô hình đoán ngẫu nhiên).\n"
            f"Nguồn dữ liệu: {meta['source']}. Autoencoder và Hybrid: registry {meta['registry']}. "
            "Seed 42 (baseline, XGBoost, Autoencoder).\n"
            "Luật isFlaggedFraud chỉ có điểm 0/1: PR-AUC của luật là Average Precision = Precision × Recall + (1 − Recall) × tỷ lệ gian lận (tính cả ngưỡng 0).\n"
            "PR-AUC của các mô hình còn lại là `areaUnderPR` của Spark (nội suy tuyến tính), nên không so trực tiếp với dòng luật.\n")
    return head + body + note


def compare(sp: Splits, version_dir: Path) -> tuple[list[dict], dict]:
    """Trả (các dòng metrics.json theo ORDER, thông tin về tập test cho metrics.md)."""
    check_registry(version_dir)
    fit, val, test = (d.cache() for d in (sp.xgb_fit, sp.val, sp.test))
    try:
        meta = {"base_rate": test.agg(F.avg(LABEL)).first()[0], "n_test": test.count(),
                "test_from_step": test.agg(F.min("step")).first()[0], "registry": version_dir.name}
        rows = {"Rule_isFlaggedFraud": rule_metrics(test)}
        base, _ = run(fit, val, test)  # LR, RF (class weight, ngưỡng trên val)
        rows.update({r["model"]: {k: r[k] for k in (*COLS, "threshold")} for r in base})

        # XGBoost không dùng AE: cùng lưới và early stopping với Hybrid (T14)
        xgb, _, _ = tune(fit, val, scale_pos_weight(fit), features=FEATURE_COLS,
                         num_workers=fit.sparkSession.sparkContext.defaultParallelism)
        t = choose_threshold(*label_prob(xgb, val))[0]
        rows["XGBoost"] = {**evaluate(xgb, test, t), "threshold": t}

        # Autoencoder và Hybrid dùng ae_log_error của model trong registry
        scaler = json.loads((version_dir / "scaler.json").read_text())
        val_ae, test_ae = (with_ae_log_error(d, version_dir / "autoencoder.keras", scaler).cache() for d in (val, test))
        try:
            t = score_threshold(val_ae, AE_FEATURE)
            rows["Autoencoder"] = {**evaluate_score(test_ae, AE_FEATURE, t), "threshold": t}
            hybrid = PipelineModel.load((version_dir / "xgb").as_uri())
            t = json.loads((version_dir / "threshold.json").read_text())["threshold"]
            rows["Hybrid"] = {**evaluate(hybrid, test_ae, t), "threshold": t}
        finally:
            val_ae.unpersist()
            test_ae.unpersist()
    finally:
        for d in (fit, val, test):
            d.unpersist()
    return [{"model": m, **rows[m]} for m in ORDER], meta


def main() -> None:
    from src.common.schema import PAYSIM_SCHEMA
    from src.common.spark import get_spark
    from src.features.build_features import build_features

    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", help="đọc thẳng CSV PaySim (máy không có HDFS); bỏ trống thì đọc Parquet transactions_raw")
    ap.add_argument("--version", help="version trong registry cho Autoencoder/Hybrid (mặc định: mới nhất)")
    a = ap.parse_args()
    version_dir = Path(MODEL_DIR) / a.version if a.version else latest_version()
    spark = get_spark("fraud-experiments")
    spark.sparkContext.setLogLevel("WARN")
    raw = (spark.read.csv(a.csv, header=True, schema=PAYSIM_SCHEMA, mode="FAILFAST") if a.csv
           else spark.read.parquet(f"{CURATED_PATH}/transactions_raw"))
    rows, meta = compare(split_by_step(build_features(raw)), version_dir)
    meta["source"] = Path(a.csv).name if a.csv else f"{CURATED_PATH}/transactions_raw"
    md = to_markdown(rows, meta)
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "metrics.json").write_text(json.dumps(rows, indent=1) + "\n")
    (OUT / "metrics.md").write_text(md)
    print(md)


if __name__ == "__main__":
    main()
