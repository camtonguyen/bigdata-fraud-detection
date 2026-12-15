"""T25 (Tố, hỗ trợ: Phúc) — So sánh LR / RF / XGBoost / Autoencoder / Hybrid và luật isFlaggedFraud trên cùng tập test.

Cùng cách chia theo step (T12), cùng `val` để chọn ngưỡng, cùng `test` để báo cáo; LR, RF, XGBoost học trên `xgb_fit`.
Hybrid không huấn luyện lại: nạp model đã ghi trong registry (T16) để số liệu là của đúng model streaming sẽ dùng.
Chạy: `python -m src.models.experiments [--csv data/raw/<file>.csv] [--version v001]`
(không có --csv thì đọc Parquet như train.py). Ghi results/experiments/metrics.json (data contract mục 5) và metrics.md.
"""
import argparse
import json
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import CURATED_PATH, MODEL_DIR, ROOT
from src.features.build_features import FEATURE_COLS
from src.models.baseline import _label_prob, choose_threshold, evaluate, run
from src.models.hybrid import AE_FEATURE, with_ae_log_error
from src.models.registry import latest_version
from src.models.sampling import LABEL, scale_pos_weight, split_by_step
from src.models.xgb_model import tune

OUT = ROOT / "results" / "experiments"
COLS = ["pr_auc", "roc_auc", "precision", "recall", "f1"]
NAMES = {"Rule_isFlaggedFraud": "Luật isFlaggedFraud", "LR": "LR", "RF": "RF", "XGBoost": "XGBoost",
         "Autoencoder": "Autoencoder", "Hybrid": "XGBoost + ae_log_error"}


def evaluate_score(df: DataFrame, col: str, threshold: float) -> dict:
    """Độ đo cho mô hình chỉ có một cột điểm (Autoencoder, luật): PR-AUC, ROC-AUC không phụ thuộc ngưỡng,
    Precision/Recall/F1 tại `threshold` (cảnh báo khi điểm >= threshold). Cùng cách tính với `baseline.evaluate`."""
    df = df.select(F.col(LABEL).cast("double").alias(LABEL), F.col(col).cast("double").alias("p"))  # evaluator cần double
    ev = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="p")
    rows = df.toPandas().rename(columns={LABEL: "y"})
    y, pred = rows["y"].to_numpy().astype(int), (rows["p"] >= threshold).to_numpy()
    tp = int((pred & (y == 1)).sum())
    precision, recall = tp / max(int(pred.sum()), 1), tp / max(int(y.sum()), 1)
    return {"pr_auc": ev.evaluate(df, {ev.metricName: "areaUnderPR"}),
            "roc_auc": ev.evaluate(df, {ev.metricName: "areaUnderROC"}),
            "precision": precision, "recall": recall,
            "f1": 2 * precision * recall / (precision + recall) if tp else 0.0}


def score_threshold(df: DataFrame, col: str) -> float:
    """Ngưỡng F1 cao nhất trên đường PR của `df` (val), như T13/T16."""
    rows = df.select(F.col(LABEL).cast("int").alias("y"), F.col(col).alias("p")).toPandas()
    return choose_threshold(rows["y"].to_numpy(), rows["p"].to_numpy())[0]


def to_markdown(rows: list[dict], base_rate: float) -> str:
    head = "| Mô hình | PR-AUC | ROC-AUC | Precision | Recall | F1 |\n|---|---|---|---|---|---|\n"
    body = "".join(f"| {NAMES.get(r['model'], r['model'])} | " + " | ".join(f"{r[c]:.4f}" for c in COLS) + " |\n"
                   for r in rows)
    return head + body + f"\nTỷ lệ cơ sở của PR-AUC (tỷ lệ gian lận trong test): {base_rate:.4f}\n"


def compare(sp, version_dir: Path) -> tuple[list[dict], float]:
    """Trả (các dòng metrics.json theo thứ tự hiển thị, tỷ lệ gian lận của test)."""
    fit, val, test = (d.cache() for d in (sp.xgb_fit, sp.val, sp.test))
    try:
        base_rate = test.agg(F.avg(LABEL)).first()[0]
        rows = {"Rule_isFlaggedFraud": {**evaluate_score(test, "isFlaggedFraud", 1.0), "threshold": 1.0}}
        base, _ = run(fit, val, test)  # LR, RF (class weight, ngưỡng trên val)
        rows.update({r["model"]: {k: r[k] for k in (*COLS, "threshold")} for r in base})

        # XGBoost không dùng AE: cùng lưới và early stopping với Hybrid (T14)
        xgb, _, _ = tune(fit, val, scale_pos_weight(fit), features=FEATURE_COLS,
                         num_workers=fit.sparkSession.sparkContext.defaultParallelism)
        t = choose_threshold(*_label_prob(xgb, val))[0]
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
    order = ["Rule_isFlaggedFraud", "LR", "RF", "XGBoost", "Autoencoder", "Hybrid"]
    return [{"model": m, **rows[m]} for m in order], base_rate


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
    rows, base_rate = compare(split_by_step(build_features(raw)), version_dir)
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "metrics.json").write_text(json.dumps(rows, indent=1))
    (OUT / "metrics.md").write_text(to_markdown(rows, base_rate))
    print(f"registry: {version_dir.name}")
    print(to_markdown(rows, base_rate))


if __name__ == "__main__":
    main()
