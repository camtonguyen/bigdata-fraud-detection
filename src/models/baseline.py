"""T13 (Phúc, review: Tố) — Logistic Regression & Random Forest với Spark MLlib, có class weight.

Học trên đoạn `xgb_fit` (T12), cùng đoạn với XGBoost để T25 so sánh công bằng; chọn ngưỡng trên `val`
(F1 cao nhất trên đường Precision–Recall, cùng cách với T16); `test` chỉ để báo cáo.
LR: cột tiền qua signed log rồi mới chuẩn hóa (EDA T09: lệch phải mạnh); RF không cần biến đổi này.
Chạy: `python -m src.models.baseline` (đọc Parquet như train.py, lưu ở models/baseline_out/).
"""
import json

import numpy as np
from pyspark.ml import Estimator, Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import SQLTransformer, StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import CURATED_PATH, ROOT
from src.features.build_features import FEATURE_COLS
from src.models.sampling import LABEL, split_by_step

WEIGHT = "class_weight"
# Cột tiền lệch phải và sai lệch số dư (có thể âm), giống LOG_COLS của autoencoder.py (không import để khỏi kéo tensorflow)
LOG_COLS = ["amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
            "errorBalanceOrig", "errorBalanceDest"]
MODELS = {"LR": "lr", "RF": "rf"}  # tên trong metrics.json (data contract mục 5) -> kind


def add_class_weight(df: DataFrame, label: str = LABEL) -> DataFrame:
    """Gian lận nặng 1 - p, bình thường nặng p (p = tỷ lệ gian lận) để tổng trọng số hai lớp bằng nhau.
    Chỉ gọi trên tập huấn luyện."""
    r = df.agg(F.sum(F.col(label)).alias("pos"), F.count("*").alias("n")).first()
    if not r.n or not r.pos or r.pos == r.n:
        raise ValueError(f"Tập huấn luyện cần có cả hai lớp (có {r.pos or 0} gian lận / {r.n} dòng)")
    p = r.pos / r.n
    return df.withColumn(WEIGHT, F.when(F.col(label) == 1, 1 - p).otherwise(p))


def make_pipeline(kind: str = "lr") -> Pipeline:
    """[signed log (chỉ LR)] -> VectorAssembler -> StandardScaler -> bộ phân lớp có weightCol."""
    stages: list = []
    cols = FEATURE_COLS
    clf: Estimator
    if kind == "lr":
        exprs = ", ".join(f"signum({c}) * log1p(abs({c})) AS {c}_slog" for c in LOG_COLS)
        stages.append(SQLTransformer(statement=f"SELECT *, {exprs} FROM __THIS__"))
        cols = [f"{c}_slog" if c in LOG_COLS else c for c in FEATURE_COLS]
        clf = LogisticRegression(labelCol=LABEL, weightCol=WEIGHT, maxIter=100)
    elif kind == "rf":
        clf = RandomForestClassifier(labelCol=LABEL, weightCol=WEIGHT, numTrees=100, maxDepth=8, seed=42)
    else:
        raise ValueError(f"kind phải là 'lr' hoặc 'rf', không phải {kind!r}")
    stages += [VectorAssembler(inputCols=cols, outputCol="raw_features"),
               StandardScaler(inputCol="raw_features", outputCol="features"), clf]
    return Pipeline(stages=stages)


def fit_baseline(fit: DataFrame, kind: str = "lr") -> PipelineModel:
    return make_pipeline(kind).fit(add_class_weight(fit))


def label_prob(model: PipelineModel, df: DataFrame) -> tuple[np.ndarray, np.ndarray]:
    rows = (model.transform(df)
            .select(F.col(LABEL).cast("int"), vector_to_array("probability")[1]).collect())
    a = np.array(rows, dtype="float64").reshape(-1, 2)
    return a[:, 0].astype(int), a[:, 1]


def choose_threshold(y: np.ndarray, p: np.ndarray) -> tuple[float, float]:
    """Ngưỡng có F1 cao nhất trên đường PR, chỉ cắt giữa hai điểm số khác nhau. Trả (threshold, f1)."""
    if y.sum() == 0:
        raise ValueError("Tập không có giao dịch gian lận: không chọn được ngưỡng")
    order = np.argsort(-p, kind="stable")
    y, p = y[order], p[order]
    f1 = 2 * np.cumsum(y) / (np.arange(1, len(y) + 1) + y.sum())  # = 2PR/(P+R)
    last = np.r_[p[1:] != p[:-1], True]
    i = np.flatnonzero(last)[np.argmax(f1[last])]
    return float(p[i]), float(f1[i])


def threshold_metrics(y: np.ndarray, p: np.ndarray, threshold: float) -> dict:
    """Precision, Recall, F1 khi cảnh báo với điểm >= threshold (dùng chung cho mọi mô hình ở T13, T25)."""
    pred = p >= threshold
    tp = int((pred & (y == 1)).sum())
    precision = tp / max(int(pred.sum()), 1)
    recall = tp / max(int(y.sum()), 1)
    return {"precision": precision, "recall": recall,
            "f1": 2 * precision * recall / (precision + recall) if tp else 0.0}


def evaluate(model: PipelineModel, df: DataFrame, threshold: float) -> dict:
    """PR-AUC, ROC-AUC (không phụ thuộc ngưỡng) và Precision/Recall/F1 tại threshold."""
    scored = model.transform(df)
    ev = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="probability")
    return {"pr_auc": ev.evaluate(scored, {ev.metricName: "areaUnderPR"}),
            "roc_auc": ev.evaluate(scored, {ev.metricName: "areaUnderROC"}),
            **threshold_metrics(*label_prob(model, df), threshold)}


def run(fit: DataFrame, val: DataFrame, test: DataFrame) -> tuple[list[dict], dict]:
    """Huấn luyện LR, RF; trả (các dòng metrics.json, model theo tên)."""
    rows, models = [], {}
    for name, kind in MODELS.items():
        model = fit_baseline(fit, kind)
        threshold, val_f1 = choose_threshold(*label_prob(model, val))
        rows.append({"model": name, **evaluate(model, test, threshold),
                     "threshold": threshold, "val_f1": val_f1})
        models[name] = model
    return rows, models


def main() -> None:
    from src.common.spark import get_spark
    from src.features.build_features import build_features

    spark = get_spark("fraud-baseline")
    spark.sparkContext.setLogLevel("WARN")
    sp = split_by_step(build_features(spark.read.parquet(f"{CURATED_PATH}/transactions_raw")))
    fit, val, test = (d.cache() for d in (sp.xgb_fit, sp.val, sp.test))
    rows, models = run(fit, val, test)
    out = ROOT / "models" / "baseline_out"
    out.mkdir(parents=True, exist_ok=True)
    for name, model in models.items():
        model.write().overwrite().save((out / name).as_uri())  # file://, không rơi vào HDFS mặc định
    # Cùng định dạng metrics.json (mục 5) để T25 gộp; threshold, val_f1 là cột thêm để đối chiếu
    (out / "report.json").write_text(json.dumps(rows, indent=1))
    print(json.dumps(rows, indent=1))
    for d in (fit, val, test):
        d.unpersist()


if __name__ == "__main__":
    main()
