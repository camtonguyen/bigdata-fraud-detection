"""T14 (Tố) — XGBoost. Dùng xgboost.spark.SparkXGBClassifier để huấn luyện phân tán.

Học trên đoạn `xgb_fit`, early stopping và chọn tham số theo PR-AUC trên `val` (T12); test chỉ để báo cáo.
Chạy: `python -m src.models.xgb_model` (đọc Parquet như train.py, lưu ở models/xgb_out/).
"""
import itertools
import json

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from xgboost.spark import SparkXGBClassifier

from src.common.config import CURATED_PATH, ROOT
from src.features.build_features import FEATURE_COLS
from src.models.sampling import LABEL, scale_pos_weight, split_by_step

IS_VAL = "is_val"
# Lưới nhỏ (6 tổ hợp): n_estimators lớn + early stopping nên không cần quét n_estimators
GRID = {"max_depth": [4, 6, 8], "learning_rate": [0.05, 0.1]}


def make_xgb(scale_pos_weight: float, max_depth: int = 6, learning_rate: float = 0.1,
             n_estimators: int = 300, early_stopping_rounds: int = 20, seed: int = 42,
             features: list[str] = FEATURE_COLS) -> Pipeline:
    """Pipeline [VectorAssembler -> SparkXGBClassifier]: xgboost.spark chỉ nhận danh sách cột khi
    chạy GPU, nên gom đặc trưng thành vector; model lưu ra tự chứa bước gom này.
    Early stopping theo aucpr trên các dòng có is_val = true (fit_xgb gắn cột này)."""
    xgb = SparkXGBClassifier(
        features_col="features",
        label_col=LABEL,
        validation_indicator_col=IS_VAL,
        scale_pos_weight=scale_pos_weight,
        max_depth=max_depth,
        n_estimators=n_estimators,
        learning_rate=learning_rate,
        early_stopping_rounds=early_stopping_rounds,
        eval_metric="aucpr",
        random_state=seed,
    )
    return Pipeline(stages=[VectorAssembler(inputCols=features, outputCol="features"), xgb])


def fit_xgb(fit: DataFrame, val: DataFrame, spw: float, **params):
    """Huấn luyện trên `fit`; `val` chỉ dùng để early stopping (không fit)."""
    both = fit.withColumn(IS_VAL, F.lit(False)).unionByName(val.withColumn(IS_VAL, F.lit(True)))
    return make_xgb(spw, **params).fit(both)


def pr_auc(model, df: DataFrame) -> float:
    ev = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol="probability",
                                       metricName="areaUnderPR")
    return ev.evaluate(model.transform(df))


def tune(fit: DataFrame, val: DataFrame, spw: float, grid: dict = GRID, **fixed):
    """Quét lưới theo PR-AUC trên val. Trả (model, params tốt nhất, bảng kết quả)."""
    results, best = [], None
    for values in itertools.product(*grid.values()):
        params = dict(zip(grid, values), **fixed)
        model = fit_xgb(fit, val, spw, **params)
        score = pr_auc(model, val)
        results.append({**params, "val_pr_auc": score})
        if best is None or score > best[0]:
            best = (score, model, params)
    return best[1], best[2], results


def main() -> None:
    from src.common.spark import get_spark
    from src.features.build_features import build_features

    spark = get_spark("fraud-xgb")
    df = build_features(spark.read.parquet(f"{CURATED_PATH}/transactions_raw"))
    sp = split_by_step(df)
    fit, val, test = (d.cache() for d in (sp.xgb_fit, sp.val, sp.test))
    spw = scale_pos_weight(fit)
    model, params, results = tune(fit, val, spw)
    out = ROOT / "models" / "xgb_out"
    out.mkdir(parents=True, exist_ok=True)
    model.write().overwrite().save(str(out / "model"))
    report = {"scale_pos_weight": spw, "best_params": params, "val_pr_auc": pr_auc(model, val),
              "test_pr_auc": pr_auc(model, test), "grid": results}
    (out / "report.json").write_text(json.dumps(report, indent=1))
    print(json.dumps({k: v for k, v in report.items() if k != "grid"}, indent=1))


if __name__ == "__main__":
    main()
