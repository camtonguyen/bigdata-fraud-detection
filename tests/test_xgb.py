import pytest

pytest.importorskip("xgboost")  # CI chỉ cài pyspark/pytest/ruff: chạy đầy đủ ở local (make test)
from pyspark.sql import functions as F

from src.features.build_features import FEATURE_COLS
from src.models.xgb_model import fit_xgb, pr_auc, tune
from tests.test_features import spark  # noqa: F401  (dùng lại fixture SparkSession)


def _df(spark, n=400, seed=0):  # noqa: F811
    import random
    r = random.Random(seed)
    rows = []
    for i in range(n):
        fraud = int(i % 10 == 0)  # 10 % gian lận, tách được theo errorBalanceOrig
        feats = [r.random() * 100 for _ in FEATURE_COLS]
        feats[FEATURE_COLS.index("errorBalanceOrig")] = 0.0 if fraud else 500 + r.random() * 100
        rows.append((*feats, fraud))
    return spark.createDataFrame(rows, FEATURE_COLS + ["isFraud"])


def test_fit_and_pr_auc_beats_base_rate(spark):  # noqa: F811
    fit, val = _df(spark, seed=1), _df(spark, 200, seed=2)
    model = fit_xgb(fit, val, 9.0, n_estimators=30, max_depth=3)
    assert pr_auc(model, val) > 0.9  # tỉ lệ cơ sở là 0,1


def test_tune_picks_best_by_val_pr_auc(spark):  # noqa: F811
    fit, val = _df(spark, seed=1), _df(spark, 200, seed=2)
    model, params, results = tune(fit, val, 9.0, grid={"max_depth": [2, 3]}, n_estimators=20)
    assert len(results) == 2 and params["max_depth"] in (2, 3)
    assert pr_auc(model, val) == max(r["val_pr_auc"] for r in results)


def test_null_feature_does_not_crash(spark):  # noqa: F811
    fit, val = _df(spark, seed=1), _df(spark, 200, seed=2)
    fit = fit.withColumn("hour_of_day", F.lit(None).cast("double"))  # cả cột null -> NaN
    model = fit_xgb(fit, val, 9.0, n_estimators=10, max_depth=2)
    assert pr_auc(model, val) > 0.5


def test_tune_rejects_param_in_both_grid_and_fixed(spark):  # noqa: F811
    df = _df(spark, 100)
    with pytest.raises(ValueError):
        tune(df, df, 9.0, grid={"max_depth": [2, 3]}, max_depth=4)
