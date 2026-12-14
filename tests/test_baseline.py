"""T13 — LR/RF baseline: class weight, signed log, chọn ngưỡng, độ đo (dữ liệu giả, không cần HDFS)."""
import math
import random

import pytest

np = pytest.importorskip("numpy")  # pyspark.ml cần numpy; CI chỉ cài pyspark/pytest/ruff: chạy đầy đủ ở local
from pyspark.sql import functions as F

from src.features.build_features import FEATURE_COLS
from src.models.baseline import (
    LOG_COLS,
    WEIGHT,
    add_class_weight,
    choose_threshold,
    evaluate,
    make_pipeline,
    run,
)
from tests.test_features import spark  # noqa: F401  (dùng lại fixture SparkSession)


def _df(spark, n=400, seed=0):  # noqa: F811
    r = random.Random(seed)
    rows = []
    for i in range(n):
        fraud = int(i % 10 == 0)  # 10 % gian lận, tách được theo errorBalanceOrig như PaySim
        f = [r.random() * 1e5 for _ in FEATURE_COLS]
        f[FEATURE_COLS.index("errorBalanceOrig")] = 0.0 if fraud else 5e5 + r.random() * 1e5
        f[FEATURE_COLS.index("is_transfer")] = float(r.random() < 0.5)
        f[FEATURE_COLS.index("hour_of_day")] = float(i % 24)
        rows.append((*f, fraud))
    return spark.createDataFrame(rows, FEATURE_COLS + ["isFraud"])


def test_class_weight_balances_two_classes(spark):  # noqa: F811
    w = add_class_weight(_df(spark)).groupBy("isFraud").agg(F.sum(WEIGHT).alias("w")).collect()
    totals = {r.isFraud: r.w for r in w}
    assert math.isclose(totals[0], totals[1])  # 360 * 0,1 = 40 * 0,9


@pytest.mark.parametrize("cond", ["isFraud = 0", "isFraud = 1", "isFraud = 2"])
def test_class_weight_rejects_single_class_or_empty(spark, cond):  # noqa: F811
    with pytest.raises(ValueError):
        add_class_weight(_df(spark, 50).filter(cond))


def test_lr_signed_log_keeps_sign(spark):  # noqa: F811
    df = spark.createDataFrame([(-100.0, 100.0)], ["errorBalanceOrig", "amount"])
    sql = make_pipeline("lr").getStages()[0]
    out = sql.transform(df.select("*", *[F.lit(0.0).alias(c) for c in LOG_COLS
                                         if c not in ("errorBalanceOrig", "amount")])).first()
    assert math.isclose(out.errorBalanceOrig_slog, -math.log1p(100))
    assert math.isclose(out.amount_slog, math.log1p(100))


def test_make_pipeline_rejects_unknown_kind():
    with pytest.raises(ValueError):
        make_pipeline("svm")


def test_choose_threshold():
    t, f1 = choose_threshold(np.array([0, 0, 1, 1]), np.array([0.1, 0.3, 0.7, 0.9]))
    assert f1 == 1.0 and 0.3 < t <= 0.7
    t, _ = choose_threshold(np.array([1, 0, 1, 0]), np.array([0.9, 0.5, 0.5, 0.1]))
    assert t in (0.9, 0.5)  # không cắt giữa hai điểm số bằng nhau
    with pytest.raises(ValueError):
        choose_threshold(np.zeros(3, dtype=int), np.array([0.1, 0.2, 0.3]))


@pytest.fixture(scope="module")
def trained(spark):  # noqa: F811
    return run(_df(spark, seed=1), _df(spark, 200, seed=2), _df(spark, 200, seed=3))


def test_run_lr_rf_beat_base_rate_and_match_contract(trained):
    rows, models = trained
    assert [r["model"] for r in rows] == ["LR", "RF"] and set(models) == {"LR", "RF"}
    for r in rows:
        assert {"pr_auc", "roc_auc", "precision", "recall", "f1"} <= set(r)  # data contract mục 5
        assert r["pr_auc"] > 0.9 and r["recall"] > 0.9  # tỷ lệ cơ sở là 0,1
        assert all(0 <= r[k] <= 1 for k in ("pr_auc", "roc_auc", "precision", "recall", "f1"))


def test_evaluate_threshold_above_all_scores_gives_zero_recall(spark, trained):  # noqa: F811
    m = evaluate(trained[1]["LR"], _df(spark, 200, seed=4), threshold=1.01)
    assert m["recall"] == 0 and m["precision"] == 0 and m["f1"] == 0
