import pytest

pyspark = pytest.importorskip("pyspark")

from src.models.sampling import (
    scale_pos_weight,
    split_by_step,
    step_cutoffs,
    undersample,
)
from tests.test_features import spark  # noqa: F401  (dùng lại fixture SparkSession)


def test_step_cutoffs_order_and_sizes():
    ae_end, fit_end, train_end = step_cutoffs(list(range(1, 101)))
    assert (ae_end, fit_end, train_end) == (40, 72, 80)  # 40 AE + 32 fit + 8 val; test 81..100


@pytest.mark.parametrize("steps,ratio", [([1, 2, 3], 0.8), (list(range(10)), 0.1),
                                         (list(range(10)), 1.0)])
def test_step_cutoffs_rejects_bad_input(steps, ratio):
    with pytest.raises(ValueError):
        step_cutoffs(steps, ratio)


def _df(spark):  # noqa: F811
    # 100 step, mỗi step 20 dòng bình thường + 1 gian lận
    rows = [(s, 0) for s in range(1, 101) for _ in range(20)] + [(s, 1) for s in range(1, 101)]
    return spark.createDataFrame(rows, ["step", "isFraud"])


def test_split_by_step_no_overlap_and_time_order(spark):  # noqa: F811
    sp = split_by_step(_df(spark))
    bounds = [(p.agg({"step": "min"}).first()[0], p.agg({"step": "max"}).first()[0])
              for p in sp]
    assert bounds == [(1, 40), (41, 72), (73, 80), (81, 100)]
    assert sp.ae.filter("isFraud = 1").count() == 0  # AE chỉ học giao dịch bình thường
    assert sum(p.count() for p in sp) == 2100 - 40


def test_undersample_keeps_all_fraud_and_ratio(spark):  # noqa: F811
    out = undersample(_df(spark), normal_per_fraud=5, seed=1)
    assert out.filter("isFraud = 1").count() == 100
    assert 350 <= out.filter("isFraud = 0").count() <= 650  # ≈ 500, sampleBy là xác suất


def test_scale_pos_weight(spark):  # noqa: F811
    assert scale_pos_weight(_df(spark)) == 20.0
