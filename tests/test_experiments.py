"""T25 — độ đo cho mô hình một cột điểm (Autoencoder, luật) và bảng markdown (dữ liệu giả, không cần HDFS/TF)."""
import math

import pytest

pytest.importorskip("numpy")  # CI chỉ cài pyspark/pytest/ruff: chạy đầy đủ ở local
from src.models.experiments import COLS, evaluate_score, score_threshold, to_markdown
from tests.test_features import spark  # noqa: F401  (dùng lại fixture SparkSession)


def _df(spark, rows):  # noqa: F811
    return spark.createDataFrame(rows, "isFraud int, s double")


def test_evaluate_score_perfect_and_threshold(spark):  # noqa: F811
    df = _df(spark, [(0, 0.1), (0, 0.2), (0, 0.3), (1, 0.8), (1, 0.9)])
    m = evaluate_score(df, "s", 0.5)
    assert m["pr_auc"] == 1.0 and m["roc_auc"] == 1.0 and m["precision"] == m["recall"] == m["f1"] == 1.0
    t = score_threshold(df, "s")
    assert 0.3 < t <= 0.8
    assert evaluate_score(df, "s", 1.5)["recall"] == 0  # ngưỡng trên mọi điểm: không cảnh báo, F1 = 0, không chia cho 0


def test_evaluate_score_rule_like_binary_column(spark):  # noqa: F811
    # luật chỉ bắt 1 trong 4 vụ gian lận nhưng không báo nhầm: Precision 1, Recall 0,25
    df = spark.createDataFrame([(1, 1), (1, 0), (1, 0), (1, 0), (0, 0), (0, 0)], "isFraud int, s int")  # int như isFlaggedFraud
    m = evaluate_score(df, "s", 1.0)
    assert m["precision"] == 1.0 and math.isclose(m["recall"], 0.25) and math.isclose(m["f1"], 0.4)


def test_to_markdown_has_all_columns_and_base_rate():
    rows = [{"model": "Hybrid", **{c: 0.5 for c in COLS}}, {"model": "LR", **{c: 0.25 for c in COLS}}]
    md = to_markdown(rows, 0.0323)
    assert "| XGBoost + ae_log_error | 0.5000 |" in md and "| LR | 0.2500 |" in md and "0.0323" in md
