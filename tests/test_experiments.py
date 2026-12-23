"""T25 — độ đo cho mô hình một cột điểm (Autoencoder, luật), kiểm tra registry, bảng markdown (dữ liệu giả, không cần HDFS).

Cần numpy và TensorFlow vì `experiments` import `hybrid` → `autoencoder`; CI chỉ cài pyspark/pytest/ruff nên bỏ qua.
"""
import json
import math

import pytest

pytest.importorskip("numpy")
pytest.importorskip("tensorflow")
from src.features.build_features import FEATURE_COLS
from src.models.experiments import (
    COLS,
    check_registry,
    evaluate_score,
    rule_metrics,
    score_threshold,
    to_markdown,
)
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


def test_rule_metrics_uses_average_precision_not_interpolated_area(spark):  # noqa: F811
    # luật chỉ bắt 1 trong 4 vụ gian lận, không báo nhầm: Precision 1, Recall 0,25
    df = spark.createDataFrame([(1, 1), (1, 0), (1, 0), (1, 0), (0, 0), (0, 0)],
                               "isFraud int, isFlaggedFraud int")  # int như cột thật
    m = rule_metrics(df)
    assert m["precision"] == 1.0 and math.isclose(m["recall"], 0.25) and math.isclose(m["f1"], 0.4)
    assert math.isclose(m["pr_auc"], 0.75)  # AP = 0,25×1 + 0,75×(4/6); không phải 0,25 hay diện tích nội suy của Spark
    assert math.isclose(m["roc_auc"], 0.625)  # (1 + TPR - FPR) / 2


def test_check_registry_rejects_other_feature_cols(tmp_path):
    (tmp_path / "feature_cols.json").write_text(json.dumps(FEATURE_COLS))
    check_registry(tmp_path)
    (tmp_path / "feature_cols.json").write_text(json.dumps(FEATURE_COLS[:-1]))
    with pytest.raises(ValueError, match="feature_cols"):
        check_registry(tmp_path)


def test_to_markdown_has_columns_and_metadata():
    rows = [{"model": "Hybrid", **{c: 0.5 for c in COLS}}, {"model": "LR", **{c: 0.25 for c in COLS}}]
    meta = {"base_rate": 0.0323, "n_test": 51286, "test_from_step": 595, "registry": "v001", "source": "paysim.csv"}
    md = to_markdown(rows, meta)
    assert "| XGBoost + ae_log_error | 0.5000 |" in md and "| LR | 0.2500 |" in md
    assert "step >= 595" in md and "51286" in md and "0.0323" in md and "v001" in md and "paysim.csv" in md
