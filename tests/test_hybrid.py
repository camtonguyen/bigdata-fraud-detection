import json

import pytest
from pyspark.sql import functions as F

np = pytest.importorskip("numpy")  # CI chỉ cài pyspark/pytest/ruff: chạy đầy đủ ở local (make test)
pytest.importorskip("xgboost")
pytest.importorskip("tensorflow")
from src.features.build_features import FEATURE_COLS
from src.models.autoencoder import train_autoencoder
from src.models.hybrid import (
    AE_FEATURE,
    choose_threshold,
    next_version,
    train_hybrid,
    with_ae_log_error,
)
from src.models.sampling import Splits
from tests.test_features import spark  # noqa: F401  (dùng lại fixture SparkSession)


def test_choose_threshold_separable():
    y = np.array([0, 0, 0, 1, 1])
    p = np.array([0.1, 0.2, 0.3, 0.8, 0.9])
    t, f1 = choose_threshold(y, p)
    assert f1 == 1.0 and 0.3 < t <= 0.8
    assert ((p >= t).astype(int) == y).all()


def test_choose_threshold_ties_not_split():
    # hai điểm cùng 0.5 (một dương, một âm): không được cắt giữa chúng
    y = np.array([1, 0, 1, 0])
    p = np.array([0.9, 0.5, 0.5, 0.1])
    t, _ = choose_threshold(y, p)
    assert t in (0.9, 0.5)
    assert (p >= t).sum() in (1, 3)


def test_choose_threshold_needs_positives():
    with pytest.raises(ValueError):
        choose_threshold(np.zeros(3, dtype=int), np.array([0.1, 0.2, 0.3]))


def test_next_version(tmp_path):
    assert next_version(str(tmp_path / "none")) == "v001"
    for v in ("v001", "v009", "tmp", "v10"):  # chỉ nhận dạng v + 3 chữ số
        (tmp_path / v).mkdir()
    assert next_version(str(tmp_path)) == "v010"


def _rows(n, seed):
    rng = np.random.default_rng(seed)
    rows = []
    for i in range(n):
        fraud = int(i % 10 == 0)
        f = (rng.random(len(FEATURE_COLS)) * 10).tolist()  # float thuần: Spark không suy kiểu np.float64
        # gian lận lệch hẳn khỏi giao dịch bình thường -> lỗi tái tạo lớn
        f[FEATURE_COLS.index("errorBalanceOrig")] = 900.0 if fraud else float(rng.random() * 10)
        rows.append((i, *f, fraud))
    return rows


def _df(spark, n, seed):  # noqa: F811
    return spark.createDataFrame(_rows(n, seed), ["step"] + FEATURE_COLS + ["isFraud"])


def test_hybrid_end_to_end(spark, tmp_path):  # noqa: F811
    normal = np.array([r[1:-1] for r in _rows(600, 0) if r[-1] == 0])
    ae, scaler, p99 = train_autoencoder(normal, epochs=3)
    sp = Splits(None, _df(spark, 400, 1), _df(spark, 200, 2), _df(spark, 200, 3))
    ae.save(tmp_path / "ae.keras")
    withe = with_ae_log_error(sp.val, tmp_path / "ae.keras", scaler)
    assert withe.count() == 200 and AE_FEATURE in withe.columns
    r = train_hybrid(sp, ae, scaler, p99, tmp_path / "v001", grid={"max_depth": [3]}, n_estimators=20)
    assert r["test_pr_auc"] > 0.5 and 0 < r["threshold"] <= 1
    assert "features" not in r["best_params"] and "num_workers" not in r["best_params"]
    assert all("features" not in g and "num_workers" not in g for g in r["grid"])
    for f in ("feature_cols.json", "scaler.json", "threshold.json", "autoencoder.keras", "xgb"):
        assert (tmp_path / "v001" / f).exists()
    assert json.loads((tmp_path / "v001" / "feature_cols.json").read_text()) == FEATURE_COLS
    assert set(json.loads((tmp_path / "v001" / "threshold.json").read_text())) == {"ae_p99", "threshold"}


def test_train_hybrid_refuses_existing_and_cleans_up(spark, tmp_path):  # noqa: F811
    normal = np.array([r[1:-1] for r in _rows(600, 0) if r[-1] == 0])
    ae, scaler, p99 = train_autoencoder(normal, epochs=1)
    reg = tmp_path / "registry"
    (reg / "v001").mkdir(parents=True)
    (reg / "v001" / "keep.txt").write_text("x")
    sp = Splits(None, _df(spark, 100, 1), _df(spark, 50, 2).filter("isFraud = 0"), _df(spark, 50, 3))
    with pytest.raises(FileExistsError):
        train_hybrid(sp, ae, scaler, p99, reg / "v001")
    assert (reg / "v001" / "keep.txt").exists()
    with pytest.raises(ValueError):  # val không có gian lận -> không chọn được threshold
        train_hybrid(sp, ae, scaler, p99, reg / "v002", grid={"max_depth": [2]}, n_estimators=5)
    assert not (reg / "v002").exists() and [p.name for p in tmp_path.iterdir()] == ["registry"]


def test_ae_log_error_keeps_nulls_and_int_columns(spark, tmp_path):  # noqa: F811
    normal = np.array([r[1:-1] for r in _rows(600, 0) if r[-1] == 0])
    ae, scaler, _ = train_autoencoder(normal, epochs=1)
    ae.save(tmp_path / "ae.keras")
    df = _df(spark, 20, 1).withColumn("step", F.when(F.col("step") == 0, None).otherwise(F.col("step")))
    out = with_ae_log_error(df, tmp_path / "ae.keras", scaler)
    assert out.schema["step"].dataType == df.schema["step"].dataType and out.filter("step is null").count() == 1
