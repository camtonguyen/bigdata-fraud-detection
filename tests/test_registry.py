"""T17 — chọn version trong registry và chấm điểm bằng model thật (registry nhỏ tạo trong tmp)."""
import json
import shutil

import pytest

pytest.importorskip("pyspark")
from src.models.registry import latest_version, resolve_version, score


def test_latest_version_only_accepts_vnnn(tmp_path):
    for v in ("v001", "v010", "v009", "v10", "vtest", "tmp"):
        (tmp_path / v).mkdir()
    (tmp_path / "v999").write_text("file, không phải thư mục")
    assert latest_version(str(tmp_path)).name == "v010"


def test_resolve_version(tmp_path):
    with pytest.raises(FileNotFoundError):
        resolve_version(str(tmp_path / "none"))
    with pytest.raises(FileNotFoundError):
        resolve_version(str(tmp_path))
    for v in ("v001", "v002"):
        (tmp_path / v).mkdir()
    assert resolve_version(str(tmp_path)).name == "v002"
    assert resolve_version(str(tmp_path), "v001").name == "v001"
    with pytest.raises(FileNotFoundError, match="v007"):
        resolve_version(str(tmp_path), "v007")


# Từ đây cần model thật; CI chỉ cài pyspark/pytest/ruff nên bỏ qua (make test chạy đầy đủ)
np = pytest.importorskip("numpy")
pytest.importorskip("xgboost")
pytest.importorskip("tensorflow")
from pyspark.sql import functions as F

from src.features.build_features import FEATURE_COLS
from src.models.autoencoder import ae_error, train_autoencoder
from src.models.hybrid import train_hybrid
from src.models.sampling import Splits
from tests.test_features import spark  # noqa: F401  (dùng lại fixture SparkSession)
from tests.test_hybrid import _df, _rows


@pytest.fixture(scope="module")
def trained(spark, tmp_path_factory):  # noqa: F811
    normal = np.array([r[1:-1] for r in _rows(600, 0) if r[-1] == 0])
    ae, scaler, p99 = train_autoencoder(normal, epochs=3)
    reg = tmp_path_factory.mktemp("registry")
    sp = Splits(None, _df(spark, 400, 1), _df(spark, 200, 2), _df(spark, 200, 3))
    train_hybrid(sp, ae, scaler, p99, reg / "v001", grid={"max_depth": [3]}, n_estimators=20)
    return reg, ae, scaler, p99


def test_score_matches_contract(spark, trained):  # noqa: F811
    reg, ae, scaler, p99 = trained
    df = _df(spark, 100, 4).withColumn("event_time", F.to_timestamp(F.lit("2026-01-01 01:00:00")))
    out = score(df, model_dir=str(reg))
    assert out.columns == df.columns + ["ae_score", "hybrid_score", "is_fraud_pred"]
    pdf = out.orderBy("step").toPandas()
    err = ae_error(ae, np.array([r[1:-1] for r in _rows(100, 4)]), scaler)
    np.testing.assert_allclose(pdf["ae_score"], np.minimum(err / p99, 1), rtol=1e-3)
    threshold = json.loads((reg / "v001" / "threshold.json").read_text())["threshold"]
    assert pdf["hybrid_score"].between(0, 1).all()
    assert (pdf["is_fraud_pred"] == (pdf["hybrid_score"] >= threshold)).all()
    assert (pdf["is_fraud_pred"] == pdf["isFraud"]).mean() > 0.95
    assert dict(out.dtypes)["is_fraud_pred"] == "int"


def test_score_null_feature_gives_null_ae_score(spark, trained):  # noqa: F811
    df = _df(spark, 5, 4).withColumn("amount", F.when(F.col("step") != 0, F.col("amount")))
    rows = score(df, model_dir=str(trained[0])).orderBy("step").collect()
    assert rows[0]["ae_score"] is None  # F.least bỏ qua null: không được thành 1.0
    assert all(r["ae_score"] is not None for r in rows[1:])


def test_score_rejects_other_feature_order(spark, trained, tmp_path):  # noqa: F811
    shutil.copytree(trained[0] / "v001", tmp_path / "v001")
    (tmp_path / "v001" / "feature_cols.json").write_text(json.dumps(FEATURE_COLS[::-1]))
    with pytest.raises(ValueError, match="feature_cols"):
        score(_df(spark, 5, 4), model_dir=str(tmp_path))


def test_score_works_on_streaming_dataframe(spark, trained, tmp_path):  # noqa: F811
    df = _df(spark, 20, 4)
    df.write.parquet(str(tmp_path / "in"))
    q = (score(spark.readStream.schema(df.schema).parquet(str(tmp_path / "in")), model_dir=str(trained[0]))
         .writeStream.format("memory").queryName("scored").trigger(availableNow=True).start())
    q.awaitTermination()
    assert spark.table("scored").filter("hybrid_score is not null").count() == 20
