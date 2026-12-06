import os
import subprocess
import sys

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

from src.features.build_features import FEATURE_COLS, build_features


@pytest.fixture(scope="module")
def spark():
    if subprocess.run(["java", "-version"], check=False, capture_output=True).returncode != 0:
        pytest.skip("Java not installed (CI runs this test)")
    # Worker dùng đúng Python của venv, tránh lệch phiên bản với python3 mặc định của máy
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    yield s
    s.stop()


def test_filters_and_error_balance(spark):
    rows = [(1, "TRANSFER", 100.0, "C1", 100.0, 0.0, "C2", 0.0, 0.0, 1, 0),
            (1, "PAYMENT", 10.0, "C3", 50.0, 40.0, "M1", 0.0, 0.0, 0, 0)]
    cols = ["step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
            "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud"]
    out = build_features(spark.createDataFrame(rows, cols)).collect()
    assert len(out) == 1
    assert out[0]["errorBalanceOrig"] == 0.0
    assert out[0]["errorBalanceDest"] == 100.0


def test_feature_cols_and_derived_values(spark):
    cols = ["step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
            "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud"]
    rows = [(25, "CASH_OUT", 50.0, "C1", 100.0, 50.0, "C2", 10.0, 60.0, 0, 0),
            (26, "TRANSFER", 20.0, "C3", 20.0, 0.0, "C4", 0.0, 20.0, 0, 0),
            (3, "CASH_IN", 5.0, "C5", 0.0, 5.0, "C6", 0.0, 0.0, 0, 0)]
    out = {r["nameOrig"]: r for r in build_features(spark.createDataFrame(rows, cols)).collect()}
    assert set(out) == {"C1", "C3"}  # CASH_IN bị loại
    assert all(c in out["C1"].asDict() for c in FEATURE_COLS)
    assert out["C1"]["hour_of_day"] == 1 and out["C3"]["hour_of_day"] == 2  # step % 24
    assert out["C1"]["is_transfer"] == 0 and out["C3"]["is_transfer"] == 1
