import json

import pytest

# CI chỉ cài pyspark/pytest/ruff: thiếu numpy hoặc tensorflow thì bỏ qua, chạy đầy đủ ở local (make test)
np = pytest.importorskip("numpy")
pytest.importorskip("tensorflow")
from src.models.autoencoder import (
    _write_json,
    ae_error,
    ae_score,
    fit_scaler,
    save_artifacts,
    scale,
    signed_log,
    train_autoencoder,
)


def _normal(n=1500, seed=0):
    # 9 đặc trưng tương quan: 3 nhân tố ẩn, AE nén được; cột hằng để thử std = 0
    rng = np.random.default_rng(seed)
    w = np.random.default_rng(123).normal(size=(3, 5))  # cấu trúc cố định giữa các seed
    z = rng.normal(size=(n, 3))
    X = np.hstack([z, z @ w, np.ones((n, 1))])
    return X + rng.normal(scale=0.05, size=X.shape)


def test_scaler_constant_column_has_unit_std():
    X = np.ones((5, 2)) * [3.0, 1.0]
    X[:, 1] = [0, 1, 2, 3, 4]
    sc = fit_scaler(X)
    assert sc["std"][0] == 1.0
    assert np.allclose(scale(X, sc)[:, 0], 0)


def test_rejects_constant_input():
    with pytest.raises(ValueError):
        train_autoencoder(np.ones((50, 4)), epochs=1)


def test_rejects_nan_input():
    X = _normal(100)
    X[3, 2] = np.nan
    with pytest.raises(ValueError):
        train_autoencoder(X, epochs=1)


def test_save_refuses_nan(tmp_path):
    with pytest.raises(ValueError):
        _write_json(tmp_path / "x.json", {"mean": [float("nan")]})


def test_ae_score_zero_p99_no_nan():
    assert np.isfinite(ae_score(np.array([0.0, 1.0]), 0.0)).all()


def test_signed_log_keeps_sign_and_leaves_other_cols():
    X = np.array([[100.0, 0, 0, 0, 0, -100.0, 0, 1, 5]])
    out = signed_log(X)
    assert np.isclose(out[0, 0], np.log1p(100)) and np.isclose(out[0, 5], -np.log1p(100))
    assert out[0, 7] == 1 and out[0, 8] == 5 and X[0, 0] == 100  # không đổi cột khác, không sửa đầu vào


def test_ae_score_clipped():
    assert list(ae_score(np.array([0.0, 0.5, 5.0]), 1.0)) == [0.0, 0.5, 1.0]


def test_anomaly_has_higher_error_and_artifacts_roundtrip(tmp_path):
    X = _normal()
    model, scaler, p99 = train_autoencoder(X, epochs=20, batch_size=256)
    err_norm = ae_error(model, _normal(500, seed=1), scaler)
    odd = _normal(500, seed=2)
    odd[:, :3] += 8  # phá cấu trúc tương quan
    err_odd = ae_error(model, odd, scaler)
    assert err_odd.mean() > 5 * err_norm.mean()
    assert (err_odd > p99).mean() > 0.8 and (err_norm > p99).mean() < 0.2  # nới: Keras không tất định giữa các bản TF

    save_artifacts(model, scaler, p99, tmp_path)
    (tmp_path / "threshold.json").write_text(json.dumps({"threshold": 0.6, "ae_p99": 0}))
    save_artifacts(model, scaler, p99, tmp_path)  # huấn luyện lại: threshold cũ phải bị bỏ
    assert json.loads((tmp_path / "threshold.json").read_text()) == {"ae_p99": p99}
    assert (tmp_path / "autoencoder.keras").exists() and (tmp_path / "scaler.json").exists()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["autoencoder.keras", "scaler.json", "threshold.json"]  # không sót file tạm
