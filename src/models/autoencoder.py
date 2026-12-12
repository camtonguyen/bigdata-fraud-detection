"""T15 (Tố) — Deep Autoencoder phát hiện bất thường.

Huấn luyện chỉ trên giao dịch bình thường; điểm bất thường = reconstruction error (MSE).
"""
import json
import os
from pathlib import Path

import numpy as np
from tensorflow import keras

from src.features.build_features import FEATURE_COLS

# Cột tiền lệch phải (amount, số dư) và sai lệch số dư (có thể âm): signed log1p trước khi chuẩn hóa.
# Đo trên PaySim (3 seed): PR-AUC test 0,70 -> 1,00 so với chuẩn hóa thô. Dùng chung cho train và score() (T17).
LOG_COLS = ["amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest",
            "errorBalanceOrig", "errorBalanceDest"]
_LOG_IDX = [FEATURE_COLS.index(c) for c in LOG_COLS]


def build_autoencoder(n_features: int) -> keras.Model:
    inp = keras.Input(shape=(n_features,))
    x = keras.layers.Dense(32, activation="relu")(inp)
    x = keras.layers.Dense(16, activation="relu")(x)
    z = keras.layers.Dense(8, activation="relu")(x)
    x = keras.layers.Dense(16, activation="relu")(z)
    x = keras.layers.Dense(32, activation="relu")(x)
    out = keras.layers.Dense(n_features, activation="linear")(x)
    model = keras.Model(inp, out)
    model.compile(optimizer="adam", loss="mse")
    return model


def reconstruction_error(model: keras.Model, X: np.ndarray) -> np.ndarray:
    return np.mean(np.square(X - model.predict(X, verbose=0)), axis=1)


def signed_log(X: np.ndarray) -> np.ndarray:
    """sign(x) * log1p(|x|) trên LOG_COLS; X theo thứ tự FEATURE_COLS, chưa chuẩn hóa."""
    X = X.astype("float64", copy=True)
    X[:, _LOG_IDX] = np.sign(X[:, _LOG_IDX]) * np.log1p(np.abs(X[:, _LOG_IDX]))
    return X


def ae_error(model: keras.Model, X: np.ndarray, scaler: dict) -> np.ndarray:
    """ae_error cho X thô (FEATURE_COLS): signed_log -> chuẩn hóa -> MSE tái tạo."""
    return reconstruction_error(model, scale(signed_log(X), scaler))


def fit_scaler(X: np.ndarray) -> dict:
    """mean/std theo từng cột (scaler.json trong data contract). Chỉ fit trên đoạn AE của train."""
    std = X.std(axis=0)
    return {"mean": X.mean(axis=0).tolist(), "std": np.where(std == 0, 1.0, std).tolist()}


def scale(X: np.ndarray, scaler: dict) -> np.ndarray:
    return ((X - np.array(scaler["mean"])) / np.array(scaler["std"])).astype("float32")


def train_autoencoder(X_normal: np.ndarray, epochs: int = 20, batch_size: int = 1024,
                      seed: int = 42) -> tuple[keras.Model, dict, float]:
    """Huấn luyện trên giao dịch bình thường (X_normal thô, cột theo FEATURE_COLS).

    Trả (model, scaler, ae_p99); scaler là mean/std của dữ liệu SAU signed_log; ae_p99 = phân vị 99
    của ae_error trên chính tập bình thường đó.
    """
    if not np.isfinite(X_normal).all():
        raise ValueError("X_normal có NaN/inf (null trong đặc trưng?): lọc trước khi huấn luyện")
    if not (X_normal.std(axis=0) > 0).any():
        raise ValueError("X_normal không có cột nào biến thiên: không học được gì, kiểm tra dữ liệu")
    keras.utils.set_random_seed(seed)
    Xl = signed_log(X_normal)
    scaler = fit_scaler(Xl)
    Xs = scale(Xl, scaler)
    model = build_autoencoder(Xs.shape[1])
    # Keras lấy 10% CUỐI mảng làm validation: xáo trước để không lệch theo thứ tự partition/step
    Xf = Xs[np.random.default_rng(seed).permutation(len(Xs))]
    model.fit(Xf, Xf, epochs=epochs, batch_size=batch_size, validation_split=0.1, verbose=0,
              callbacks=[keras.callbacks.EarlyStopping(patience=3, restore_best_weights=True)])
    ae_p99 = float(np.percentile(reconstruction_error(model, Xs), 99))
    if not np.isfinite(ae_p99) or ae_p99 <= 0:
        raise ValueError(f"ae_p99={ae_p99} không hợp lệ (dữ liệu hằng hoặc huấn luyện hỏng)")
    return model, scaler, ae_p99


def ae_score(ae_error: np.ndarray, ae_p99: float) -> np.ndarray:
    """Chỉ để hiển thị trên dashboard: min(ae_error / ae_p99, 1). XGBoost dùng log1p(ae_error)."""
    return np.minimum(ae_error / max(ae_p99, 1e-12), 1.0)


def _write_json(path: Path, obj: dict) -> None:
    path.write_text(json.dumps(obj, allow_nan=False))  # NaN sẽ báo lỗi thay vì ghi JSON hỏng


def save_artifacts(model: keras.Model, scaler: dict, ae_p99: float, out_dir: str | Path) -> None:
    """Ghi autoencoder.keras, scaler.json, threshold.json = {"ae_p99"}.

    Ghi hết ra file tạm rồi mới đổi tên vào chỗ: lỗi khi đang ghi không để lại model mới đi cùng
    scaler/p99 cũ. Cố ý ghi đè threshold.json: `threshold` cũ chỉnh cho AE cũ, T16 phải đặt lại.
    """
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    model.save(out / "_new.keras")
    _write_json(out / "_scaler.tmp", scaler)
    _write_json(out / "_threshold.tmp", {"ae_p99": ae_p99})
    for tmp, final in [("_scaler.tmp", "scaler.json"), ("_threshold.tmp", "threshold.json"),
                       ("_new.keras", "autoencoder.keras")]:
        os.replace(out / tmp, out / final)
