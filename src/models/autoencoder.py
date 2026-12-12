"""T15 (Tố) — Deep Autoencoder phát hiện bất thường.

Huấn luyện chỉ trên giao dịch bình thường; điểm bất thường = reconstruction error (MSE).
"""
import json
from pathlib import Path

import numpy as np
from tensorflow import keras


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


def fit_scaler(X: np.ndarray) -> dict:
    """mean/std theo từng cột (scaler.json trong data contract). Chỉ fit trên đoạn AE của train."""
    std = X.std(axis=0)
    return {"mean": X.mean(axis=0).tolist(), "std": np.where(std == 0, 1.0, std).tolist()}


def scale(X: np.ndarray, scaler: dict) -> np.ndarray:
    return ((X - np.array(scaler["mean"])) / np.array(scaler["std"])).astype("float32")


def train_autoencoder(X_normal: np.ndarray, epochs: int = 20, batch_size: int = 1024,
                      seed: int = 42) -> tuple[keras.Model, dict, float]:
    """Huấn luyện trên giao dịch bình thường (X_normal, chưa chuẩn hóa).

    Trả (model, scaler, ae_p99); ae_p99 = phân vị 99 của ae_error trên chính tập bình thường đó.
    """
    keras.utils.set_random_seed(seed)
    scaler = fit_scaler(X_normal)
    Xs = scale(X_normal, scaler)
    model = build_autoencoder(Xs.shape[1])
    model.fit(Xs, Xs, epochs=epochs, batch_size=batch_size, validation_split=0.1, verbose=0,
              callbacks=[keras.callbacks.EarlyStopping(patience=3, restore_best_weights=True)])
    return model, scaler, float(np.percentile(reconstruction_error(model, Xs), 99))


def ae_score(ae_error: np.ndarray, ae_p99: float) -> np.ndarray:
    """Chỉ để hiển thị trên dashboard: min(ae_error / ae_p99, 1). XGBoost dùng log1p(ae_error)."""
    return np.minimum(ae_error / ae_p99, 1.0)


def save_artifacts(model: keras.Model, scaler: dict, ae_p99: float, out_dir: str | Path) -> None:
    """Ghi autoencoder.keras, scaler.json; gộp ae_p99 vào threshold.json (T16 thêm `threshold`)."""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    model.save(out / "autoencoder.keras")
    (out / "scaler.json").write_text(json.dumps(scaler))
    f = out / "threshold.json"
    th = json.loads(f.read_text()) if f.exists() else {}
    f.write_text(json.dumps({**th, "ae_p99": ae_p99}))
