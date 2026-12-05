"""T16 (Tố) — Autoencoder → XGBoost: đặc trưng là log1p(ae_error); `ae_score` chỉ để hiển thị."""
import numpy as np


def normalize_ae(err: np.ndarray, p99: float) -> np.ndarray:
    """Đưa reconstruction error về [0, 1] theo phân vị 99 trên giao dịch bình thường của đoạn train Autoencoder."""
    return np.clip(err / p99, 0.0, 1.0)
