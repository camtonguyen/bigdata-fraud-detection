"""T16 (Tố) — Autoencoder → đặc trưng `ae_score` cho XGBoost (không trộn điểm bằng trọng số)."""
import numpy as np


def normalize_ae(err: np.ndarray, p99: float) -> np.ndarray:
    """Đưa reconstruction error về [0, 1] theo phân vị 99 của tập train (giao dịch bình thường)."""
    return np.clip(err / p99, 0.0, 1.0)
