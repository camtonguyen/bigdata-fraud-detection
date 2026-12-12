"""T12 (Tố) — Chia train/test theo step và xử lý mất cân bằng (class weight, undersampling; không SMOTE).

Cách chia theo docs/data_contract.md mục 4: test là phần cuối; train chia đôi theo số step,
nửa đầu cho Autoencoder (T15), nửa sau cho XGBoost, trong đó 20% step cuối làm validation.
Class weight dùng `src.models.baseline.add_class_weight`; chỉ gọi trên tập fit (không gọi trên val/test
để tránh tính tỉ lệ từ dữ liệu tương lai).
"""
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LABEL = "isFraud"


class Splits(NamedTuple):
    ae: DataFrame        # đoạn đầu của train, đã lọc chỉ giao dịch bình thường (isFraud=0)
    xgb_fit: DataFrame   # 80% đầu của đoạn sau, XGBoost học
    val: DataFrame       # 20% step cuối của đoạn sau: early stopping + chọn threshold
    test: DataFrame      # phần cuối, chỉ để báo cáo


def step_cutoffs(steps: list[int], train_ratio: float = 0.8) -> tuple[int, int, int]:
    """Trả (ae_end, fit_end, train_end): step <= ae_end là AE; (ae_end, fit_end] XGB fit;
    (fit_end, train_end] val; > train_end là test. Chia theo SỐ step, không theo số dòng."""
    if not 0 < train_ratio < 1:
        raise ValueError("train_ratio phải nằm trong (0, 1)")
    s = sorted(set(steps))
    n_train = int(len(s) * train_ratio)
    n_ae = n_train // 2
    n_fit = n_ae + (n_train - n_ae) * 4 // 5  # số nguyên, tránh sai số của 0.8
    if not 0 < n_ae < n_fit < n_train < len(s):
        raise ValueError("Không đủ step để chia AE / fit / val / test (mỗi phần cần ≥ 1 step)")
    return s[n_ae - 1], s[n_fit - 1], s[n_train - 1]


def split_by_step(df: DataFrame, train_ratio: float = 0.8) -> Splits:
    df = df.filter(F.col("step").isNotNull())  # dòng thiếu step không thuộc phần nào, bỏ rõ ràng
    steps = [r.step for r in df.select("step").distinct().collect()]  # ≤ 743 giá trị
    ae_end, fit_end, train_end = step_cutoffs(steps, train_ratio)
    c = F.col("step")
    return Splits(df.filter((c <= ae_end) & (F.col(LABEL) == 0)),
                  df.filter((c > ae_end) & (c <= fit_end)),
                  df.filter((c > fit_end) & (c <= train_end)),
                  df.filter(c > train_end))


def _pos_total(df: DataFrame) -> tuple[int, int]:
    r = df.agg(F.sum(F.col(LABEL)).alias("pos"), F.count("*").alias("n")).first()
    return int(r.pos or 0), r.n


def scale_pos_weight(df: DataFrame) -> float:
    """n_bình_thường / n_gian_lận, truyền cho XGBoost (T14)."""
    pos, total = _pos_total(df)
    return (total - pos) / max(pos, 1)


def undersample(df: DataFrame, normal_per_fraud: float = 10.0, seed: int = 42) -> DataFrame:
    """Giữ toàn bộ gian lận, lấy ngẫu nhiên giao dịch bình thường theo tỉ lệ normal_per_fraud:1.
    Chỉ dùng trên tập fit, không bao giờ trên val/test."""
    pos, total = _pos_total(df)
    neg = total - pos
    frac = min(1.0, pos * normal_per_fraud / max(neg, 1))
    return df.sampleBy(LABEL, {0: frac, 1: 1.0}, seed)
