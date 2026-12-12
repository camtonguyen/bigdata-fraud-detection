"""T12 (Tố) — Chia train/test theo step và xử lý mất cân bằng (class weight, undersampling; không SMOTE).

Cách chia theo docs/data_contract.md mục 4: test là phần cuối; train chia đôi theo số step,
nửa đầu cho Autoencoder (T15), nửa sau cho XGBoost, trong đó 20% step cuối làm validation.
"""
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.models.baseline import add_class_weight  # noqa: F401  (class weight dùng chung với T13)

LABEL = "isFraud"


class Splits(NamedTuple):
    ae: DataFrame        # đoạn đầu của train, Autoencoder chỉ học giao dịch bình thường (isFraud=0)
    xgb_fit: DataFrame   # 80% đầu của đoạn sau, XGBoost học
    val: DataFrame       # 20% step cuối của đoạn sau: early stopping + chọn threshold
    test: DataFrame      # phần cuối, chỉ để báo cáo


def step_cutoffs(steps: list[int], train_ratio: float = 0.8) -> tuple[int, int, int]:
    """Trả (ae_end, fit_end, train_end): step <= ae_end là AE; (ae_end, fit_end] XGB fit;
    (fit_end, train_end] val; > train_end là test. Chia theo SỐ step, không theo số dòng."""
    s = sorted(set(steps))
    if len(s) < 10:
        raise ValueError("Cần ít nhất 10 step khác nhau để chia train/val/test")
    n_train = int(len(s) * train_ratio)
    n_ae = n_train // 2
    n_fit = n_ae + int((n_train - n_ae) * 0.8)
    return s[n_ae - 1], s[n_fit - 1], s[n_train - 1]


def split_by_step(df: DataFrame, train_ratio: float = 0.8) -> Splits:
    steps = [r.step for r in df.select("step").distinct().collect()]  # ≤ 743 giá trị
    ae_end, fit_end, train_end = step_cutoffs(steps, train_ratio)
    c = F.col("step")
    return Splits(df.filter(c <= ae_end),
                  df.filter((c > ae_end) & (c <= fit_end)),
                  df.filter((c > fit_end) & (c <= train_end)),
                  df.filter(c > train_end))


def scale_pos_weight(df: DataFrame) -> float:
    """n_bình_thường / n_gian_lận, truyền cho XGBoost (T14)."""
    pos = df.filter(F.col(LABEL) == 1).count()
    return (df.count() - pos) / max(pos, 1)


def undersample(df: DataFrame, normal_per_fraud: float = 10.0, seed: int = 42) -> DataFrame:
    """Giữ toàn bộ gian lận, lấy ngẫu nhiên giao dịch bình thường theo tỉ lệ normal_per_fraud:1.
    Chỉ dùng trên tập fit, không bao giờ trên val/test."""
    pos = df.filter(F.col(LABEL) == 1).count()
    neg = df.count() - pos
    frac = min(1.0, pos * normal_per_fraud / max(neg, 1))
    return df.sampleBy(LABEL, {0: frac, 1: 1.0}, seed)
