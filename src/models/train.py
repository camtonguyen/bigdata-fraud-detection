"""Điểm vào huấn luyện offline.

T12 split/imbalance · T14 XGBoost · T15 Autoencoder · T16 XGBoost + ae_score (Tố) · T13 baseline LR/RF (Phúc)
"""
from src.common.config import CURATED_PATH
from src.common.spark import get_spark
from src.features.build_features import build_features
from src.models.sampling import split_by_step


def main() -> None:
    spark = get_spark("fraud-train")
    df = build_features(spark.read.parquet(f"{CURATED_PATH}/transactions_raw")).cache()
    sp = split_by_step(df)
    # TODO: baseline -> xgb_model -> autoencoder -> huấn luyện lại xgb_model với cột ae_log_error (AE học sp.ae, XGBoost học sp.xgb_fit, chọn threshold trên sp.val)
    print({name: part.count() for name, part in sp._asdict().items()})


if __name__ == "__main__":
    main()
