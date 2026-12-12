"""Điểm vào huấn luyện offline.

T12 split/imbalance · T14 XGBoost · T15 Autoencoder · T16 XGBoost + ae_score (Tố) · T13 baseline LR/RF (Phúc)
"""
from pathlib import Path

from src.common.config import CURATED_PATH, MODEL_DIR
from src.common.spark import get_spark
from src.features.build_features import FEATURE_COLS, build_features
from src.models.autoencoder import save_artifacts, train_autoencoder
from src.models.sampling import split_by_step


def main() -> None:
    spark = get_spark("fraud-train")
    df = build_features(spark.read.parquet(f"{CURATED_PATH}/transactions_raw")).cache()
    sp = split_by_step(df)
    # sp.ae đã lọc giao dịch bình thường; ponytail: toPandas cả đoạn AE (~1,7 triệu dòng x 9 cột), lấy mẫu nếu thiếu RAM
    X = sp.ae.select(FEATURE_COLS).toPandas().to_numpy(dtype="float64")
    model, scaler, ae_p99 = train_autoencoder(X)
    out = Path(MODEL_DIR).parent / "ae_out"  # T16 chép vào models/registry/<version>/
    save_artifacts(model, scaler, ae_p99, out)
    print(f"AE: {len(X)} dòng, ae_p99={ae_p99:.3g}, lưu ở {out}")
    # TODO T14/T16: baseline -> xgb_model -> huấn luyện lại với ae_log_error (XGBoost học sp.xgb_fit, threshold trên sp.val)


if __name__ == "__main__":
    main()
