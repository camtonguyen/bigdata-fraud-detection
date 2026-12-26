"""Điểm vào huấn luyện offline.

T12 split/imbalance · T14 XGBoost · T15 Autoencoder · T16 XGBoost + ae_score (Tố) · T13 baseline LR/RF (Phúc)
"""
import json
import sys
import traceback
from pathlib import Path

from py4j.protocol import Py4JError

from src.common.config import CURATED_PATH, MODEL_DIR, ROOT
from src.common.spark import get_spark
from src.features.build_features import FEATURE_COLS, build_features
from src.models.autoencoder import save_artifacts, train_autoencoder
from src.models.hybrid import next_version, train_hybrid
from src.models.sampling import split_by_step


def stop_and_exit(spark, code: int = 0) -> None:
    """Dừng Spark rồi tắt JVM với mã thoát `code`.

    XGBoost chạy ở chế độ barrier, Spark 3.5 mở luồng "Barrier task timer" không phải daemon và không bao giờ tắt.
    Ở master local luồng này nằm trong JVM của driver: chỉ gọi spark.stop() thì spark-submit vẫn treo sau khi train xong.
    """
    jvm = spark.sparkContext._jvm
    spark.stop()
    try:
        jvm.java.lang.System.exit(code)
    except (Py4JError, OSError):
        pass  # JVM tắt trước khi kịp trả lời: đúng ý muốn


def main() -> None:
    spark = get_spark("fraud-train")
    spark.sparkContext.setLogLevel("WARN")
    code = 1
    try:
        train(spark)
        code = 0
    except Exception:  # noqa: BLE001 - bắt mọi lỗi để in ra rồi thoát mã 1, không để treo
        # In lỗi trước khi tắt JVM: stdout/stderr của Python đi qua JVM, tắt trước thì mất traceback
        traceback.print_exc()
        sys.stdout.flush()
        sys.stderr.flush()
    finally:
        stop_and_exit(spark, code)  # lỗi giữa chừng cũng không để spark-submit treo


def train(spark) -> None:
    df = build_features(spark.read.parquet(f"{CURATED_PATH}/transactions_raw"))
    sp = split_by_step(df)
    # sp.ae đã lọc giao dịch bình thường; ponytail: toPandas cả đoạn AE (~1,7 triệu dòng x 9 cột), lấy mẫu nếu thiếu RAM
    pdf = sp.ae.select(FEATURE_COLS).toPandas()
    X = pdf.dropna().to_numpy(dtype="float64")
    print(f"AE: bỏ {len(pdf) - len(X)} dòng có null trên {len(pdf)} dòng")
    del pdf
    model, scaler, ae_p99 = train_autoencoder(X)
    out = ROOT / "models" / "ae_out"
    save_artifacts(model, scaler, ae_p99, out)
    print(f"AE: {len(X)} dòng, ae_p99={ae_p99:.3g}, lưu ở {out}")
    # T16: XGBoost học lại với ae_log_error (xgb_fit), early stopping + threshold trên val, ghi vào registry
    version = next_version()
    report = train_hybrid(sp, model, scaler, ae_p99, Path(MODEL_DIR) / version,
                          num_workers=spark.sparkContext.defaultParallelism)
    (ROOT / "models" / "hybrid_out").mkdir(parents=True, exist_ok=True)
    (ROOT / "models" / "hybrid_out" / f"report_{version}.json").write_text(json.dumps(report, indent=1))
    print(version, json.dumps({k: v for k, v in report.items() if k != "grid"}, indent=1))


if __name__ == "__main__":
    main()
