"""T17 (Hoà, export model: Tố) — Nạp model theo docs/data_contract.md và chấm điểm DataFrame."""
import json
import re
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.config import MODEL_DIR, MODEL_VERSION
from src.features.build_features import FEATURE_COLS

VERSION_RE = re.compile(r"v\d{3}")  # thư mục version trong registry: v001, v002… (data contract mục 4)


def latest_version(model_dir: str = MODEL_DIR) -> Path:
    root = Path(model_dir)
    versions = sorted(p for p in root.iterdir() if p.is_dir() and VERSION_RE.fullmatch(p.name)) if root.is_dir() else []
    if not versions:
        raise FileNotFoundError(f"Chưa có model trong {model_dir}")
    return versions[-1]


def resolve_version(model_dir: str = MODEL_DIR, version: str = MODEL_VERSION) -> Path:
    """Thư mục của `version` (ví dụ v001); bỏ trống thì lấy version mới nhất."""
    if not version:
        return latest_version(model_dir)
    path = Path(model_dir) / version
    if not path.is_dir():
        raise FileNotFoundError(f"Không có version {version} trong {model_dir}")
    return path


def _read_json(path: Path):
    return json.loads(path.read_text())


def score(df: DataFrame, dummy: bool = False, model_dir: str = MODEL_DIR,
          version: str = MODEL_VERSION) -> DataFrame:
    """Thêm ae_score, hybrid_score, is_fraud_pred vào df đã qua build_features (batch hoặc streaming).

    dummy=True: điểm giả để phát triển streaming/dashboard trước khi có model thật.
    """
    if dummy:
        # Băm tx_id thay vì F.rand: rand không tất định nên Spark tính lại sau khi lọc cảnh báo sẽ ra số khác (#75);
        # băm cho cùng một điểm ở mọi lần tính, kể cả khi foreachBatch chạy lại
        key = [F.col("tx_id")] if "tx_id" in df.columns else [F.col(c) for c in df.columns]
        s = F.pmod(F.xxhash64(*key), F.lit(1_000_003)) / F.lit(1_000_003)
        return (df.withColumn("ae_score", s).withColumn("hybrid_score", s)
                  .withColumn("is_fraud_pred", (s > 0.99).cast("int")))

    # import tại đây: chế độ dummy và CI không cần xgboost/tensorflow
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array

    from src.models.hybrid import AE_FEATURE, with_ae_log_error

    path = resolve_version(model_dir, version).resolve()
    cols = _read_json(path / "feature_cols.json")
    if cols != FEATURE_COLS:
        raise ValueError(f"{path.name}/feature_cols.json khác FEATURE_COLS của code: {cols}")
    limits = _read_json(path / "threshold.json")

    with_ae = with_ae_log_error(df, path / "autoencoder.keras", _read_json(path / "scaler.json"))
    xgb = PipelineModel.load((path / "xgb").as_uri())  # file://, không rơi vào HDFS mặc định
    # when(): F.least bỏ qua null nên thiếu đặc trưng sẽ thành ae_score = 1 nếu không chặn
    ae_score = F.when(F.col(AE_FEATURE).isNotNull(),
                      F.least(F.expm1(AE_FEATURE) / F.lit(limits["ae_p99"]), F.lit(1.0)))
    return (xgb.transform(with_ae)
               .withColumn("ae_score", ae_score)
               .withColumn("hybrid_score", vector_to_array("probability")[1])
               .withColumn("is_fraud_pred", (F.col("hybrid_score") >= limits["threshold"]).cast("int"))
               .select(*df.columns, "ae_score", "hybrid_score", "is_fraud_pred"))
