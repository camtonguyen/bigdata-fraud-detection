"""T16 (Tố) — Autoencoder → XGBoost: đặc trưng là ae_log_error = log1p(ae_error); `ae_score` chỉ để hiển thị.

Luồng (docs/data_contract.md mục 4): AE học trên đoạn đầu của train (T15); ae_log_error tính cho xgb_fit/val/test
(với XGBoost là out-of-sample); XGBoost huấn luyện lại 1 lần trên FEATURE_COLS + ae_log_error, early stopping và
tuning theo PR-AUC trên val; threshold chọn trên val; ghi vào models/registry/<version>/.
Không có công thức trộn điểm: hybrid_score = xác suất của XGBoost.
"""
import json
import os
import re
import shutil
import tempfile
from pathlib import Path

import numpy as np
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StructField, StructType

from src.common.config import MODEL_DIR
from src.features.build_features import FEATURE_COLS
from src.models.autoencoder import ae_error
from src.models.sampling import LABEL, Splits, scale_pos_weight
from src.models.xgb_model import GRID, pr_auc, tune

AE_FEATURE = "ae_log_error"
HYBRID_COLS = FEATURE_COLS + [AE_FEATURE]


def with_ae_log_error(df: DataFrame, ae_path: Path, scaler: dict) -> DataFrame:
    """Thêm cột ae_log_error = log1p(ae_error), giữ nguyên các cột và null gốc. Null đặc trưng -> ae_log_error null.

    mapInPandas: mỗi partition nạp autoencoder.keras từ ae_path (không kéo dữ liệu về driver).
    ponytail: ae_path phải đọc được từ mọi executor (local/volume chung); dùng HDFS/addFile khi chạy cluster nhiều máy.
    """
    schema = StructType([*df.schema.fields, StructField(AE_FEATURE, DoubleType())])
    path = str(ae_path)

    def add(batches):
        from tensorflow import keras  # import trong worker
        model = keras.models.load_model(path)
        for pdf in batches:
            X = pdf[FEATURE_COLS].to_numpy(dtype="float64", na_value=np.nan)
            pdf[AE_FEATURE] = np.log1p(ae_error(model, X, scaler))
            yield pdf

    return df.mapInPandas(add, schema)


def choose_threshold(y: np.ndarray, p: np.ndarray) -> tuple[float, float]:
    """Điểm trên đường PR có F1 cao nhất; trả (threshold, f1). `is_fraud_pred = p >= threshold`.

    val cũng dùng để early stopping và chọn tham số nên F1 này lạc quan: báo cáo dùng test_precision/test_recall.
    """
    if y.sum() == 0:
        raise ValueError("val không có giao dịch gian lận: không chọn được threshold")
    order = np.argsort(-p, kind="stable")
    y, p = y[order], p[order]
    tp = np.cumsum(y)
    k = np.arange(1, len(y) + 1)
    f1 = 2 * tp / (k + y.sum())  # = 2PR/(P+R) với P = tp/k, R = tp/tổng dương
    last = np.r_[p[1:] != p[:-1], True]  # chỉ cắt ở ranh giới giữa các điểm số khác nhau
    i = np.flatnonzero(last)[np.argmax(f1[last])]
    return float(p[i]), float(f1[i])


def _prob(model, df: DataFrame) -> tuple[np.ndarray, np.ndarray]:
    rows = (model.transform(df).select(F.col(LABEL).cast("int").alias("y"),
                                       vector_to_array("probability")[1].alias("p")).toPandas())
    return rows["y"].to_numpy(), rows["p"].to_numpy()


def next_version(model_dir: str = MODEL_DIR) -> str:
    """v001, v002… (zero-pad 3 chữ số như data contract)."""
    root = Path(model_dir)
    nums = [int(m.group(1)) for p in root.glob("v*") if (m := re.fullmatch(r"v(\d{3})", p.name))] if root.exists() else []
    return f"v{max(nums, default=0) + 1:03d}"


def train_hybrid(sp: Splits, ae_model, scaler: dict, ae_p99: float, out_dir: Path,
                 grid: dict = GRID, **xgb_params) -> dict:
    """Huấn luyện lại XGBoost với ae_log_error, chọn threshold trên val, ghi model vào out_dir. Trả báo cáo.

    Ghi vào thư mục tạm cùng cấp với registry (ẩn khỏi latest_version) rồi đổi tên vào out_dir ở bước cuối:
    lỗi giữa chừng không để version dở dang, và không bao giờ ghi đè version đã có.
    """
    if out_dir.exists():
        raise FileExistsError(f"{out_dir} đã tồn tại: không ghi đè version đã publish")
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(tempfile.mkdtemp(dir=out_dir.parent.parent, prefix=f".{out_dir.name}-"))
    cached = []
    try:
        ae_model.save(stage / "autoencoder.keras")
        fit, val, test = (with_ae_log_error(d, stage / "autoencoder.keras", scaler).cache()
                          for d in (sp.xgb_fit, sp.val, sp.test))
        cached = [fit, val, test]
        spw = scale_pos_weight(fit)
        model, params, results = tune(fit, val, spw, grid=grid, features=HYBRID_COLS, **xgb_params)
        y, p = _prob(model, val)
        threshold, val_f1 = choose_threshold(y, p)
        model.write().overwrite().save((stage / "xgb").as_uri())
        (stage / "feature_cols.json").write_text(json.dumps(FEATURE_COLS))
        (stage / "scaler.json").write_text(json.dumps(scaler, allow_nan=False))
        (stage / "threshold.json").write_text(json.dumps({"ae_p99": ae_p99, "threshold": threshold}, allow_nan=False))
        yt, pt = _prob(model, test)
        pred = pt >= threshold
        tp = int((pred & (yt == 1)).sum())
        tuned = lambda d: {k: v for k, v in d.items() if k not in ("features", "num_workers")}
        report = {"scale_pos_weight": spw, "best_params": tuned(params), "threshold": threshold, "val_f1": val_f1,
                  "val_pr_auc": max(r["val_pr_auc"] for r in results), "test_pr_auc": pr_auc(model, test),
                  "test_precision": tp / max(int(pred.sum()), 1), "test_recall": tp / max(int((yt == 1).sum()), 1),
                  "grid": [tuned(r) for r in results]}
        os.rename(stage, out_dir)  # nguyên tử; lỗi nếu out_dir vừa bị chạy song song tạo ra (không ghi đè)
        return report
    except BaseException:
        shutil.rmtree(stage, ignore_errors=True)
        raise
    finally:
        for d in cached:
            d.unpersist()
