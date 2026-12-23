# Data contract (T02 – Tố, review: Hoà)

Thống nhất định dạng giữa các mảng để mỗi người làm song song, dùng dữ liệu giả (các ví dụ bên dưới) cho tới khi phần trước hoàn thành. Muốn đổi contract: mở PR sửa file này và báo người dùng phần đó.

Quy ước chung: thời gian UTC, ISO-8601 (`2026-11-20T08:00:00Z`); điểm số là float trong [0, 1]; cờ nhãn là int 0/1; tên cột giữ nguyên PaySim (camelCase) cho tới tầng Hive. **Các trường số (`step`, `amount`, số dư, `isFraud`…) trong JSON là number, không phải chuỗi**: Producer phải ép kiểu sau khi đọc CSV (`csv.DictReader` trả chuỗi).

## 1. Message Kafka `transactions` (Producer T18 → Streaming T19)

Topic `transactions`, 3 partition, key = `nameOrig`, value = JSON (UTF-8).

| Trường | Kiểu | Ghi chú |
|---|---|---|
| `tx_id` | string | UUID, Producer sinh |
| `event_time` | string (ts) | `start_time + step giờ`; `start_time` do Producer truyền vào (`--start-time`, mặc định 2026-01-01T00:00:00Z), **luôn là 00:00 UTC** để giờ của `event_time` khớp feature `hour_of_day = step % 24` |
| `step`, `type`, `amount`, `nameOrig`, `oldbalanceOrg`, `newbalanceOrig`, `nameDest`, `oldbalanceDest`, `newbalanceDest`, `isFraud`, `isFlaggedFraud` | như `PAYSIM_SCHEMA` (`src/common/schema.py`) | giữ nguyên cột gốc |

```json
{"tx_id": "7b0f9f0e-5c1a-4d6e-9a53-1f2b6c1d0a11", "event_time": "2026-01-01T01:00:00Z", "step": 1,
 "type": "TRANSFER", "amount": 181.0, "nameOrig": "C1305486145", "oldbalanceOrg": 181.0,
 "newbalanceOrig": 0.0, "nameDest": "C553264065", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
 "isFraud": 1, "isFlaggedFraud": 0}
```

Streaming chỉ chấm điểm `TRANSFER` và `CASH_OUT` (xem `FRAUD_TYPES` trong `src/features`); các loại khác bị loại, không ghi vào `predictions`.

## 2. Message Kafka `fraud-alerts` (Streaming T20 → Dashboard T22)

Topic `fraud-alerts`, 3 partition, key = `nameOrig`. Chỉ phát giao dịch có `is_fraud_pred = 1`; ngưỡng chỉ áp dụng ở một chỗ là `score()`, sink không tự so ngưỡng. Value = toàn bộ trường của message 1, thêm các trường dưới đây; **không có trường nào khác ngoài contract** (muốn thêm thì sửa file này trước):

| Trường | Kiểu | Ghi chú |
|---|---|---|
| `ae_score` | float | lỗi tái tạo của Autoencoder, chuẩn hóa theo `ae_p99` (mục 4); chỉ để hiển thị, XGBoost dùng `ae_log_error` |
| `hybrid_score` | float | xác suất gian lận của XGBoost đã dùng lỗi tái tạo làm đặc trưng (tên `hybrid_score` giữ nguyên để không đổi DDL, sink, dashboard) |
| `is_fraud_pred` | int | `hybrid_score >= threshold` |
| `reason` | string | luôn là `high_hybrid_score` (chưa có quy tắc lý do khác) |
| `processed_time` | string (ts) | lúc Spark chấm điểm xong. `event_time` là thời gian mô phỏng nên T26 đo latency = `processed_time` − timestamp Kafka (cột `timestamp` khi đọc từ Kafka), không dùng `event_time` |

```json
{"tx_id": "7b0f9f0e-5c1a-4d6e-9a53-1f2b6c1d0a11", "event_time": "2026-01-01T01:00:00Z", "step": 1,
 "type": "TRANSFER", "amount": 181.0, "nameOrig": "C1305486145", "oldbalanceOrg": 181.0,
 "newbalanceOrig": 0.0, "nameDest": "C553264065", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
 "isFraud": 1, "isFlaggedFraud": 0, "ae_score": 0.81, "hybrid_score": 0.92,
 "is_fraud_pred": 1, "reason": "high_hybrid_score", "processed_time": "2026-11-20T08:00:01Z"}
```

## 3. Bảng Hive (T07, DDL: `sql/hive/01_create_tables.sql`)

Database `fraud`, external Parquet trên HDFS `/data/curated/<bảng>`. Cách ánh xạ từ message:

| Bảng | Partition | Nguồn | Khác tên so với message |
|---|---|---|---|
| `transactions_raw` | không | CSV PaySim nạp batch (T08) | không có `tx_id`, `event_time` |
| `predictions` | `dt` | mọi giao dịch đã chấm điểm (T20) | `is_fraud_label` = `isFraud`; chỉ giữ `tx_id, step, type, amount`, `ae_score`, `hybrid_score`, `is_fraud_pred`, `event_time`, `processed_time`, **`kafka_ts`** (timestamp Kafka đầu vào, để T26 tính latency từ Hive) |
| `fraud_alerts` | `dt` | message 2 (T20) | `alert_time` = `processed_time`; giữ `tx_id, nameOrig, nameDest, amount, hybrid_score, reason` |

`dt` = `date(event_time)` định dạng `yyyy-MM-dd`. Ghi chú cho báo cáo: `processed_time` là `current_timestamp()` của Spark, tức giờ bắt đầu micro-batch, nên latency đo được hơi thấp hơn thực tế.

## 4. Model registry (T16 → T17 → T19)

```
models/registry/<version>/
  feature_cols.json     # danh sách cột đặc trưng theo đúng thứ tự FEATURE_COLS (src/features)
  xgb/                  # PipelineModel.save() ([VectorAssembler, SparkXGBClassifierModel]); nạp bằng PipelineModel.load,
                        # nhận thẳng các cột feature_cols + ae_log_error (không cần gom vector trước)
  autoencoder.keras
  scaler.json           # {"mean": [...], "std": [...]} theo thứ tự feature_cols
                        # mean/std của dữ liệu SAU signed log (xem bên dưới), không phải số thô
  threshold.json        # {"ae_p99": 0.05, "threshold": 0.6}
```

- `<version>` zero-pad 3 chữ số: `v001`, `v002`… (để sắp xếp chuỗi đúng thứ tự). `MODEL_DIR` trỏ tới thư mục `registry`; `MODEL_VERSION` (config/`.env.example`) chọn version, bỏ trống thì `score()` lấy version mới nhất.
- Đầu vào Autoencoder: `amount`, 4 cột số dư và `errorBalanceOrig/Dest` qua `sign(x)·log1p(|x|)` (`src.models.autoencoder.signed_log`) rồi mới chuẩn hóa bằng `scaler.json`; `score()` (T17) phải làm đúng thứ tự này (dùng `ae_error(model, X, scaler)`). Hai cột `is_transfer`, `hour_of_day` giữ nguyên. Đo trên PaySim: PR-AUC test của riêng AE tăng từ ≈ 0,70 (chuẩn hóa thô) lên ≈ 1,00.
- Mô hình cuối là XGBoost nhận thêm đặc trưng `ae_log_error = log1p(ae_error)` (lỗi gốc, không cắt, để giữ độ lớn); không có công thức trộn điểm. `ae_score = min(ae_error / ae_p99, 1)` chỉ để hiển thị; `ae_p99` = phân vị 99 của `ae_error` trên giao dịch bình thường của đoạn huấn luyện Autoencoder.
- Chia theo `step`: test là phần cuối; phần train chia tiếp, đoạn đầu (một nửa số `step`) huấn luyện Autoencoder trên giao dịch bình thường, đoạn sau huấn luyện XGBoost, để lỗi tái tạo mà XGBoost thấy là out-of-sample như trên test. XGBoost không dùng AE (để so sánh) học trên cùng đoạn sau.
- Validation = 20% số `step` cuối của đoạn XGBoost (không dùng để fit): XGBoost học trên 80% đầu của đoạn đó; early stopping và chọn tham số theo PR-AUC trên validation; `threshold` là điểm trên đường PR của validation có F1 cao nhất (`choose_threshold` trong `src/models/hybrid.py`), ghi vào `threshold.json` và chỉ áp dụng trong `score()`. Test chỉ dùng để báo cáo kết quả.
- Hàm dùng chung: `src.models.registry.score(df) -> df` nhận df đã qua `build_features`, thêm `ae_score`, `hybrid_score`, `is_fraud_pred`. Cho tới khi có model thật, T19 dùng bản giả trả điểm cố định/ngẫu nhiên cùng chữ ký.

## 5. File kết quả cho dashboard

`results/experiments/metrics.json` (T25), `model` ∈ `LR, RF, XGBoost, Autoencoder, Hybrid` (Hybrid = XGBoost dùng thêm `ae_log_error`), thêm `Rule_isFlaggedFraud` cho luật cũ `isFlaggedFraud`:
```json
[{"model": "XGBoost", "pr_auc": 0.85, "roc_auc": 0.99, "precision": 0.9, "recall": 0.8, "f1": 0.85, "threshold": 0.5}]
```

`threshold` là ngưỡng đã dùng để tính Precision/Recall/F1 trên tập test (max-F1 trên `val`; luật: 1.0). Dashboard có thể bỏ qua khóa này. `pr_auc` của các mô hình là `areaUnderPR` của Spark, riêng `Rule_isFlaggedFraud` là Average Precision (luật chỉ có điểm 0/1, AP = P×R + (1−R)×tỷ lệ gian lận), nên không so trực tiếp hai loại.

`results/benchmark/benchmark.csv` (T26):
```
rate_tx_per_s,throughput,p50_latency_ms,p95_latency_ms
100,98.5,420,910
```

`throughput` (giao dịch/giây) = tổng `numInputRows` trong `StreamingQueryProgress` của query ghi `predictions` (mọi message đọc từ Kafka, kể cả loại bị lọc) chia thời gian đo. Không đếm từ bảng `predictions`.
