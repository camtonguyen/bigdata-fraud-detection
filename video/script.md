# Kịch bản video demo (T40 – Phúc, thuyết minh hạ tầng: Hoà; dựng video T41 – Vy)

Tổng thời lượng khoảng 10–12 phút. Quay màn hình ở 1920×1080, terminal chữ cỡ lớn, mỗi cảnh quay riêng một file để Vy dựng (T41).
Lời thoại giữ thuật ngữ chuyên ngành bằng tiếng Anh, nói nguyên lý và lý do, không đọc chi tiết code.

## Chuẩn bị trước khi quay

- `make up`, `make topics`, `make data`, `make tables`, `make train` đã chạy xong; registry đã có `v001`.
- Mở sẵn: terminal ở thư mục repo, VS Code (mở `docs/architecture.md`), trình duyệt với HDFS UI `localhost:9870`, Spark UI `localhost:8080`.
- File mẫu `data/sample/paysim_sample.csv` không có trong repo, tạo trước khi quay (cần `make data` đã tải PaySim về `data/raw/`):
  `head -n 10001 data/raw/PS_*.csv > data/sample/paysim_sample.csv`. Hoặc dùng file PaySim đầy đủ.
- Trước khi quay cảnh 5, đối chiếu lại lời thoại với số mới nhất của T25 (`results/experiments/metrics.json`) và T26 (`results/benchmark/benchmark.csv`).
- Tắt thông báo hệ điều hành, đóng tab không liên quan.

## Cảnh 1. Giới thiệu đề tài và kiến trúc (≈ 1 phút 30) – Phúc

**Màn hình:** sơ đồ kiến trúc (T03) hoặc khối sơ đồ trong `README.md`.

**Lời thoại:**
> Nhóm 9 xây dựng hệ thống phát hiện gian lận giao dịch thanh toán di động theo thời gian thực. Dữ liệu là PaySim, khoảng 6,3 triệu giao dịch, chỉ 0,13 % là fraud, nên đây là bài toán imbalanced rất nặng.
> Luồng chính: producer phát giao dịch vào Kafka, Spark Structured Streaming đọc, tạo feature, chấm điểm bằng model, rồi ghi kết quả xuống HDFS/Hive và đẩy cảnh báo sang một topic khác để dashboard hiển thị.
> Model là XGBoost kết hợp Deep Autoencoder: Autoencoder học hình dạng của giao dịch bình thường, reconstruction error của nó trở thành một feature cho XGBoost.

## Cảnh 2. Khởi động hạ tầng (≈ 1 phút 30) – Hoà

**Màn hình:** terminal → `docker compose -f infra/docker-compose.yml ps`; trình duyệt HDFS UI (Datanodes: 1 live), Spark UI (1 worker); `kafka-topics --describe --topic transactions`.

**Lời thoại:**
> Toàn bộ hạ tầng chạy bằng Docker Compose: Kafka với Zookeeper, HDFS gồm NameNode và DataNode, Spark master và worker. Một lệnh `make up` là mọi người trong nhóm có cùng môi trường.
> Topic `transactions` có 3 partition, key là tài khoản gửi, nên giao dịch của cùng một tài khoản luôn vào cùng partition và giữ đúng thứ tự.
> Hive không chạy container riêng: nhóm dùng Hive support của Spark, bảng là external table trỏ vào file Parquet trên HDFS, nhẹ hơn mà vẫn truy vấn SQL được.

## Cảnh 3. Giải thích code (≈ 3 phút 30)

Mỗi đoạn chỉ mở file, lướt phần chính, nói ý tưởng; không đọc từng dòng.

### 3a. Feature dùng chung (Phúc, ≈ 40 giây) – `src/features/build_features.py`
> Chỉ giữ TRANSFER và CASH_OUT vì fraud trong PaySim chỉ nằm ở hai loại này. Feature quan trọng nhất là độ lệch số dư trước và sau giao dịch, cộng giờ trong ngày.
> Cùng một module được gọi khi train và khi streaming, để feature lúc chạy thật giống hệt lúc học, tránh lệch offline/online.

### 3b. Chia dữ liệu và model (Phúc, ≈ 1 phút) – `src/models/sampling.py`, `hybrid.py`
> Dữ liệu chia theo thời gian, không xáo trộn, để model không nhìn thấy tương lai, tức tránh data leakage. Phần đầu train Autoencoder chỉ trên giao dịch bình thường, phần sau train XGBoost, nên reconstruction error mà XGBoost thấy là trên dữ liệu Autoencoder chưa từng học, giống lúc chạy thật.
> Threshold cảnh báo chọn trên validation set, test set chỉ dùng để báo cáo. Vì fraud rất hiếm nên nhóm dùng PR-AUC làm metric chính thay cho accuracy.

### 3c. Streaming job và sink (Hoà, ≈ 1 phút 30) – `src/streaming/fraud_stream.py`, `sinks.py`
> Spark đọc Kafka theo từng micro-batch, parse JSON theo data contract, gọi đúng module feature ở trên rồi chấm điểm bằng model mới nhất trong registry.
> Một query duy nhất ghi ra hai nơi: mọi giao dịch đã chấm điểm vào bảng predictions, giao dịch bị cảnh báo vào bảng fraud_alerts và topic fraud-alerts.
> Checkpoint lưu trên HDFS, nên khi job dừng và chạy lại, Spark đọc tiếp từ offset đã xử lý. Nhóm đã thử tắt đột ngột job 10 lần: không mất giao dịch nào; có một micro-batch bị ghi lại hai lần, nhưng điểm giống hệt nhau và lọc theo mã giao dịch là hết. Đây là đảm bảo at-least-once.

## Cảnh 4. Chạy end-to-end (≈ 2 phút 30) – Phúc

**Màn hình:** chia đôi: trái là terminal, phải là dashboard.
1. Terminal 1: `make stream` (chờ dòng `score mode: model`).
2. Terminal 2: `make dashboard`, mở `localhost:8501`.
3. Terminal 3: `python -m src.producer.paysim_producer --file data/sample/paysim_sample.csv --rate 200`.
4. Quay dashboard khoảng 30 giây cho thấy KPI, biểu đồ và bảng cảnh báo tăng dần.

**Lời thoại:**
> Producer đọc PaySim theo đúng thứ tự thời gian và phát vào Kafka với tốc độ chỉnh được, ở đây là 200 giao dịch mỗi giây. Đây là biến điều khiển khi nhóm đo throughput và latency.
> Dashboard tự refresh mỗi 2 giây. Mỗi dòng là một giao dịch bị cảnh báo, kèm hybrid score. Cột "gian lận thật" lấy từ nhãn của PaySim, chỉ có trong demo để mình thấy model cảnh báo đúng hay sai.

## Cảnh 5. Kết quả lưu trữ và phân tích (≈ 1 phút 30) – Hoà, Phúc

**Màn hình:** chạy `make tables` (chạy lại DDL để nhận các partition `dt` streaming vừa ghi), rồi mở `spark-sql` với cùng cấu hình Derby như `make tables`:
```bash
docker compose -f infra/docker-compose.yml exec -u root spark-master spark-sql \
  --conf spark.hadoop.javax.jdo.option.ConnectionURL='jdbc:derby:;databaseName=/opt/app/metastore_db;create=true' \
  --conf spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse --conf spark.jars.ivy=/tmp/.ivy2
```
```sql
SELECT dt, count(*) AS giao_dich, sum(is_fraud_pred) AS canh_bao FROM fraud.predictions GROUP BY dt;
SELECT * FROM fraud.fraud_alerts ORDER BY alert_time DESC LIMIT 5;
```
Metastore Derby nhúng chỉ cho một phiên: `make stream` đọc ghi Parquet theo đường dẫn, không mở metastore, nên vẫn để chạy được; nhưng phải thoát `spark-sql` trước khi chạy lại `make tables` (hoặc ngược lại), nếu không sẽ báo lỗi khóa `metastore_db`.

Sau đó mở trang "So sánh mô hình" và "Hiệu năng hệ thống" trên dashboard.

**Lời thoại:**
> (Hoà) Kết quả được lưu thành Parquet trên HDFS, partition theo ngày, nên truy vấn theo khoảng thời gian chỉ đọc đúng phần cần thiết.
> (Hoà) Về hiệu năng: ở 100, 1.000 và 5.000 giao dịch mỗi giây, hệ thống xử lý kịp toàn bộ, không mất, không trùng. Độ trễ tới lúc có kết quả khoảng 5 giây, chủ yếu do chu kỳ micro-batch 5 giây chứ không do model. Trên một máy, hệ thống bắt đầu không theo kịp ở khoảng 20.000 giao dịch mỗi giây; khi quá tải thì chậm đi chứ không mất dữ liệu vì giao dịch còn nằm chờ trong Kafka.
> (Phúc) Trang so sánh đặt các model cạnh nhau với rule cũ `isFlaggedFraud` của hệ thống. Rule cũ chỉ bắt được chưa tới 1 % số fraud trên tập test, còn các model học máy đều đạt PR-AUC trên 0,99. Các model gần như tương đương nhau, vì feature sai lệch số dư đã tách gần hết hai lớp; trang chọn model có PR-AUC cao nhất nên đang hiện Random Forest, còn hệ thống dùng XGBoost kết hợp Autoencoder đúng như đề tài đăng ký.

_(Số lấy từ `results/experiments/metrics.json` (T25): recall của rule 0,0048, PR-AUC thấp nhất của model học máy là LR 0,995. Hiệu năng theo `results/benchmark/benchmark.csv` và mục 3.4 Chương 3 (T26, T36): throughput 95–96 % tốc độ phát, latency tới lúc ghi xong p50 5,1–5,5 giây, mất/trùng 0/0, bắt đầu không theo kịp chu kỳ 5 giây ở khoảng 20.000 giao dịch/giây; thử tắt đột ngột ở Bảng 3.14. "Tương đương" theo cách diễn giải ở phần thực nghiệm của Chương 3 (T35). Lời thoại của Hoà ở cảnh 3c, 5 do Hoà gợi ý ở #91.)_

## Cảnh 6. Tổng kết (≈ 45 giây) – Phúc

**Lời thoại:**
> Hệ thống chạy trọn luồng từ Kafka, Spark Streaming tới HDFS/Hive và dashboard, chấm điểm từng giao dịch ngay khi đến.
> Hạn chế: PaySim là dữ liệu mô phỏng nên kết quả rất cao, chưa phản ánh dữ liệu thật; hệ thống mới chạy trên một máy.
> Hướng phát triển: thử trên dữ liệu thật, thêm feature theo lịch sử tài khoản, và triển khai trên cụm nhiều máy.

## Ghi chú cho người dựng (T41)

- Thứ tự file: `01_gioi_thieu` … `06_tong_ket`; cảnh 4 cần cắt bớt khoảng chờ, giữ đoạn số trên dashboard tăng.
- Phụ đề tiếng Việt, giữ nguyên thuật ngữ tiếng Anh như lời thoại.
- Nếu một cảnh quay lỗi, quay lại riêng cảnh đó, không cần quay lại cả video.
