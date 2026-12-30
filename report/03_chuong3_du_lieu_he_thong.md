# CHƯƠNG 3. THỰC NGHIỆM (phần mô tả dữ liệu và xây dựng hệ thống – T34)

> Bản nháp phần mô tả dữ liệu và xây dựng hệ thống của Chương 3 (Phúc). Phần thực nghiệm so sánh mô hình (T35) do Tố viết, phần hiệu năng (T36) do Hoà viết, sẽ ghép vào cùng chương. Viết dạng đoạn văn; số liệu lấy từ notebook EDA (T09), code trong repo và data contract. Hình 3.1–3.3 là biểu đồ EDA của T10 (Vy, vẽ lại bằng `python -m src.analysis.eda_figures`, lưu ở `results/figures/`). Ảnh Hình 3.4–3.9 nằm trong `final.docx`. Kết quả kiểm thử end-to-end ở mục 3.2.7 lấy từ lần chạy `make e2e` trên Docker (comment của Tố ở PR #70) và các issue lỗi #75, #76, #77, #79, #80, #81; tốc độ phát thực tế ở mục 3.2.3 lấy từ `results/benchmark/` (T26). Số mục theo `final.docx`.

## 3.1. Mô tả dữ liệu

### 3.1.1. Nguồn và quy mô

Đề tài dùng bộ dữ liệu PaySim, công bố trên Kaggle (`ealaxi/paysim1`) [1]. PaySim là dữ liệu mô phỏng: bộ sinh dữ liệu được hiệu chỉnh theo nhật ký giao dịch thật của một dịch vụ tiền di động ở châu Phi, sau đó chèn thêm hành vi gian lận. Dữ liệu thật của các dịch vụ thanh toán gần như không được công bố vì lý do riêng tư, nên PaySim là lựa chọn phổ biến để nghiên cứu phát hiện gian lận trên giao dịch di động.

Bộ dữ liệu gồm một tệp CSV với 6.362.620 giao dịch và 11 cột, mô phỏng một tháng hoạt động chia thành 743 bước thời gian (`step`), mỗi bước tương ứng một giờ. Khi kiểm tra bằng notebook EDA, dữ liệu không có giá trị thiếu và không có dòng trùng lặp. Bảng 3.1 mô tả các cột.

**Bảng 3.1. Các cột của PaySim**

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `step` | số nguyên | Bước thời gian, 1 bước = 1 giờ (1–743) |
| `type` | chuỗi | Loại giao dịch: `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER` |
| `amount` | số thực | Số tiền giao dịch |
| `nameOrig` | chuỗi | Mã tài khoản gửi |
| `oldbalanceOrg`, `newbalanceOrig` | số thực | Số dư tài khoản gửi trước và sau giao dịch |
| `nameDest` | chuỗi | Mã tài khoản nhận |
| `oldbalanceDest`, `newbalanceDest` | số thực | Số dư tài khoản nhận trước và sau giao dịch |
| `isFraud` | 0/1 | Nhãn gian lận |
| `isFlaggedFraud` | 0/1 | Cờ do luật cũ của hệ thống gắn (chuyển trên 200.000 trong một giao dịch) |

### 3.1.2. Phân bố nhãn và loại giao dịch

Chỉ 8.213 giao dịch là gian lận, chiếm 0,129 % toàn bộ dữ liệu. Gian lận chỉ xuất hiện ở hai loại giao dịch (Bảng 3.2, Hình 3.1): `TRANSFER` (4.097 vụ, tỷ lệ 0,77 %) và `CASH_OUT` (4.116 vụ, tỷ lệ 0,18 %). Điều này khớp với kịch bản gian lận của PaySim: kẻ gian chiếm quyền tài khoản, chuyển tiền sang một tài khoản trung gian rồi rút ra. Hai loại này chiếm 43,5 % số giao dịch; khi chỉ giữ hai loại, tỷ lệ gian lận tăng lên khoảng 0,30 % nhưng dữ liệu vẫn mất cân bằng rất mạnh, cứ khoảng 336 giao dịch bình thường mới có một vụ gian lận.

**Bảng 3.2. Số giao dịch và gian lận theo loại**

| Loại | Số giao dịch | Gian lận | Tỷ lệ gian lận |
|---|---|---|---|
| `CASH_OUT` | 2.237.500 | 4.116 | 0,18 % |
| `PAYMENT` | 2.151.495 | 0 | 0 % |
| `CASH_IN` | 1.399.284 | 0 | 0 % |
| `TRANSFER` | 532.909 | 4.097 | 0,77 % |
| `DEBIT` | 41.432 | 0 | 0 % |
| **Tổng** | **6.362.620** | **8.213** | **0,13 %** |

![Hình 3.1. Số giao dịch và tỷ lệ gian lận theo loại](../results/figures/eda_loai-giao-dich.png)

**Hình 3.1. Số giao dịch (trục log) và tỷ lệ gian lận theo loại giao dịch**

### 3.1.3. Số tiền và số dư

`amount` lệch phải rất mạnh: phần lớn giao dịch có giá trị nhỏ, một số ít lên tới hàng chục triệu. Giao dịch gian lận có số tiền lớn hơn rõ rệt (trung bình khoảng 1,47 triệu so với 0,31 triệu ở giao dịch bình thường; trung vị khoảng 441 nghìn so với 171 nghìn) và bị chặn ở 10 triệu, trong khi giao dịch bình thường có thể lên tới khoảng 92 triệu. Số tiền có tín hiệu nhưng tự nó chưa đủ để phân biệt hai lớp.

Tín hiệu mạnh nhất nằm ở số dư (Hình 3.2b). Gần như mọi vụ gian lận (97,8 %) chuyển hoặc rút đúng bằng toàn bộ số dư đang có (`oldbalanceOrg = amount`), trong khi giao dịch bình thường gần như không có trường hợp này. Ngược lại, khoảng 47 % giao dịch bình thường có số dư tài khoản gửi bằng 0 cả trước lẫn sau dù `amount > 0`, tức số dư không được ghi nhận, còn ở gian lận tỷ lệ này chỉ khoảng 0,3 %. Vì vậy đại lượng sai lệch `errorBalanceOrig = newbalanceOrig + amount − oldbalanceOrg` bằng 0 ở 99,5 % vụ gian lận nhưng chỉ ở 9,2 % giao dịch bình thường. Ở phía tài khoản nhận, khoảng một nửa số vụ gian lận có số dư bằng 0 cả trước lẫn sau giao dịch (tiền chuyển đi như "biến mất"), điều hầu như không xảy ra ở giao dịch bình thường. Đây là cơ sở cho hai đặc trưng sai lệch số dư ở Chương 2, và cũng là lý do kết quả trên PaySim rất cao: dữ liệu mô phỏng ghi số dư theo quy luật mà dữ liệu thật khó có được, nên kết quả phải được hiểu như một mốc trên dữ liệu này, không phải năng lực tổng quát.

![Hình 3.2a. Phân bố amount theo nhãn](../results/figures/eda_amount.png)

![Hình 3.2b. Dấu hiệu số dư theo nhãn](../results/figures/eda_so-du.png)

**Hình 3.2. Phân bố `amount` (a, trục log) và các dấu hiệu số dư (b) theo nhãn, trên giao dịch `TRANSFER` và `CASH_OUT`**

### 3.1.4. Phân bố theo thời gian

Số vụ gian lận mỗi giờ trong ngày gần như đều nhau (Hình 3.3a), trong khi số giao dịch hợp lệ rất thấp vào ban đêm và sáng sớm. Hệ quả là tỷ lệ gian lận cao nhất ở các giờ vắng giao dịch: khoảng 19–58 % trong khung 2–6 giờ, so với 0,1–0,2 % vào ban ngày. Đặc trưng `hour_of_day = step mod 24` khai thác hiện tượng này.

Theo trục thời gian dài hơn (Hình 3.3b), số vụ gian lận mỗi ngày gần như không đổi (khoảng 265 vụ/ngày) còn số giao dịch giảm mạnh sau khoảng bước 400. Do đó tỷ lệ gian lận không đồng đều giữa các đoạn thời gian. Với cách chia theo số `step` của đề tài (test là 20 % số step cuối, cắt tại bước 594), tập kiểm tra có 51.286 giao dịch `TRANSFER`/`CASH_OUT` với tỷ lệ gian lận khoảng 3,2 %, cao hơn nhiều so với khoảng 0,24 % ở phần huấn luyện. PR-AUC trên tập kiểm tra vì vậy phải được so với tỷ lệ cơ sở của chính tập đó, không phải 0,13 % của toàn bộ dữ liệu.

![Hình 3.3a. Số giao dịch và tỷ lệ gian lận theo giờ trong ngày](../results/figures/eda_theo-gio.png)

![Hình 3.3b. Số giao dịch và tỷ lệ gian lận theo ngày](../results/figures/eda_theo-ngay.png)

**Hình 3.3. Số giao dịch và tỷ lệ gian lận theo giờ trong ngày (a) và theo ngày mô phỏng (b), trên giao dịch `TRANSFER` và `CASH_OUT`**

### 3.1.5. Luật cũ `isFlaggedFraud`

Luật cũ của hệ thống chỉ gắn cờ 16 giao dịch trong toàn bộ dữ liệu, tất cả đều là `TRANSFER` và đều là gian lận thật. Luật có Precision bằng 1 nhưng chỉ bắt được 16 trên 8.213 vụ (Recall khoảng 0,19 %), nên gần như không có tác dụng. Đề tài dùng luật này làm đường cơ sở để so sánh với các mô hình học máy ở phần thực nghiệm.

## 3.2. Xây dựng hệ thống

### 3.2.1. Môi trường triển khai

Toàn bộ hạ tầng chạy bằng Docker Compose (`infra/docker-compose.yml`) trên một máy, mỗi thành phần là một container (Bảng 3.3). Cách triển khai này cho phép mọi thành viên dựng cùng một môi trường bằng một lệnh, và mô phỏng đúng vai trò của từng thành phần trong một cụm thật dù quy mô nhỏ.

**Bảng 3.3. Các container của hệ thống**

| Container | Image | Vai trò | Cổng |
|---|---|---|---|
| `zookeeper` | `confluentinc/cp-zookeeper:7.6.1` | Điều phối Kafka | 2181 |
| `kafka` | `confluentinc/cp-kafka:7.6.1` | Topic `transactions`, `fraud-alerts` (3 partition) | 9092 (máy host), 29092 (trong mạng Docker) |
| `namenode` | `bde2020/hadoop-namenode` (Hadoop 3.2.1) | NameNode của HDFS | 9870 (giao diện web), 9000 |
| `datanode` | `bde2020/hadoop-datanode` (Hadoop 3.2.1) | Lưu khối dữ liệu HDFS | – |
| `spark-master` | `fraud-spark` (Spark 3.5 + xgboost, tensorflow) | Spark master, nơi chạy `spark-submit` | 8080 (giao diện web), 7077, 4040 (Spark UI của job) |
| `spark-worker` | `fraud-spark` | Spark worker (2 lõi, 4 GB) | – |

Image `fraud-spark` dựng từ `bitnamilegacy/spark:3.5` và cài thêm XGBoost, TensorFlow, kafka-python để job huấn luyện và streaming dùng được các mô hình. Thư mục mã nguồn được gắn vào `/opt/app` trong container Spark, nên sửa code trên máy không cần dựng lại image. Hive không chạy thành container riêng: đề tài dùng Hive support có sẵn của Spark với metastore Derby nhúng, các bảng là bảng ngoài (external) trỏ vào tệp Parquet trên HDFS. Cách này giảm ba container và đủ cho nhu cầu của đề tài, đổi lại metastore chỉ phục vụ một phiên làm việc tại một thời điểm.

Các thao tác được gói trong `Makefile`: `make up` khởi động hạ tầng, `make topics` tạo topic Kafka với 3 partition, `make data` tải PaySim và nạp lên HDFS, `make tables` tạo bảng Hive, `make train` huấn luyện, `make stream` chạy job streaming, `make produce` phát giao dịch và `make dashboard` mở dashboard. Hướng dẫn cài đặt cho macOS, Linux và Windows (qua WSL2) nằm trong `docs/setup.md`. Hình 3.4 cho thấy các container đang chạy và giao diện web của HDFS, Spark.

**Hình 3.4. Các container đang chạy (`docker compose ps`) và giao diện web HDFS, Spark** (ảnh trong `final.docx`)

### 3.2.2. Nạp dữ liệu batch và bảng Hive

Luồng batch bắt đầu bằng script `download_data.sh` tải PaySim từ Kaggle, rồi `init_hdfs.sh` đưa tệp CSV lên HDFS ở `/data/raw/paysim`. Job `src/ingestion/load_to_hive.py` đọc CSV theo lược đồ cố định (`PAYSIM_SCHEMA`) ở chế độ `FAILFAST`, tức gặp giá trị không đúng kiểu thì dừng và báo lỗi thay vì âm thầm đổi thành null, rồi ghi ra định dạng Parquet ở `/data/curated/transactions_raw`. Sau khi ghi, job đếm lại số dòng trên chính tệp Parquet và dừng với mã lỗi nếu khác 6.362.620, để phát hiện sớm trường hợp tải thiếu hoặc tệp hỏng.

Parquet là định dạng cột, nén tốt và cho phép Spark chỉ đọc các cột cần dùng, nên phù hợp với cả huấn luyện lẫn truy vấn phân tích. Ba bảng Hive ngoài được tạo bằng `sql/hive/01_create_tables.sql` trong cơ sở dữ liệu `fraud` (Bảng 3.4). Hai bảng kết quả được phân vùng theo ngày (`dt`) để truy vấn theo khoảng thời gian chỉ phải đọc các thư mục liên quan; sau khi streaming ghi thêm phân vùng mới, chạy lại `make tables` để Hive nhận các phân vùng này. Hình 3.5 là một truy vấn mẫu trên bảng `fraud.predictions`.

**Bảng 3.4. Bảng Hive (Parquet trên HDFS)**

| Bảng | Phân vùng | Nội dung |
|---|---|---|
| `fraud.transactions_raw` | không | Toàn bộ PaySim, nạp một lần ở luồng batch |
| `fraud.predictions` | `dt` | Mọi giao dịch đã chấm điểm: điểm `ae_score`, `hybrid_score`, dự đoán, nhãn thật, `event_time`, `processed_time`, `kafka_ts` |
| `fraud.fraud_alerts` | `dt` | Chỉ các giao dịch bị cảnh báo: tài khoản gửi, nhận, số tiền, điểm, lý do, thời điểm cảnh báo |

**Hình 3.5. Truy vấn mẫu trên bảng `fraud.predictions` bằng `spark-sql`** (ảnh trong `final.docx`)

### 3.2.3. Producer phát lại giao dịch

Vì không có nguồn giao dịch thật, producer (`src/producer/paysim_producer.py`) đóng vai hệ thống thanh toán: đọc tệp PaySim theo thứ tự `step` và gửi từng giao dịch vào topic `transactions`. Mỗi message là một đối tượng JSON gồm 11 cột gốc với đúng kiểu số, thêm mã giao dịch `tx_id` (UUID) và thời điểm `event_time`. `event_time` được tính bằng mốc bắt đầu cộng `step` giờ, với mốc luôn là 00:00 UTC, để giờ của `event_time` khớp với đặc trưng `hour_of_day` khi huấn luyện. Khóa của message là `nameOrig`, nên mọi giao dịch của cùng một tài khoản vào cùng một partition và giữ được thứ tự.

Tốc độ phát được điều chỉnh bằng tham số `--rate` (giao dịch/giây). Thay vì nghỉ một khoảng cố định sau mỗi giao dịch, producer hẹn giờ gửi theo mốc thời gian từ lúc bắt đầu, nên thời gian gửi và sai số của lệnh nghỉ không bị cộng dồn và tốc độ trung bình bám sát giá trị đặt. Tốc độ này là biến điều khiển của phần đo hiệu năng (mục 3.4). Producer dùng thư viện kafka-python viết thuần Python nên tốc độ phát tối đa có giới hạn: khi phát nhanh nhất có thể (`--rate 0`), một tiến trình đạt khoảng 15.000 giao dịch/giây. Ở ba mức dùng để đo hiệu năng là 100, 1.000 và 5.000 giao dịch/giây, tốc độ phát thực tế đo được là 100,1; 1.000,9 và 5.004,5 giao dịch/giây, lệch không quá 0,1 % so với giá trị đặt (mục 3.4.2), nên producer không phải là điểm nghẽn. Khi cần tải cao hơn giới hạn của một tiến trình, nhóm chạy song song nhiều producer (mục 3.4.4).

### 3.2.4. Job Spark Structured Streaming

Job `src/streaming/fraud_stream.py` đọc topic `transactions` bằng nguồn Kafka của Spark Structured Streaming. Mỗi message được phân tích theo lược đồ của hợp đồng dữ liệu; message hỏng hoặc thiếu trường bắt buộc bị loại. Thời điểm Kafka nhận message được giữ lại thành cột `kafka_ts` để đo độ trễ. Sau đó job gọi đúng hàm `build_features` dùng khi huấn luyện để tạo đặc trưng, lọc hai loại `TRANSFER`, `CASH_OUT`, gọi hàm `score()` để tính `ae_score`, `hybrid_score` và `is_fraud_pred`, rồi gắn `processed_time`. Dùng chung một mô-đun đặc trưng và một hàm chấm điểm cho cả offline lẫn streaming tránh được sai lệch giữa lúc huấn luyện và lúc chạy thật.

Đầu ra do một truy vấn duy nhất xử lý bằng `foreachBatch`, kích hoạt mỗi 5 giây. Trong mỗi micro-batch, mọi giao dịch đã chấm điểm được ghi thêm vào bảng `predictions`; các giao dịch có `is_fraud_pred = 1` được ghi vào `fraud_alerts` và gửi sang topic `fraud-alerts` cho dashboard. Ngưỡng cảnh báo chỉ áp dụng ở một chỗ là `score()`, phần ghi không tự so ngưỡng. Trạng thái tiến độ đọc Kafka được lưu ở thư mục checkpoint trên HDFS, nên khi job dừng và chạy lại, Spark tiếp tục từ vị trí đã xử lý. Cơ chế `foreachBatch` bảo đảm mỗi giao dịch được xử lý ít nhất một lần: nếu job chết giữa một micro-batch, batch đó có thể được ghi lại khi khởi động lại. Job không dùng watermark vì không có phép tính nào cần giữ trạng thái giữa các giao dịch. Hình 3.6 là giao diện Spark UI khi truy vấn này đang chạy.

**Hình 3.6. Giao diện Spark UI với truy vấn `predictions` đang chạy** (ảnh trong `final.docx`)

### 3.2.5. Huấn luyện và kho mô hình

Luồng huấn luyện (`src/models/train.py`) đọc bảng `transactions_raw`, tạo đặc trưng, chia dữ liệu theo `step` thành bốn đoạn như mô tả ở Chương 2, huấn luyện Autoencoder rồi XGBoost dùng thêm lỗi tái tạo, chọn ngưỡng trên tập kiểm định và ghi kết quả vào kho mô hình `models/registry/<version>/`. Mỗi phiên bản (`v001`, `v002`…) gồm danh sách đặc trưng, mô hình XGBoost (lưu dạng `PipelineModel` của Spark), Autoencoder (`autoencoder.keras`), tham số chuẩn hóa (`scaler.json`) và ngưỡng (`threshold.json`). Phiên bản được ghi vào thư mục tạm rồi mới đổi tên, nên một lần huấn luyện lỗi giữa chừng không để lại phiên bản dở dang, và không bao giờ ghi đè phiên bản đã có. Job streaming nạp phiên bản mới nhất, hoặc phiên bản chỉ định qua biến `MODEL_VERSION`; khi kho chưa có mô hình, streaming dùng điểm giả để các thành phần phía sau vẫn chạy được. Các mô hình cơ sở LR, RF được huấn luyện riêng bằng `python -m src.models.baseline` trên cùng đoạn dữ liệu với XGBoost để so sánh công bằng.

### 3.2.6. Dashboard

Dashboard viết bằng Streamlit (`src/dashboard/`) gồm ba trang, chọn ở menu bên trái. Trang mặc định "Cảnh báo real-time" đọc topic `fraud-alerts` và tự làm mới mỗi 2 giây: bốn chỉ số (số cảnh báo trong phiên, tổng tiền nghi gian lận, điểm trung bình, tỷ lệ cảnh báo đúng theo nhãn PaySim), biểu đồ số cảnh báo theo phút và bảng 50 cảnh báo mới nhất. Trang "So sánh mô hình" đọc `results/experiments/metrics.json` để vẽ PR-AUC, ROC-AUC, Precision, Recall, F1 của các mô hình và luật cũ; trang "Hiệu năng hệ thống" đọc `results/benchmark/benchmark.csv` để vẽ throughput và độ trễ p50, p95 theo tốc độ producer. Khi chưa có Kafka hoặc chưa có kết quả, dashboard dùng dữ liệu giả cùng định dạng và ghi rõ trên giao diện, nhờ đó phần giao diện được phát triển song song với phần xử lý. Ba trang này được minh họa ở Hình 3.7, Hình 3.8 và Hình 3.9.

**Hình 3.7. Trang cảnh báo real-time của dashboard khi hệ thống chạy end-to-end** (ảnh trong `final.docx`)
**Hình 3.8. Trang so sánh mô hình của dashboard** (ảnh trong `final.docx`)
**Hình 3.9. Trang hiệu năng hệ thống của dashboard** (ảnh trong `final.docx`)

### 3.2.7. Hợp đồng dữ liệu, kiểm thử và quy trình làm việc nhóm

Để bốn thành viên làm song song, nhóm thống nhất trước một hợp đồng dữ liệu (`docs/data_contract.md`): định dạng message của hai topic Kafka, lược đồ ba bảng Hive, cấu trúc kho mô hình và định dạng tệp kết quả cho dashboard. Mỗi phần được phát triển với dữ liệu giả theo hợp đồng này cho tới khi phần trước hoàn thành.

Mã nguồn được kiểm thử tự động bằng pytest: mô-đun đặc trưng, chia dữ liệu, producer, phân tích message trong streaming, phần ghi kết quả, các mô hình và dashboard đều có test chạy trên dữ liệu nhỏ, không cần hạ tầng. Mỗi pull request chạy GitHub Actions gồm kiểm tra phong cách mã (ruff), pytest và các bước an toàn (quét lộ khóa bí mật bằng gitleaks, kiểm tra lỗ hổng thư viện bằng pip-audit, phân tích mã bằng CodeQL). Nhánh `main` được bảo vệ: mọi thay đổi phải qua pull request và được ít nhất một thành viên khác duyệt. Tiến độ theo dõi trên một bảng GitHub Projects (link trong `README.md`): mỗi task là một issue; pull request hoàn thành task ghi `Closes #<số issue>` để tự đóng issue khi merge, còn pull request mới làm một phần ghi `Refs` để issue vẫn mở.

Ngoài các test trên dữ liệu nhỏ kể trên, nhóm có một kiểm thử end-to-end (`tests/test_e2e.py`, chạy bằng `make e2e`) trên hạ tầng Docker thật. Mỗi lần chạy, test tạo 2.000 giao dịch giả theo đúng các cột của PaySim, phát qua producer với một mốc thời gian riêng để dữ liệu không lẫn với lần chạy trước, rồi kiểm tra ba điều: mọi giao dịch `TRANSFER`, `CASH_OUT` đã gửi đều có trong bảng `predictions`; cảnh báo trên topic `fraud-alerts` có đủ trường và đúng thứ tự trường theo hợp đồng dữ liệu; số cảnh báo khớp nhau giữa topic, bảng `fraud_alerts` và bảng `predictions`. Vì `foreachBatch` chỉ bảo đảm mỗi giao dịch được xử lý ít nhất một lần, các phép so sánh đếm theo `tx_id` riêng biệt thay vì đếm số dòng, để một micro-batch bị ghi lại không làm test báo lỗi sai. Hai lần chạy liên tiếp đều đạt: cả 1.019 giao dịch cần chấm điểm đều có trong `predictions`, và số cảnh báo (7 ở lần đầu, 4 ở lần sau) bằng nhau ở cả ba nơi.

Bước dashboard được kiểm tra thủ công trên cùng hạ tầng: producer phát 30.000 giao dịch ở tốc độ 200 giao dịch/giây, dashboard đọc trực tiếp topic `fraud-alerts`. Khi phát xong, số cảnh báo (87) và tổng tiền nghi gian lận trên dashboard khớp với toàn bộ nội dung của topic. Các lần chạy này dùng điểm giả vì khi đó phần chấm điểm bằng mô hình thật chưa hoàn thành, nên chỉ kiểm tra luồng dữ liệu đi đủ và khớp giữa các thành phần, không kiểm tra chất lượng cảnh báo. Luồng chạy với mô hình thật được kiểm tra lại trong các phép đo hiệu năng ở mục 3.4, cũng theo tiêu chí không mất và không trùng giao dịch.

Các lỗi phát hiện khi chạy hệ thống, hoặc khi review mã của các phần liên quan, đều được ghi thành issue trên GitHub, sửa qua pull request và đóng khi xong. Các lỗi chính gồm:

- Ở chế độ điểm giả, điểm của cảnh báo không khớp với điểm đã dùng để quyết định cảnh báo (có cảnh báo với `hybrid_score` chỉ 0,07). Nguyên nhân là điểm giả sinh bằng hàm ngẫu nhiên không tất định, và Spark tính lại biểu thức này sau khi lọc cảnh báo nên ra số khác. Nhóm chuyển sang sinh điểm giả bằng hàm băm của `tx_id` để cùng một giao dịch luôn cùng điểm, và thêm test kiểm tra điểm sau khi lọc.
- `make stream` không nhận biến `SCORE_MODE`, nên máy đã có mô hình không chạy được chế độ điểm giả, vì `docker compose exec` không kế thừa biến môi trường của shell. `Makefile` được sửa để truyền biến này vào container.
- `make train` hết bộ nhớ khi Docker được cấp 8 GB RAM, do `spark-submit` không giới hạn số lõi mà mỗi lõi mở một tiến trình Python nạp TensorFlow. Lệnh huấn luyện được giới hạn ở 2 lõi (đặt lại được qua `TRAIN_CORES`), kèm cấu hình tối thiểu và thời gian chạy trong `docs/setup.md`.
- Kafka thoát với lỗi `NodeExists` ở lần `make up` đầu tiên sau khi container được tạo lại, vì bản đăng ký broker của phiên cũ trong ZooKeeper chưa hết hạn. Cách xử lý là chờ khoảng 30 giây rồi khởi động lại riêng container Kafka; cách này được ghi vào `docs/setup.md`.
- Khi review phần đo hiệu năng, nhóm thấy lệnh đo mặc định đo ở các mức tốc độ khác với kết quả đã lưu, và kết quả chưa có tốc độ phát thực tế của producer. Mức mặc định được đổi thành 100, 1.000 và 5.000 giao dịch/giây, và tốc độ phát thực tế được ghi vào tệp kết quả.

## Tài liệu tham khảo (phần này)

[1] E. A. Lopez-Rojas, A. Elmir, and S. Axelsson, "PaySim: A financial mobile money simulator for fraud detection," in Proc. 28th European Modeling and Simulation Symposium (EMSS), 2016, pp. 249–255.
