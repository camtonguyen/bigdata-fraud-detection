# CHƯƠNG 2. PHÂN TÍCH VÀ THIẾT KẾ (phần hệ thống – T32)

> Phần phân tích và thiết kế hệ thống của Chương 2, đặt trước phần mô hình (T33, Tố). Chương 1 đã trình bày lý thuyết của từng công nghệ; chương này trả lời hệ thống cần làm gì, gồm những khối nào, dữ liệu đi qua các khối ra sao và vì sao thiết kế như vậy. Cách cài đặt cụ thể và ảnh chụp màn hình nằm ở mục 3.2 (T34), số liệu hiệu năng ở mục 3.4 (T36). Số mục, số bảng và số hình theo `final.docx`.

## 2.1. Phân tích bài toán và yêu cầu

### 2.1.1. Bối cảnh và các bên liên quan

Một dịch vụ thanh toán di động nhận liên tục các giao dịch chuyển tiền, rút tiền, thanh toán của khách hàng. Kẻ gian chiếm quyền một tài khoản thường chuyển hết số dư sang một tài khoản trung gian rồi rút ra ngay, nên nếu chỉ phát hiện vào cuối ngày bằng một báo cáo tổng hợp thì tiền đã mất. Hệ thống cần chấm điểm từng giao dịch ngay khi nó xảy ra và báo cho bộ phận chống gian lận trong vòng vài giây.

Có ba bên tham gia. **Hệ thống thanh toán** là nguồn phát giao dịch; trong đề tài vai trò này do một producer phát lại bộ dữ liệu PaySim [1] đảm nhận, vì không có dữ liệu giao dịch thật. **Bộ phận chống gian lận** là người dùng chính: theo dõi cảnh báo theo thời gian thực và tra cứu lại lịch sử. **Nhóm phát triển mô hình** huấn luyện, đánh giá và cập nhật mô hình từ dữ liệu lịch sử. Bảng 2.1 liệt kê các yêu cầu chức năng.

### 2.1.2. Yêu cầu chức năng

**Bảng 2.1. Yêu cầu chức năng**

| Mã | Yêu cầu | Đáp ứng bởi |
|---|---|---|
| F1 | Nhận giao dịch liên tục từ hệ thống thanh toán, không làm mất giao dịch khi bộ xử lý tạm dừng | Kafka topic `transactions` |
| F2 | Chấm điểm gian lận cho từng giao dịch thuộc loại có thể gian lận (`TRANSFER`, `CASH_OUT`) | Spark Structured Streaming, hàm `score()` |
| F3 | Phát cảnh báo cho các giao dịch có điểm vượt ngưỡng | Kafka topic `fraud-alerts` |
| F4 | Lưu mọi giao dịch đã chấm điểm và mọi cảnh báo để tra cứu, phân tích bằng SQL | HDFS, bảng Hive `predictions`, `fraud_alerts` |
| F5 | Huấn luyện mô hình từ dữ liệu lịch sử, lưu thành phiên bản để luồng xử lý nạp lại | Luồng batch, kho mô hình `models/registry` |
| F6 | Hiển thị cảnh báo theo thời gian thực, kết quả so sánh mô hình và hiệu năng hệ thống | Dashboard Streamlit |

### 2.1.3. Yêu cầu phi chức năng

Để đặt mức thông lượng có căn cứ, nhóm đo tải của chính bộ dữ liệu. PaySim mô phỏng 743 giờ với 6.362.620 giao dịch, trung bình 8.563 giao dịch mỗi giờ (khoảng 2,4 giao dịch/giây); giờ đông nhất có 51.352 giao dịch, tức khoảng 14,3 giao dịch/giây. Một dịch vụ thật có thể lớn hơn PaySim hàng trăm lần, nên nhóm đặt mục tiêu thông lượng cao hơn tải đỉnh của dữ liệu nhiều bậc, để kết quả còn ý nghĩa khi quy mô tăng. Bảng 2.2 liệt kê các yêu cầu phi chức năng.

**Bảng 2.2. Yêu cầu phi chức năng**

| Mã | Yêu cầu | Mục tiêu | Kiểm chứng |
|---|---|---|---|
| N1 | Độ trễ từ lúc giao dịch vào Kafka tới lúc có kết quả | Dưới 10 giây ở tải thông thường | Mục 3.4.2 |
| N2 | Thông lượng | Tối thiểu 1.000 giao dịch/giây trên một máy (gấp khoảng 70 lần giờ đông nhất của PaySim) | Mục 3.4.2, 3.4.4 |
| N3 | Không mất giao dịch khi job xử lý bị tắt đột ngột | 0 giao dịch mất; cho phép ghi trùng nếu lọc lại được | Mục 3.4.5 |
| N4 | Mở rộng được khi tải tăng | Tăng số partition và số máy mà không đổi thiết kế | Mục 2.5 |
| N5 | Đặc trưng lúc chạy thật giống hệt lúc huấn luyện | Một mô-đun đặc trưng dùng chung | Mục 2.3.3 |
| N6 | Ai trong nhóm cũng dựng lại được toàn bộ hệ thống | Một lệnh khởi động, cấu hình nằm trong mã nguồn | Mục 3.2.1 |

### 2.1.4. Phạm vi và giả định

Đề tài chỉ chấm điểm hai loại `TRANSFER` và `CASH_OUT`, vì mọi vụ gian lận của PaySim nằm ở hai loại này (Chương 3, mục 3.1.2); các loại còn lại vẫn đi qua Kafka nhưng bị loại ở bước tạo đặc trưng. Mỗi giao dịch được chấm điểm độc lập, chỉ dựa trên thông tin của chính giao dịch đó; đặc trưng theo lịch sử tài khoản (ví dụ số giao dịch của tài khoản trong một giờ qua) không nằm trong phạm vi và được nêu ở hướng phát triển. Toàn bộ hệ thống chạy trên một máy bằng Docker Compose; mỗi thành phần vẫn là một tiến trình riêng như trong cụm thật, nhưng không có nhân bản dữ liệu giữa các máy.

## 2.2. Kiến trúc tổng thể

### 2.2.1. Hai luồng: huấn luyện theo lô và suy luận theo luồng

Hệ thống tách thành hai luồng dùng chung tầng lưu trữ và kho mô hình (Hình 2.1). **Luồng batch** chạy khi cần huấn luyện lại: đọc toàn bộ dữ liệu lịch sử trên HDFS, tạo đặc trưng, huấn luyện và ghi mô hình thành một phiên bản mới. **Luồng streaming** chạy liên tục: đọc giao dịch từ Kafka, chấm điểm bằng phiên bản mô hình mới nhất và ghi kết quả.

![Hình 2.1. Kiến trúc tổng thể](../docs/diagrams/T03-1-kien-truc-tong-the.png)

**Hình 2.1. Kiến trúc tổng thể: luồng streaming (suy luận) và luồng batch (huấn luyện) nối với nhau qua kho mô hình**

Cách chia này gần với kiến trúc Lambda [2], vốn tách lớp xử lý lô và lớp xử lý luồng, nhưng khác ở một điểm quan trọng: trong Lambda, cả hai lớp cùng tính một kết quả và phải hợp nhất ở lớp phục vụ, nên logic bị viết hai lần. Ở đây hai luồng làm hai việc khác nhau, luồng batch chỉ sinh ra mô hình còn luồng streaming chỉ dùng mô hình, nên không có bước hợp nhất kết quả. Phần logic dùng chung duy nhất là tạo đặc trưng, và phần này nằm trong một mô-đun duy nhất được cả hai luồng gọi. Huấn luyện không chạy theo luồng vì Autoencoder và XGBoost cần nhìn toàn bộ dữ liệu huấn luyện nhiều lượt, và mô hình gian lận không cần cập nhật theo từng giây. Bảng 2.3 liệt kê thành phần, đầu vào và đầu ra của từng tầng.

### 2.2.2. Các tầng của hệ thống

**Bảng 2.3. Các tầng và thành phần**

| Tầng | Thành phần | Đầu vào | Đầu ra |
|---|---|---|---|
| Nguồn | Producer Python phát lại PaySim | Tệp CSV PaySim | Message JSON vào topic `transactions` |
| Truyền tải | Kafka, 2 topic, mỗi topic 3 partition | Message từ producer và từ Spark | Message đã lưu bền, đọc lại được theo offset |
| Xử lý luồng | Spark Structured Streaming | Topic `transactions`, kho mô hình | Giao dịch đã chấm điểm, cảnh báo |
| Xử lý lô | Spark (batch), XGBoost, TensorFlow | Bảng `transactions_raw` | Một phiên bản trong kho mô hình |
| Lưu trữ | HDFS, bảng Hive ngoài định dạng Parquet | Kết quả từ Spark | Bảng `transactions_raw`, `predictions`, `fraud_alerts`; checkpoint |
| Hiển thị | Dashboard Streamlit | Topic `fraud-alerts`, tệp kết quả thực nghiệm | Ba trang: cảnh báo real-time, so sánh mô hình, hiệu năng |

Kafka đứng giữa nguồn và bộ xử lý để tách hai bên: producer không cần biết Spark có đang chạy hay không, và khi Spark chậm hơn tốc độ phát thì giao dịch nằm chờ trong Kafka thay vì bị mất [3]. Đây là cơ sở để đáp ứng yêu cầu F1 và N3. Ở chiều ra, cảnh báo cũng đi qua một topic Kafka thay vì để dashboard truy vấn trực tiếp bảng Hive, vì dashboard cần dữ liệu mới trong vài giây, còn bảng Hive phù hợp cho truy vấn phân tích hơn là đọc liên tục.

## 2.3. Luồng dữ liệu

### 2.3.1. Luồng batch (huấn luyện)

![Hình 2.2. Luồng batch chi tiết](../docs/diagrams/T03-3-luong-batch-chi-tiet.png)

**Hình 2.2. Luồng batch: từ dữ liệu gốc tới kho mô hình**

**Bảng 2.4. Các bước của luồng batch**

| Bước | Xử lý | Đầu vào | Đầu ra |
|---|---|---|---|
| B1 | Tải PaySim, đưa lên HDFS | Tệp CSV (khoảng 490 MB) | `/data/raw/paysim` trên HDFS |
| B2 | Đọc theo lược đồ cố định, kiểm tra số dòng, chuyển sang Parquet | CSV trên HDFS | Bảng `transactions_raw` (6.362.620 dòng) |
| B3 | Lọc `TRANSFER`, `CASH_OUT`; tạo 9 đặc trưng | `transactions_raw` | Bảng đặc trưng |
| B4 | Chia theo thời gian (`step`) thành bốn đoạn | Bảng đặc trưng | Đoạn Autoencoder, đoạn XGBoost, tập kiểm định, tập kiểm tra |
| B5 | Huấn luyện Autoencoder trên giao dịch bình thường; tính lỗi tái tạo | Đoạn Autoencoder | Mô hình Autoencoder, tham số chuẩn hóa |
| B6 | Huấn luyện XGBoost với đặc trưng thêm `ae_log_error`; chọn ngưỡng trên tập kiểm định | Đoạn XGBoost, tập kiểm định | Mô hình XGBoost, ngưỡng cảnh báo |
| B7 | Ghi thành một phiên bản mới | Kết quả B5, B6 | Thư mục `models/registry/vNNN/` |

Trong các bước của luồng batch (Hình 2.2, Bảng 2.4), bước B4 là điểm thiết kế quan trọng nhất. Dữ liệu được chia theo thời gian chứ không xáo trộn ngẫu nhiên, để mô hình luôn học từ quá khứ và được đánh giá trên tương lai như khi chạy thật. Autoencoder và XGBoost học trên hai đoạn thời gian khác nhau, nên lỗi tái tạo mà XGBoost nhìn thấy khi học là lỗi trên dữ liệu Autoencoder chưa từng gặp, giống tình huống trong luồng streaming. Chi tiết cách chia và lý do nằm ở mục 2.7.1 (phần mô hình).

### 2.3.2. Luồng streaming (suy luận)

![Hình 2.3. Luồng streaming chi tiết](../docs/diagrams/T03-2-luong-streaming-chi-tiet.png)

**Hình 2.3. Luồng streaming: từ producer tới dashboard**

**Bảng 2.5. Các bước của luồng streaming**

| Bước | Xử lý | Đầu vào | Đầu ra |
|---|---|---|---|
| S1 | Producer đọc PaySim theo thứ tự `step`, gắn `tx_id`, `event_time`, gửi với khóa `nameOrig` | Tệp CSV | Message JSON trong topic `transactions` |
| S2 | Spark đọc Kafka theo micro-batch, giữ thời điểm Kafka nhận message (`kafka_ts`) | Topic `transactions` | Bảng dòng chưa phân tích |
| S3 | Phân tích JSON theo lược đồ của hợp đồng dữ liệu, loại message hỏng | Chuỗi JSON | Giao dịch có kiểu dữ liệu đúng |
| S4 | Tạo đặc trưng bằng cùng mô-đun với luồng batch, lọc hai loại có thể gian lận | Giao dịch | Giao dịch kèm 9 đặc trưng |
| S5 | Chấm điểm: Autoencoder tính lỗi tái tạo, XGBoost tính xác suất, so ngưỡng | Đặc trưng, phiên bản mô hình | `ae_score`, `hybrid_score`, `is_fraud_pred` |
| S6 | Ghi kết quả của micro-batch | Giao dịch đã chấm điểm | Bảng `predictions`; bảng `fraud_alerts` và topic `fraud-alerts` (chỉ giao dịch bị cảnh báo) |
| S7 | Dashboard đọc topic cảnh báo, làm mới mỗi 2 giây | Topic `fraud-alerts` | Bảng cảnh báo, chỉ số, biểu đồ |

Hình 2.3 và Bảng 2.5 trình bày luồng này. Spark Structured Streaming xử lý theo micro-batch [4]: cứ mỗi chu kỳ kích hoạt (trigger), Spark lấy toàn bộ message mới trong Kafka kể từ lần trước và xử lý như một lô nhỏ. Chu kỳ được đặt là 5 giây. Chu kỳ ngắn hơn giảm độ trễ nhưng tăng chi phí cố định cho mỗi lô; mục 3.4.3 cho thấy giảm chu kỳ từ 5 xuống 1 giây chỉ rút độ trễ trung vị từ khoảng 5,1 xuống 3,5 giây, vì phần còn lại là thời gian xử lý của chính micro-batch.

Bước S6 dùng một truy vấn duy nhất với `foreachBatch` để ghi ra ba nơi. Nếu dùng ba truy vấn riêng, mỗi truy vấn sẽ đọc Kafka và chấm điểm lại một lần, tốn gấp ba tài nguyên và có thể cho ba kết quả lệch nhau về thời điểm. Ngưỡng cảnh báo chỉ được so ở một chỗ là bước S5; bước ghi chỉ lọc theo cột `is_fraud_pred` đã có, nên không thể xảy ra tình trạng bảng `predictions` và topic cảnh báo dùng hai ngưỡng khác nhau.

### 2.3.3. Điểm nối giữa hai luồng

Hai luồng gặp nhau ở hai chỗ. Thứ nhất là **mô-đun đặc trưng** `src/features`: cùng một hàm `build_features` được gọi ở bước B3 và S4. Nếu viết hai lần, một cho huấn luyện bằng Spark batch và một cho streaming, chỉ cần lệch một công thức (ví dụ cách tính sai lệch số dư) là mô hình nhận đầu vào khác với lúc học mà không báo lỗi gì; dùng chung một hàm loại bỏ hẳn rủi ro này (yêu cầu N5).

Thứ hai là **kho mô hình** `models/registry/`. Luồng batch ghi mỗi lần huấn luyện thành một thư mục phiên bản mới (`v001`, `v002`…), ghi vào thư mục tạm rồi mới đổi tên để không bao giờ để lại phiên bản dở dang. Luồng streaming khi khởi động nạp phiên bản mới nhất, hoặc phiên bản được chỉ định qua biến môi trường `MODEL_VERSION` khi cần quay về bản cũ. Hai luồng không gọi trực tiếp nhau, nên có thể huấn luyện lại trong khi streaming vẫn chạy bản cũ.

## 2.4. Thiết kế dữ liệu

Trước khi viết mã, nhóm thống nhất một hợp đồng dữ liệu (`docs/data_contract.md`) quy định định dạng ở mọi điểm giao giữa các thành phần. Nhờ đó bốn thành viên làm song song: phần nào chưa có đầu vào thật thì dùng dữ liệu giả đúng định dạng, ví dụ streaming dùng điểm giả cho tới khi có mô hình, dashboard dùng cảnh báo giả cho tới khi có streaming.

### 2.4.1. Message Kafka

**Bảng 2.6. Hai topic Kafka**

| Topic | Bên ghi → bên đọc | Khóa | Nội dung |
|---|---|---|---|
| `transactions` | Producer → Spark | `nameOrig` | 11 cột gốc của PaySim (giữ đúng kiểu số), thêm `tx_id` (UUID) và `event_time` |
| `fraud-alerts` | Spark → Dashboard | `nameOrig` | Toàn bộ trường của `transactions`, thêm `ae_score`, `hybrid_score`, `is_fraud_pred`, `reason`, `processed_time` |

Hai topic ở Bảng 2.6 dùng message JSON vì dễ đọc khi kiểm tra và producer, Spark, dashboard đều xử lý sẵn được. Mỗi giao dịch mang một mã `tx_id` duy nhất; mã này là khóa để lọc trùng khi đọc kết quả (mục 2.5.2) và để đối chiếu cùng một giao dịch giữa topic, bảng `predictions` và bảng `fraud_alerts` khi kiểm thử end-to-end.

**Khóa và partition.** Khóa của message là tài khoản gửi `nameOrig`, nên Kafka đưa mọi giao dịch của cùng một tài khoản vào cùng một partition và giữ đúng thứ tự giữa chúng [3]. Hiện mỗi giao dịch được chấm điểm độc lập nên thứ tự chưa ảnh hưởng tới kết quả, nhưng thiết kế này giữ được đường mở rộng sang đặc trưng theo lịch sử tài khoản mà không phải đổi cách phát dữ liệu. Mỗi topic có 3 partition, nghĩa là tối đa 3 tác vụ Spark đọc song song; khi tải tăng có thể tăng số partition và số executor mà không đổi mã nguồn.

**Thời gian.** Mỗi giao dịch có ba mốc thời gian với ba vai trò khác nhau. `event_time` là thời điểm mô phỏng của giao dịch (mốc bắt đầu cộng `step` giờ), dùng để phân vùng dữ liệu theo ngày. `kafka_ts` là lúc Kafka nhận message, còn `processed_time` là lúc Spark bắt đầu micro-batch chứa giao dịch; hiệu của hai mốc này là độ trễ tới lúc bắt đầu xử lý, chưa gồm thời gian chấm điểm và ghi dữ liệu. Không dùng `event_time` để đo độ trễ vì đó là thời gian giả lập, không phải thời gian thật.

### 2.4.2. Lưu trữ trên HDFS và bảng Hive

**Bảng 2.7. Tổ chức thư mục trên HDFS**

| Đường dẫn | Nội dung | Định dạng |
|---|---|---|
| `/data/raw/paysim` | Tệp PaySim gốc | CSV |
| `/data/curated/transactions_raw` | PaySim đã kiểm tra kiểu | Parquet |
| `/data/curated/predictions/dt=YYYY-MM-DD` | Mọi giao dịch đã chấm điểm | Parquet, phân vùng theo ngày |
| `/data/curated/fraud_alerts/dt=YYYY-MM-DD` | Giao dịch bị cảnh báo | Parquet, phân vùng theo ngày |
| `/checkpoints/sink` | Tiến độ đọc Kafka của job streaming | Định dạng nội bộ của Spark |

Dữ liệu chia hai vùng (Bảng 2.7): vùng `raw` giữ nguyên tệp gốc để có thể nạp lại bất cứ lúc nào, vùng `curated` giữ dữ liệu đã kiểm tra và kết quả. Mọi dữ liệu trong vùng `curated` dùng Parquet, định dạng lưu theo cột, nén tốt và cho phép chỉ đọc các cột cần dùng [5]. Hai bảng kết quả được phân vùng theo ngày `dt` (lấy từ `event_time`), nên truy vấn theo khoảng ngày chỉ đọc đúng các thư mục liên quan.

Ba bảng Hive là bảng ngoài (external) trỏ vào các thư mục trên. Bảng ngoài tách vòng đời của dữ liệu khỏi định nghĩa bảng: xóa hay tạo lại bảng không xóa tệp, và Spark streaming ghi thẳng tệp Parquet theo đường dẫn mà không phải đi qua Hive. Bảng `predictions` chỉ giữ các cột cần cho phân tích và đo hiệu năng (mã, loại, số tiền, điểm, dự đoán, nhãn thật, ba mốc thời gian) thay vì toàn bộ message, để bảng gọn hơn; bảng `fraud_alerts` giữ thêm tài khoản gửi, nhận và lý do cảnh báo để bộ phận chống gian lận tra cứu.

### 2.4.3. Kho mô hình

**Bảng 2.8. Nội dung một phiên bản mô hình**

| Tệp | Nội dung | Dùng ở bước |
|---|---|---|
| `feature_cols.json` | Danh sách và thứ tự 9 đặc trưng | S5 |
| `scaler.json` | Trung bình, độ lệch chuẩn để chuẩn hóa đầu vào Autoencoder | S5 |
| `autoencoder.keras` | Mô hình Autoencoder | S5 |
| `xgb/` | Mô hình XGBoost dạng `PipelineModel` của Spark | S5 |
| `threshold.json` | Ngưỡng cảnh báo và phân vị 99 % của lỗi tái tạo (`ae_p99`) | S5 |

Mọi thứ luồng streaming cần để chấm điểm nằm trong một thư mục (Bảng 2.8), kể cả tham số chuẩn hóa và ngưỡng. Nhờ vậy một phiên bản là một đơn vị hoàn chỉnh: không thể xảy ra tình trạng nạp mô hình mới nhưng dùng ngưỡng cũ. Ngưỡng được đọc từ tệp chứ không viết cứng trong mã, nên đổi mô hình không phải sửa mã nguồn. Các quyết định thiết kế chính được tổng hợp ở Bảng 2.9.

## 2.5. Các quyết định thiết kế

### 2.5.1. Bảng tổng hợp

**Bảng 2.9. Các quyết định thiết kế chính và phương án thay thế**

| Vấn đề | Lựa chọn | Phương án thay thế | Lý do và đánh đổi |
|---|---|---|---|
| Mô hình xử lý luồng | Micro-batch của Spark Structured Streaming, chu kỳ 5 giây | Xử lý từng sự kiện bằng Apache Flink [6] | Độ trễ vài giây đủ cho bài toán cảnh báo; dùng chung Spark với luồng huấn luyện nên chỉ cần một công cụ, một bộ hàm đặc trưng. Đổi lại độ trễ không xuống dưới khoảng 1 giây được |
| Đảm bảo xử lý | Ít nhất một lần (at-least-once), lọc trùng theo `tx_id` khi đọc | Đúng một lần (exactly-once) bằng ghi có giao dịch | `foreachBatch` ghi ra ba nơi khác nhau (hai bảng và một topic), khó ghi nguyên tử cùng lúc. Chấp nhận trùng hiếm khi có sự cố, đổi lại thiết kế đơn giản |
| Số truy vấn streaming | Một truy vấn, ghi ba nơi trong `foreachBatch` | Ba truy vấn riêng | Đọc Kafka và chấm điểm một lần; kết quả ba nơi khớp nhau |
| Trạng thái giữa các giao dịch | Không giữ trạng thái, không dùng watermark | Đặc trưng cửa sổ theo tài khoản | Mô hình chỉ cần thông tin của từng giao dịch; không có trạng thái nên khởi động lại nhanh, không tốn bộ nhớ |
| Hive | Hive support có sẵn trong Spark, metastore Derby nhúng | Container Hive Metastore và HiveServer2 riêng | Bớt ba container, nhẹ hơn cho máy 8 GB RAM. Đổi lại Derby chỉ cho một phiên dùng tại một thời điểm |
| Định dạng lưu | Parquet, phân vùng theo ngày | CSV hoặc JSON | Lưu theo cột, nén tốt, truy vấn chỉ đọc cột và ngày cần thiết |
| Khóa partition Kafka | `nameOrig` | Không khóa (chia đều vòng tròn) | Giữ thứ tự theo tài khoản, sẵn sàng cho đặc trưng theo lịch sử. Đổi lại tài khoản có rất nhiều giao dịch có thể làm lệch tải giữa các partition |
| Điểm bắt đầu đọc Kafka | Từ cuối topic khi chạy lần đầu, sau đó theo checkpoint | Từ đầu topic | Lần đầu chỉ chấm giao dịch mới, không xử lý lại dữ liệu cũ; các lần sau tiếp tục đúng chỗ đã dừng |
| Triển khai | Docker Compose trên một máy | Cụm nhiều máy, Kubernetes | Cả nhóm dựng cùng môi trường bằng một lệnh; đủ để kiểm chứng thiết kế. Không có nhân bản dữ liệu, nên không chịu được hỏng máy |

### 2.5.2. Chịu lỗi

Để phục hồi khi job streaming dừng (do lỗi hoặc bị tắt), Spark ghi tiến độ đọc Kafka của từng micro-batch vào thư mục checkpoint trên HDFS trước khi xử lý, và đánh dấu hoàn tất sau khi ghi xong. Khi chạy lại, Spark đọc checkpoint và xử lý lại micro-batch chưa được đánh dấu hoàn tất, rồi đọc tiếp từ vị trí đó [4]. Vì giao dịch vẫn nằm trong Kafka cho tới khi hết hạn lưu, không có giao dịch nào bị bỏ qua.

Trường hợp duy nhất gây trùng là job chết sau khi đã ghi một phần kết quả của micro-batch nhưng trước khi đánh dấu hoàn tất: khi chạy lại, micro-batch đó được ghi thêm một lần. Bản ghi trùng có cùng `tx_id` và cùng điểm (vì cùng dữ liệu vào, cùng mô hình), nên chỉ cần lọc theo `tx_id` khi truy vấn. Mục 3.4.5 kiểm chứng điều này bằng cách tắt đột ngột job 15 lần (2 lượt) trong khi đang chạy: không mất giao dịch nào, và có đúng một micro-batch bị ghi trùng.

### 2.5.3. Khả năng mở rộng

Thiết kế không phụ thuộc vào việc chạy trên một máy. Muốn tăng thông lượng, chỉ cần tăng số partition của topic `transactions` và số executor của Spark: mỗi partition được một tác vụ đọc và xử lý song song, và vì mỗi giao dịch được chấm điểm độc lập nên không cần trao đổi dữ liệu giữa các tác vụ. HDFS và Kafka khi chạy trên cụm nhiều máy có nhân bản dữ liệu, bù cho điểm yếu chịu lỗi phần cứng của cấu hình hiện tại. Trên một máy, mục 3.4.4 cho thấy hệ thống bắt đầu không theo kịp chu kỳ 5 giây ở khoảng 20.000 giao dịch/giây, cao hơn giờ đông nhất của PaySim hơn một nghìn lần, nên giới hạn hiện tại nằm ở phần cứng thử nghiệm chứ không ở thiết kế.

## Tài liệu tham khảo (phần này)

[1] E. A. Lopez-Rojas, A. Elmir, and S. Axelsson, "PaySim: A financial mobile money simulator for fraud detection," in Proc. 28th European Modeling and Simulation Symposium (EMSS), 2016, pp. 249–255.

[2] N. Marz and J. Warren, *Big Data: Principles and Best Practices of Scalable Realtime Data Systems*. Manning Publications, 2015.

[3] J. Kreps, N. Narkhede, and J. Rao, "Kafka: a Distributed Messaging System for Log Processing," in Proc. NetDB Workshop, 2011, pp. 1–7.

[4] M. Armbrust et al., "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark," in Proc. ACM SIGMOD International Conference on Management of Data, 2018, pp. 601–613.

[5] Apache Software Foundation, "Apache Parquet Documentation." https://parquet.apache.org/docs/ (truy cập ngày 30/12/2026).

[6] P. Carbone, A. Katsifodimos, S. Ewen, V. Markl, S. Haridi, and K. Tzoumas, "Apache Flink: Stream and Batch Processing in a Single Engine," Bulletin of the IEEE Computer Society Technical Committee on Data Engineering, vol. 38, no. 4, pp. 28–38, 2015.
