# CHƯƠNG 3. THỰC NGHIỆM (phần hiệu năng hệ thống – T36)

> Bản nháp phần hiệu năng hệ thống của Chương 3 (Hoà), ghép sau phần so sánh mô hình (T35). Số liệu lấy từ `results/benchmark/benchmark_detail.json`, hình vẽ bằng `scripts/plot_benchmark.py`. Số mục, số bảng và số hình là tạm, chờ dàn trang (T38).

## 3.4. Hiệu năng hệ thống

### 3.4.1. Mục tiêu và cách đo

Phần này trả lời ba câu hỏi: hệ thống xử lý được bao nhiêu giao dịch mỗi giây, một giao dịch mất bao lâu từ khi vào Kafka tới khi có kết quả, và có giao dịch nào bị mất hoặc bị ghi trùng hay không.

Phép đo chạy đúng luồng xử lý thật: producer phát lại PaySim vào Kafka, Spark Structured Streaming tạo đặc trưng, chấm điểm bằng Autoencoder và XGBoost, rồi ghi kết quả ra Parquet trên HDFS và gửi cảnh báo sang Kafka. Dữ liệu đo đi qua topic và thư mục riêng để không lẫn với bảng kết quả của hệ thống. Biến thay đổi duy nhất là tốc độ phát của producer, với ba mức 100, 1.000 và 5.000 giao dịch/giây; số partition của topic giữ cố định bằng 3 và chu kỳ kích hoạt micro-batch giữ ở 5 giây. Trước khi đo, hệ thống chạy nóng 30 giây để loại ảnh hưởng của lần nạp mô hình đầu tiên. Mỗi mức sau đó được phát trong 120 giây, và phép đo chỉ kết thúc khi Spark đã xử lý hết số giao dịch đã gửi.

Bảng 3.10 nêu các đại lượng được đo. Độ trễ được tính theo hai mốc. Mốc thứ nhất là `processed_time`, tức lúc Spark bắt đầu micro-batch chứa giao dịch; đây là giá trị lưu trong bảng `predictions` và hiển thị trên dashboard. Mốc này chưa gồm thời gian chấm điểm và ghi dữ liệu, nên nhóm đo thêm mốc thứ hai là lúc micro-batch hoàn tất. Mốc thứ hai sát hơn với thời gian mà người dùng thực sự phải chờ.

**Bảng 3.10. Các đại lượng đo**

| Đại lượng | Cách tính |
|---|---|
| Thông lượng | Tổng số message Spark đọc từ Kafka chia cho thời gian từ message đầu tiên tới khi micro-batch cuối hoàn tất |
| Độ trễ tới lúc bắt đầu xử lý | `processed_time − kafka_ts` |
| Độ trễ tới lúc ghi xong | Thời điểm micro-batch hoàn tất trừ `kafka_ts` |
| Số giao dịch mất | Số giao dịch `TRANSFER`, `CASH_OUT` đã gửi trừ số `tx_id` khác nhau trong kết quả |
| Số giao dịch trùng | Số dòng kết quả trừ số `tx_id` khác nhau |

Thí nghiệm chạy trên một máy Apple M2 (8 nhân, 16 GB RAM), trong đó Docker được cấp 8 nhân và 8 GB RAM. Job Spark chạy ở chế độ `local[*]`, tức toàn bộ xử lý nằm trong một tiến trình trên container `spark-master`. Producer, Kafka, HDFS và Spark dùng chung tài nguyên của máy này. Phép đo có thể lặp lại bằng lệnh `make benchmark ARGS="--rates 100 1000 5000 --duration 120"`.

### 3.4.2. Kết quả

**Bảng 3.11. Hiệu năng ở ba mức tốc độ producer**

| Chỉ số | 100 gd/giây | 1.000 gd/giây | 5.000 gd/giây |
|---|---|---|---|
| Số giao dịch đã gửi | 12.000 | 120.000 | 600.000 |
| Thông lượng (giao dịch/giây) | 96,8 | 972,1 | 4.669,3 |
| Độ trễ tới lúc bắt đầu xử lý, p50 / p95 (giây) | 2,55 / 4,75 | 2,52 / 4,75 | 2,52 / 4,77 |
| Độ trễ tới lúc ghi xong, p50 / p95 (giây) | 5,22 / 7,36 | 5,23 / 7,55 | 5,50 / 7,79 |
| Thời gian mỗi micro-batch, trung bình / lớn nhất (giây) | 2,67 / 3,84 | 2,73 / 3,51 | 3,03 / 4,15 |
| Số giao dịch được chấm điểm | 2.778 | 47.802 | 261.705 |
| Số giao dịch mất / trùng | 0 / 0 | 0 / 0 | 0 / 0 |

Số giao dịch được chấm điểm nhỏ hơn số đã gửi vì hệ thống chỉ chấm hai loại `TRANSFER` và `CASH_OUT`; các loại còn lại được đọc rồi loại ở bước tạo đặc trưng.

![Hình 3.10. Độ trễ p50 và p95 theo tốc độ producer](../results/benchmark/latency.png)

**Hình 3.10. Độ trễ p50 và p95 theo tốc độ producer**

![Hình 3.11. Thời gian xử lý trung bình mỗi micro-batch](../results/benchmark/batch_time.png)

**Hình 3.11. Thời gian xử lý trung bình mỗi micro-batch so với chu kỳ trigger**

### 3.4.3. Nhận xét

**Thông lượng bám sát tốc độ phát.** Thông lượng đạt khoảng 97 % tốc độ phát ở hai mức đầu và 93 % ở mức 5.000. Phần chênh lệch xuất hiện vì thời gian đo gồm cả vài giây xử lý các giao dịch cuối sau khi producer đã dừng, không phải vì hệ thống bị tụt lại. Micro-batch lâu nhất là 4,15 giây, vẫn ngắn hơn chu kỳ 5 giây, nên dữ liệu không bị dồn ứ. Do chưa gặp mức tải làm hệ thống quá tải, kết quả này cho thấy hệ thống chạy ổn định ở 5.000 giao dịch/giây chứ chưa xác định được mức tối đa.

**Độ trễ gần như không phụ thuộc tải.** Khi tải tăng 50 lần, độ trễ p50 tới lúc ghi xong chỉ tăng từ 5,22 lên 5,50 giây. Nguyên nhân là cách xử lý theo micro-batch. Giao dịch đến đều đặn trong một chu kỳ 5 giây phải chờ trung bình nửa chu kỳ, nên về lý thuyết thời gian chờ có p50 bằng 2,5 giây và p95 bằng 4,75 giây. Kết quả đo (2,52–2,55 giây và 4,75–4,77 giây) gần trùng với các giá trị này.

**Điểm nghẽn của độ trễ là chu kỳ trigger và chi phí cố định của mỗi micro-batch, không phải khối lượng dữ liệu.** Số giao dịch trong mỗi micro-batch tăng từ khoảng 480 lên 24.000, nhưng thời gian xử lý chỉ tăng từ 2,67 lên 3,03 giây. Như vậy phần lớn thời gian của một micro-batch là chi phí phải trả dù có ít hay nhiều dữ liệu. Log của một lần chạy riêng ở 200 giao dịch/giây cho thấy trong trung bình 2,66 giây mỗi micro-batch, khoảng 0,78 giây (29 %) dành cho việc ghi tiến độ vào checkpoint trên HDFS, và 1,85 giây (69 %) cho chấm điểm cùng ghi kết quả. Nhóm chưa tách riêng thời gian của Autoencoder, XGBoost và ghi Parquet trong phần 69 % này.

**Không mất và không trùng giao dịch.** Cả ba mức đều có đủ kết quả cho mọi giao dịch cần chấm điểm. Kết luận này áp dụng cho điều kiện chạy bình thường. Nhóm chưa đo trường hợp job bị dừng đột ngột; khi đó cơ chế `foreachBatch` chỉ bảo đảm xử lý ít nhất một lần, nên có thể xuất hiện dòng trùng.

### 3.4.4. Hạn chế và hướng cải thiện

Độ trễ khoảng 5–8 giây phù hợp với việc cảnh báo sớm để nhân viên kiểm tra hoặc tạm khóa giao dịch tiếp theo, nhưng chưa đủ nhanh để chặn một giao dịch ngay lúc khách hàng đang thanh toán. Có hai hướng giảm độ trễ. Hướng thứ nhất là rút ngắn chu kỳ trigger; tuy nhiên mỗi micro-batch mất khoảng 3 giây, nên chu kỳ ngắn hơn mức này sẽ không đem lại lợi ích nếu chưa giảm chi phí cố định. Hướng thứ hai là giảm chính chi phí đó, ví dụ giữ mô hình Autoencoder trong bộ nhớ thay vì nạp lại ở mỗi micro-batch, hoặc đặt checkpoint trên hệ lưu trữ nhanh hơn. Các hướng này chưa được kiểm chứng bằng thực nghiệm.

Kết quả cũng cần được hiểu trong phạm vi của thí nghiệm. Mọi thành phần chạy trên một máy nên phép đo chưa phản ánh độ trễ mạng và khả năng mở rộng của một cụm nhiều nút. HDFS chạy qua lớp giả lập kiến trúc amd64 trên chip ARM, nên thời gian ghi có thể chậm hơn so với máy chủ thật. Mỗi mức chỉ được đo một lần trong 120 giây. Ngoài ra, mỗi mức phát từ đầu tệp PaySim nên tỷ lệ giao dịch cần chấm điểm khác nhau: khoảng 23 % ở mức 100 và 40–44 % ở hai mức còn lại.
