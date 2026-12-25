# CHƯƠNG 3. THỰC NGHIỆM (phần hiệu năng hệ thống – T36)

> Ghép sau phần so sánh mô hình (T35). Số liệu lấy từ các file trong `results/benchmark/`, hình vẽ bằng `scripts/plot_benchmark.py`. Số mục, số bảng và số hình là tạm, chờ dàn trang (T38).

## 3.4. Hiệu năng hệ thống

### 3.4.1. Câu hỏi và cách đo

Một mô hình chính xác chỉ có ích khi hệ thống đưa được kết quả ra kịp lúc và không bỏ sót giao dịch. Phần này trả lời bốn câu hỏi:

1. Ở tải thông thường, hệ thống xử lý được bao nhiêu giao dịch mỗi giây và một giao dịch phải chờ bao lâu?
2. Điều gì quyết định độ trễ, và có thể giảm độ trễ bằng cách nào?
3. Tới mức tải nào thì hệ thống không còn theo kịp?
4. Khi job xử lý bị tắt đột ngột, có giao dịch nào bị mất hoặc bị ghi trùng không?

Mọi phép đo chạy đúng luồng xử lý thật: producer phát lại PaySim vào Kafka, Spark Structured Streaming tạo đặc trưng, chấm điểm bằng Autoencoder và XGBoost, rồi ghi kết quả ra Parquet trên HDFS và gửi cảnh báo sang Kafka. Dữ liệu đo đi qua topic và thư mục riêng để không lẫn với bảng kết quả của hệ thống. Topic luôn có 3 partition. Trước mỗi lượt đo, hệ thống chạy nóng 30 giây để loại ảnh hưởng của lần nạp mô hình đầu tiên. Một lượt đo chỉ kết thúc khi Spark đã xử lý hết số giao dịch đã gửi. Bảng 3.10 nêu các đại lượng được đo.

**Bảng 3.10. Các đại lượng đo**

| Đại lượng | Cách tính |
|---|---|
| Thông lượng | Tổng số message Spark đọc từ Kafka chia cho thời gian từ message đầu tiên tới khi micro-batch cuối hoàn tất |
| Độ trễ tới lúc bắt đầu xử lý | `processed_time − kafka_ts` |
| Độ trễ tới lúc ghi xong | Thời điểm micro-batch hoàn tất trừ `kafka_ts` |
| Số giao dịch mất | Số giao dịch `TRANSFER`, `CASH_OUT` đã gửi trừ số `tx_id` khác nhau trong kết quả |
| Số giao dịch trùng | Số dòng kết quả trừ số `tx_id` khác nhau |

Độ trễ được tính theo hai mốc vì chúng trả lời hai câu hỏi khác nhau. `processed_time` là lúc Spark bắt đầu micro-batch chứa giao dịch; đây là giá trị lưu trong bảng `predictions` và hiển thị trên dashboard, cho biết giao dịch phải chờ bao lâu mới tới lượt. Mốc này chưa gồm thời gian chấm điểm và ghi dữ liệu. Độ trễ tới lúc ghi xong gồm cả hai phần, nên gần với thời gian người giám sát thực sự phải chờ hơn. Cả hai được báo cáo ở phân vị 50 (p50, mức điển hình) và 95 (p95, mức mà 95 % giao dịch không vượt quá).

Thí nghiệm chạy trên một máy Apple M2 (8 nhân, 16 GB RAM), trong đó Docker được cấp 8 nhân và 8 GB RAM. Spark chạy ở chế độ `local[*]`, tức toàn bộ xử lý nằm trong một container. Producer, Kafka, HDFS và Spark dùng chung tài nguyên của máy này.

### 3.4.2. Thông lượng và độ trễ ở tải thông thường

Producer phát ở ba mức 100, 1.000 và 5.000 giao dịch/giây, mỗi lượt 120 giây, chu kỳ trigger 5 giây. Mỗi mức được đo ba lần, xen kẽ nhau để biến động của máy theo thời gian không dồn vào một mức. Bảng 3.11 ghi giá trị trung bình, kèm khoảng nhỏ nhất – lớn nhất của ba lần đo cho thông lượng và độ trễ tới lúc ghi xong.

**Bảng 3.11. Hiệu năng ở ba mức tốc độ producer (trung bình 3 lần đo)**

| Chỉ số | 100 gd/giây | 1.000 gd/giây | 5.000 gd/giây |
|---|---|---|---|
| Tốc độ phát thực tế (gd/giây) | 100,1 | 1.000,9 | 5.004,5 |
| Thông lượng (gd/giây) | 96,2 (95,7–96,8) | 963,4 (943,7–976,1) | 4.770,3 (4.671,0–4.831,3) |
| Độ trễ tới lúc bắt đầu xử lý, p50 (giây) | 2,64 | 2,49 | 2,52 |
| Độ trễ tới lúc bắt đầu xử lý, p95 (giây) | 4,77 | 4,74 | 4,76 |
| Độ trễ tới lúc ghi xong, p50 (giây) | 5,19 (5,09–5,28) | 5,08 (5,05–5,13) | 5,54 (5,50–5,56) |
| Độ trễ tới lúc ghi xong, p95 (giây) | 7,35 (7,32–7,38) | 7,42 (7,40–7,44) | 7,85 (7,78–7,89) |
| Thời gian trung bình mỗi micro-batch (giây) | 2,59 | 2,61 | 3,02 |
| Giao dịch gửi / được chấm điểm mỗi lượt | 12.000 / 2.778 | 120.000 / 47.802 | 600.000 / 261.705 |
| Giao dịch mất / trùng (cả 3 lượt) | 0 / 0 | 0 / 0 | 0 / 0 |

![Hình 3.10. Độ trễ theo tốc độ producer](../results/benchmark/latency.png)

**Hình 3.10. Độ trễ p50 và p95 theo tốc độ producer (chu kỳ trigger 5 giây)**

Tốc độ phát thực tế của producer, bằng số message đã gửi chia cho khoảng thời gian giữa message đầu tiên và cuối cùng có trong kết quả (theo `kafka_ts`), lệch không quá 0,1 % so với tốc độ đặt, nên producer phát đủ tải ở cả ba mức. Số giao dịch được chấm điểm nhỏ hơn số đã gửi vì hệ thống chỉ chấm hai loại `TRANSFER` và `CASH_OUT`; các loại còn lại được đọc rồi loại ở bước tạo đặc trưng.

Thông lượng đạt khoảng 95–96 % tốc độ phát ở cả ba mức. Phần chênh lệch không phải do hệ thống tụt lại mà do cách tính: thời gian đo gồm cả vài giây xử lý các giao dịch cuối sau khi producer đã dừng. Ba lần đo cho kết quả gần nhau, độ trễ tới lúc ghi xong chênh nhau không quá 0,2 giây.

Kết quả đáng chú ý nhất là độ trễ gần như không phụ thuộc tải: khi tải tăng 50 lần, p50 tới lúc ghi xong chỉ thay đổi từ 5,19 lên 5,54 giây. Điều này được giải thích ở mục tiếp theo.

### 3.4.3. Điều gì quyết định độ trễ

Spark Structured Streaming không xử lý từng giao dịch một mà gom các giao dịch đến trong một chu kỳ thành micro-batch. Độ trễ của một giao dịch vì vậy gồm hai phần: thời gian chờ micro-batch bắt đầu và thời gian xử lý micro-batch.

**Thời gian chờ** do chu kỳ trigger quyết định. Nếu giao dịch đến đều đặn trong chu kỳ 5 giây, thời gian chờ phân bố đều từ 0 đến 5 giây, nên theo lý thuyết p50 bằng 2,5 giây và p95 bằng 4,75 giây. Giá trị đo được là 2,49–2,64 giây và 4,74–4,77 giây, khớp với lý thuyết.

**Thời gian xử lý** phần lớn là chi phí cố định. Số giao dịch trong mỗi micro-batch tăng từ khoảng 480 lên 24.000, gấp 50 lần, nhưng thời gian xử lý chỉ tăng từ 2,59 lên 3,02 giây. Log của một lần chạy riêng ở 200 giao dịch/giây cho thấy trong trung bình 2,66 giây của một micro-batch, khoảng 0,78 giây (29 %) dành cho việc ghi tiến độ vào checkpoint trên HDFS và 1,85 giây (69 %) cho chấm điểm cùng ghi kết quả. Nhóm chưa tách riêng thời gian của Autoencoder, XGBoost và ghi Parquet trong phần 69 % này.

Nếu phân tích trên đúng, rút ngắn chu kỳ trigger phải làm giảm độ trễ, nhưng chỉ tới khi chu kỳ ngắn bằng thời gian xử lý. Nhóm kiểm chứng bằng cách giữ tải 1.000 giao dịch/giây và đổi chu kỳ trigger (Bảng 3.12, Hình 3.11).

**Bảng 3.12. Ảnh hưởng của chu kỳ trigger ở 1.000 giao dịch/giây**

| Chu kỳ trigger | Độ trễ tới lúc ghi xong, p50 / p95 (giây) | Thời gian mỗi micro-batch (giây) | Số micro-batch trong một lượt |
|---|---|---|---|
| 1 giây | 3,46 / 5,01 | 2,33 | 53 |
| 2 giây | 3,68 / 5,11 | 2,46 | 50 |
| 5 giây | 5,08 / 7,42 | 2,61 | 24–25 |

![Hình 3.11. Độ trễ theo chu kỳ trigger](../results/benchmark/trigger.png)

**Hình 3.11. Độ trễ p50 và p95 theo chu kỳ trigger (1.000 giao dịch/giây)**

Kết quả đúng với dự đoán. Giảm chu kỳ từ 5 xuống 1 giây làm độ trễ giảm khoảng một phần ba. Tuy nhiên 1 giây và 2 giây cho kết quả gần như nhau, vì mỗi micro-batch vẫn cần khoảng 2,3–2,5 giây: khi chu kỳ ngắn hơn thời gian xử lý, Spark chạy các micro-batch nối tiếp nhau và chu kỳ đặt không còn tác dụng. Như vậy muốn giảm độ trễ xuống dưới khoảng 3 giây thì phải giảm chi phí cố định của micro-batch, không phải giảm chu kỳ.

Đổi lại, chu kỳ ngắn làm hệ thống xử lý liên tục không có thời gian nghỉ và tạo ra gấp đôi số tệp Parquet nhỏ trên HDFS, điều HDFS vốn không xử lý tốt (mục 1.2.2). Nhóm giữ chu kỳ 5 giây làm mặc định; chu kỳ 2 giây là lựa chọn hợp lý khi cần cảnh báo nhanh hơn.

### 3.4.4. Giới hạn tải

Để tìm mức tải mà hệ thống không còn theo kịp, nhóm tăng tốc độ phát lên 10.000–30.000 giao dịch/giây, mỗi lượt 60 giây, chu kỳ trigger 5 giây. Khi chạy một mình với `--rate 0`, một tiến trình producer phát được tối đa khoảng 15.000 giao dịch/giây (ba lần đo: 14.864–15.390). Để producer không trở thành điểm nghẽn, nhóm chạy song song 2 đến 6 tiến trình, mỗi tiến trình 5.000 giao dịch/giây. Mỗi mức được đo một lần.

**Bảng 3.13. Hiệu năng khi tăng tải**

| Tốc độ phát (gd/giây) | Thông lượng (gd/giây) | Độ trễ tới lúc ghi xong, p50 / p95 (giây) | Thời gian mỗi micro-batch, trung bình / lớn nhất (giây) | Mất / trùng |
|---|---|---|---|---|
| 10.000 | 9.138,5 | 5,87 / 8,36 | 3,25 / 4,59 | 0 / 0 |
| 15.000 | 13.351,1 | 6,82 / 9,31 | 4,32 / 5,29 | 0 / 0 |
| 20.000 | 17.613,1 | 7,70 / 10,51 | 4,95 / 6,02 | 0 / 0 |
| 30.000 | 24.652,1 | 14,40 / 20,96 | 8,72 / 11,62 | 0 / 0 |

![Hình 3.12. Thời gian mỗi micro-batch theo tải](../results/benchmark/batch_time.png)

**Hình 3.12. Thời gian trung bình mỗi micro-batch theo tốc độ producer, so với chu kỳ trigger**

Dấu hiệu quá tải là thời gian xử lý một micro-batch vượt chu kỳ trigger, vì khi đó giao dịch mới đến nhanh hơn tốc độ hệ thống dọn xong phần cũ. Hình 3.12 cho thấy ba vùng. Tới 10.000 giao dịch/giây, mọi micro-batch đều xong trong chu kỳ và độ trễ gần như ở mức tải thấp. Từ 15.000 đến 20.000, thời gian trung bình tiến sát 5 giây và một số micro-batch đã vượt chu kỳ. Ở 30.000, micro-batch mất trung bình 8,72 giây, độ trễ p50 tăng gần gấp ba so với tải thông thường.

Do đó, trên cấu hình thử nghiệm, hệ thống hoạt động thoải mái tới khoảng 10.000 giao dịch/giây. Khoảng 20.000 giao dịch/giây là mốc thời gian xử lý một micro-batch bắt đầu vượt chu kỳ 5 giây (trung bình 4,95 giây, lớn nhất 6,02 giây), tức hệ thống bắt đầu tụt lại so với nguồn phát; ở mốc này thông lượng đo được là 17.613 giao dịch/giây. Thông lượng lớn nhất đo được là khoảng 24.650 giao dịch/giây ở mức phát 30.000, nhưng khi đó độ trễ tới lúc ghi xong p50 đã tăng lên 14,4 giây, nên đây không phải mức nên vận hành lâu dài. Khi quá tải, hệ thống chậm đi chứ không mất dữ liệu: các giao dịch chưa kịp xử lý nằm chờ trong Kafka và vẫn được xử lý hết sau đó. Đây là lợi ích trực tiếp của việc đặt Kafka giữa nguồn phát và bộ xử lý.

Để dễ hình dung, bộ PaySim có 6,36 triệu giao dịch trong một tháng mô phỏng, trung bình khoảng 2,4 giao dịch/giây.

### 3.4.5. Khả năng phục hồi khi job bị tắt đột ngột

Nhóm mô phỏng sự cố bằng cách tắt cưỡng bức job streaming (`kill -9`) nhiều lần khi đang có tải 500 giao dịch/giây, rồi khởi động lại ngay. Tín hiệu này không cho job cơ hội dọn dẹp, giống trường hợp tiến trình bị hệ điều hành dừng vì hết bộ nhớ. Producer vẫn phát liên tục trong lúc job chết. Các lần tắt cách nhau khoảng 30 giây, không chọn trước thời điểm trong micro-batch.

**Bảng 3.14. Kết quả khi tắt đột ngột job streaming**

| Chỉ số | Lượt 1 | Lượt 2 |
|---|---|---|
| Số lần tắt | 5 | 10 |
| Số giao dịch đã gửi | 90.000 | 165.000 |
| Số giao dịch cần chấm điểm | 35.193 | 67.727 |
| Giao dịch mất | 0 | 0 |
| Dòng ghi trùng | 0 | 1.324 (2,0 %) |
| Thời gian chờ lâu nhất tới lúc bắt đầu xử lý (giây) | 20,6 | 21,5 |

Ở lượt 2, lần tắt cuối cùng rơi vào lúc mọi giao dịch đã được xử lý xong, nên số lần tắt thực sự ảnh hưởng tới dữ liệu là 9.

Không có giao dịch nào bị mất sau cả 15 lần tắt. Khi job chết, giao dịch mới vẫn nằm trong Kafka. Khi job khởi động lại, Spark đọc checkpoint trên HDFS để biết đã xử lý tới đâu và tiếp tục từ đó. Giao dịch phải chờ lâu nhất khoảng 21 giây, chủ yếu là thời gian job khởi động lại.

Tuy nhiên, lượt 2 có 1.324 dòng bị ghi trùng. Kiểm tra cho thấy tất cả đều thuộc cùng một micro-batch. Job bị tắt sau khi micro-batch này đã ghi xong kết quả ra Parquet nhưng trước khi checkpoint ghi nhận nó hoàn tất, nên khi khởi động lại, Spark xử lý lại đúng micro-batch đó. Đây là biểu hiện thực tế của bảo đảm "ít nhất một lần" (at-least-once) của `foreachBatch` đã nêu ở mục 1.5.2. Khoảng thời gian dễ xảy ra trùng rất ngắn, nên lượt 1 không gặp trường hợp này.

Hai bản ghi của cùng một giao dịch có điểm số và kết luận giống hệt nhau, nên việc trùng không làm sai quyết định cảnh báo. Khi lọc theo `tx_id`, số dòng còn lại đúng bằng 67.727. Trong bảng `fraud_alerts`, 4 cảnh báo cũng bị ghi lặp và xử lý được theo cách tương tự. Vì vậy các truy vấn thống kê trên hai bảng này cần đếm theo `tx_id` riêng biệt. Muốn loại trùng ngay khi ghi, có thể ghi mỗi micro-batch vào một thư mục theo mã `batch_id` ở chế độ ghi đè; nhóm chưa hiện thực cách này.

### 3.4.6. Đánh giá chung và hạn chế

Bốn câu hỏi đặt ra ở đầu mục được trả lời như sau. Hệ thống xử lý ổn định ở mọi mức tải thông thường đã thử, với độ trễ điển hình khoảng 5 giây tính tới lúc có kết quả. Độ trễ do chu kỳ trigger và chi phí cố định của micro-batch quyết định, không phải do khối lượng dữ liệu hay mô hình phải xử lý nhiều giao dịch. Trên một máy, hệ thống bắt đầu không theo kịp chu kỳ 5 giây ở khoảng 20.000 giao dịch/giây, và thông lượng lớn nhất đo được là khoảng 24.650 giao dịch/giây với độ trễ tăng gần gấp ba. Khi job bị tắt đột ngột, hệ thống không mất giao dịch nào, nhưng có thể ghi trùng một micro-batch và cần lọc theo `tx_id` khi truy vấn.

Độ trễ này phù hợp với việc cảnh báo sớm để nhân viên kiểm tra hoặc tạm khóa giao dịch tiếp theo, nhưng chưa đủ nhanh để chặn một giao dịch ngay lúc khách hàng đang thanh toán. Hướng cải thiện có cơ sở nhất từ số liệu là giảm chi phí cố định của micro-batch, chẳng hạn giữ mô hình Autoencoder trong bộ nhớ thay vì nạp lại ở mỗi micro-batch, hoặc đặt checkpoint trên hệ lưu trữ nhanh hơn. Hai cách này chưa được kiểm chứng bằng thực nghiệm.

Kết quả có bốn hạn chế. Thứ nhất, mọi thành phần chạy trên một máy, nên phép đo chưa phản ánh độ trễ mạng và khả năng mở rộng của một cụm nhiều nút; producer cũng tranh chấp CPU với Spark, nhất là ở các mức tải cao. Thứ hai, HDFS chạy qua lớp giả lập kiến trúc amd64 trên chip ARM nên thời gian ghi có thể chậm hơn máy chủ thật. Thứ ba, phép đo với chu kỳ 1 và 2 giây và phép đo giới hạn tải chỉ thực hiện một lần; lượt 30.000 giao dịch/giây kéo dài 60 giây, chưa đủ để kết luận độ trễ sẽ ổn định hay tiếp tục tăng nếu tải kéo dài. Thứ tư, mỗi lượt phát từ đầu tệp PaySim nên tỷ lệ giao dịch cần chấm điểm khác nhau, khoảng 23 % ở mức 100 và 40–44 % ở các mức còn lại.

### 3.4.7. Cách lặp lại thí nghiệm

Các phép đo có thể chạy lại bằng những lệnh sau, sau khi đã khởi động hạ tầng và có mô hình trong kho:

```bash
make benchmark ARGS="--rates 100 1000 5000 --duration 120 --repeat 3"
make benchmark ARGS="--rates 1000 --duration 120 --trigger '1 second' --name trigger_1s"
make benchmark ARGS="--rates 1000 --duration 120 --trigger '2 seconds' --name trigger_2s"
make benchmark ARGS="--rates 10000 15000 20000 30000 --duration 60 --name capacity"
KILLS=5 SECONDS_SENT=180 bash scripts/recovery_test.sh
KILLS=10 SECONDS_SENT=330 bash scripts/recovery_test.sh
.venv/bin/python scripts/plot_benchmark.py
```

Hai lệnh `recovery_test.sh` ghi kết quả ra `recovery_5_kills.json` và `recovery_10_kills.json`. Trên Windows, thay `.venv/bin/python` bằng `.venv/Scripts/python`, với script thì đặt biến `PY`, ví dụ `PY=.venv/Scripts/python KILLS=5 SECONDS_SENT=180 bash scripts/recovery_test.sh`.
