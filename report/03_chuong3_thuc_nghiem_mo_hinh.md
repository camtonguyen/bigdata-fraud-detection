# CHƯƠNG 3. THỰC NGHIỆM (phần so sánh mô hình – T35)

> Bản nháp phần thực nghiệm so sánh mô hình của Chương 3 (Tố), ghép sau phần mô tả dữ liệu và xây dựng hệ thống (T34) và trước phần hiệu năng hệ thống (T36). Số liệu lấy từ `results/experiments/metrics.json` và `metrics.md` (T25, `python -m src.models.experiments`); hình vẽ bằng `python -m src.analysis.exp_figures --positives 1654`. Số mục theo `final.docx`.

## 3.3. So sánh các mô hình

### 3.3.1. Thiết lập thực nghiệm

Năm mô hình được so sánh cùng với luật cũ `isFlaggedFraud`: Logistic Regression (LR), Random Forest (RF), XGBoost, Autoencoder và XGBoost dùng lỗi tái tạo của Autoencoder làm đặc trưng (gọi tắt là Hybrid). Cả sáu cùng được đánh giá trên một tập kiểm tra duy nhất, gồm 51.286 giao dịch `TRANSFER` và `CASH_OUT` từ step 595 trở đi, trong đó có 1.654 vụ gian lận (tỷ lệ 3,23 %). Cách chia dữ liệu theo `step` và vai trò của từng phần đã nêu ở mục 2.7.1: LR, RF và XGBoost học trên đoạn step 298–534, Autoencoder học trên giao dịch bình thường của đoạn step ≤ 297, ngưỡng cảnh báo của mọi mô hình được chọn trên tập kiểm định (step 535–594) và tập kiểm tra chỉ dùng để báo cáo. Hybrid không được huấn luyện lại cho thực nghiệm mà nạp đúng phiên bản `v001` trong kho mô hình, tức là Hybrid là mô hình cùng cấu hình với luồng streaming (mỗi lần huấn luyện lại cho ra một bản `v001` hơi khác, xem mục 3.3.4). Các mô hình dùng hạt ngẫu nhiên 42.

Độ đo gồm PR-AUC, ROC-AUC, Precision, Recall và F1 như định nghĩa ở mục 2.9. Precision, Recall và F1 tính tại ngưỡng đã chọn trên tập kiểm định; PR-AUC và ROC-AUC không phụ thuộc ngưỡng. Với tập kiểm tra có 3,23 % gian lận, một bộ phân loại đoán ngẫu nhiên có PR-AUC khoảng 0,0323, đây là mốc thấp nhất để đối chiếu.

### 3.3.2. Kết quả

**Bảng 3.5. Kết quả trên tập kiểm tra (51.286 giao dịch, 1.654 vụ gian lận)**

| Mô hình | PR-AUC | ROC-AUC | Precision | Recall | F1 |
|---|---|---|---|---|---|
| Luật `isFlaggedFraud` | 0,0369 (*) | 0,5024 | 1,0000 | 0,0048 | 0,0096 |
| LR | 0,9950 | 0,9974 | 0,9969 | 0,9867 | 0,9918 |
| RF | 0,9999 | 1,0000 | 0,9982 | 1,0000 | 0,9991 |
| XGBoost | 0,9993 | 1,0000 | 0,9838 | 0,9933 | 0,9886 |
| Autoencoder | 0,9975 | 0,9999 | 0,9901 | 0,9704 | 0,9802 |
| XGBoost + `ae_log_error` (Hybrid) | 0,9972 | 0,9999 | 0,9946 | 1,0000 | 0,9973 |

(*) Luật chỉ cho điểm 0 hoặc 1 nên PR-AUC của luật được tính theo Average Precision; PR-AUC của các mô hình còn lại là `areaUnderPR` của Spark (nội suy tuyến tính). Hai cách tính này không so trực tiếp được với nhau, nên dòng luật chỉ dùng để thấy mức chênh rất lớn so với các mô hình học máy, không dùng để xếp hạng chi tiết.

Để thấy sự khác nhau ở mức từng giao dịch, Bảng 3.6 quy đổi Recall và Precision thành số vụ bỏ sót và số cảnh báo nhầm trên tập kiểm tra (Hình 3.10).

**Bảng 3.6. Số vụ bỏ sót và báo nhầm trên tập kiểm tra**

| Mô hình | Bắt đúng | Bỏ sót | Báo nhầm |
|---|---|---|---|
| Luật `isFlaggedFraud` | 8 | 1.646 | 0 |
| LR | 1.632 | 22 | 5 |
| RF | 1.654 | 0 | 3 |
| XGBoost | 1.643 | 11 | 27 |
| Autoencoder | 1.605 | 49 | 16 |
| Hybrid | 1.654 | 0 | 9 |

![Hình 3.10. Số vụ bỏ sót và báo nhầm](../results/figures/exp_bo-sot-bao-nham.png)

**Hình 3.10. Số vụ bỏ sót và báo nhầm của từng mô hình học máy**

### 3.3.3. Bình luận

**Luật cũ gần như không có tác dụng.** Luật `isFlaggedFraud` có Precision bằng 1 nhưng chỉ bắt 8 trong 1.654 vụ (Recall 0,48 %), ROC-AUC 0,5024 gần như đoán ngẫu nhiên. Luật chỉ gắn cờ chuyển khoản trên 200.000 trong một giao dịch, trong khi gian lận trong dữ liệu có nhiều dạng khác. Mọi mô hình học máy đều vượt luật rất xa, đây là kết quả rõ nhất của thực nghiệm và là lý do chính để dùng học máy.

**Năm mô hình học máy đều cho kết quả rất cao và gần nhau.** Mọi mô hình có ROC-AUC từ 0,997 trở lên và PR-AUC từ 0,995 trở lên. Nguyên nhân chính nằm ở đặc trưng: `errorBalanceOrig` (sai lệch số dư tài khoản gửi) gần như tách hết hai lớp, vì `errorBalanceOrig` bằng 0 ở 99,5 % vụ gian lận nhưng chỉ ở 9,2 % giao dịch bình thường (mục 3.1.3), nên cả mô hình tuyến tính đơn giản như LR cũng đạt F1 0,99. Điều này đồng thời nhắc rằng PaySim là dữ liệu mô phỏng, kết quả gần tuyệt đối không nên hiểu là hệ thống sẽ đạt mức đó trên dữ liệu thật.

**Không nên xếp hạng chi tiết giữa RF, XGBoost và Hybrid.** RF có PR-AUC cao nhất (0,9999), tiếp theo là XGBoost (0,9993) và Hybrid (0,9972), nhưng chênh lệch chỉ khoảng 0,003, tương ứng vài giao dịch trên 1.654 vụ gian lận, và thực nghiệm chỉ chạy một lần với một cách chia dữ liệu và một hạt ngẫu nhiên. Với cỡ mẫu và độ lặp lại này, kết luận hợp lý là ba mô hình tương đương về chất lượng phân loại, không phải RF tốt hơn Hybrid.

**Đặc trưng từ Autoencoder không làm tăng chất lượng trên dữ liệu này.** Hybrid không vượt XGBoost thuần về PR-AUC (0,9972 so với 0,9993). Về số vụ, Hybrid không bỏ sót vụ nào (XGBoost bỏ sót 11) và có ít cảnh báo nhầm hơn (9 so với 27), nhưng sự khác biệt này đến từ ngưỡng chọn trên tập kiểm định nhiều hơn là từ khả năng xếp hạng của mô hình, vì PR-AUC không phụ thuộc ngưỡng lại thấp hơn một chút. Lý do khả dĩ là đặc trưng số dư đã tách lớp gần hết nên phần thông tin thêm của lỗi tái tạo là rất ít. Giá trị của Autoencoder được kỳ vọng rõ hơn khi gian lận không để lại dấu vết số dư rõ như vậy; điều này chưa được kiểm chứng trong đề tài.

**Autoencoder đứng riêng vẫn dùng được nhưng yếu hơn mô hình có giám sát tại ngưỡng đã chọn.** Autoencoder chỉ học từ giao dịch bình thường, không dùng nhãn, mà vẫn đạt PR-AUC 0,9975 và ROC-AUC 0,9999. Đổi lại, tại ngưỡng đã chọn mô hình bỏ sót 49 vụ (Recall 0,9704), nhiều nhất trong các mô hình học máy. Kết quả này cho thấy phát hiện bất thường là hướng khả thi khi thiếu nhãn, còn khi đã có nhãn thì mô hình có giám sát bắt được nhiều vụ hơn.

**Lựa chọn cho hệ thống.** Luồng streaming dùng Hybrid vì đề tài đăng ký kết hợp XGBoost với Autoencoder, không phải vì Hybrid tốt hơn. Theo Bảng 3.6, RF không kém Hybrid ở số vụ bỏ sót (cùng 0) và còn ít cảnh báo nhầm hơn (3 so với 9). Trang so sánh trên dashboard chọn mô hình tốt nhất theo PR-AUC nên hiển thị RF, điều này nhất quán với bảng kết quả. Chênh lệch giữa RF và Hybrid nhỏ, nằm trong mức nhiễu nói trên, nên việc giữ Hybrid không làm giảm đáng kể chất lượng cảnh báo.

### 3.3.4. Hạn chế của thực nghiệm

- Chỉ có một lần chạy, một hạt ngẫu nhiên và một cách chia theo `step`, nên chưa có khoảng tin cậy cho các chênh lệch nhỏ giữa các mô hình.
- Kết quả phụ thuộc vào lần huấn luyện: khi một thành viên khác huấn luyện lại bằng cùng mã nguồn và cùng cách chia, Hybrid có ngưỡng 0,1775 (so với 0,8267) và PR-AUC trên tập kiểm tra 0,9996 (so với 0,9972). Chênh lệch khoảng 0,0024 chỉ do huấn luyện lại một lần, cùng cỡ với khoảng cách giữa RF, XGBoost và Hybrid ở Bảng 3.5, nên kết luận ba mô hình tương đương là có cơ sở. Cũng vì vậy cần chốt một bộ `models/registry/v001` dùng chung khi chạy streaming, benchmark và quay demo.
- Chỉ đánh giá trên các giao dịch `TRANSFER` và `CASH_OUT`, là hai loại duy nhất có gian lận; các loại còn lại được bỏ qua trước khi vào mô hình.
- PaySim là dữ liệu mô phỏng với dấu hiệu gian lận rất rõ ở số dư, nên kết quả gần tuyệt đối khó mở rộng sang dữ liệu thật.
- Tỷ lệ gian lận của tập kiểm tra (3,23 %) cao hơn nhiều so với toàn bộ dữ liệu (khoảng 0,13 %) do chỉ giữ hai loại giao dịch có gian lận và do các step cuối có ít giao dịch hơn (mục 2.7.1); Precision trên dữ liệu thật với tỷ lệ gian lận thấp hơn sẽ thấp hơn.
