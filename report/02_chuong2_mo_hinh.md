# CHƯƠNG 2. PHÂN TÍCH VÀ THIẾT KẾ (phần mô hình – T33)

> Bản nháp phần mô hình của Chương 2 (Tố). Phần phân tích hệ thống và công nghệ (T32) do Vy viết, sẽ ghép vào cùng chương. Viết dạng đoạn văn; số trong ngoặc vuông là tài liệu tham khảo ở cuối file, khi dàn trang (T38) đánh lại số theo danh mục chung. Chương này chỉ mô tả phương pháp; số liệu thực nghiệm nằm ở Chương 3 (T35).

## 2.6. Tiền xử lý và xây dựng đặc trưng

### 2.6.1. Dữ liệu đầu vào

Bộ dữ liệu PaySim gồm 6.362.620 giao dịch với 11 cột, mô phỏng một tháng (743 bước, mỗi bước một giờ) hoạt động của dịch vụ tiền di động [1]. Mỗi giao dịch có loại (`type`), số tiền (`amount`), số dư trước và sau của tài khoản gửi và tài khoản nhận, nhãn gian lận `isFraud` và cờ `isFlaggedFraud` do luật cũ của hệ thống gắn. Chỉ 8.213 giao dịch (≈ 0,13 %) là gian lận, tức cứ khoảng 774 giao dịch bình thường mới có một giao dịch gian lận. Khi khám phá dữ liệu (notebook `01_eda.ipynb`) nhóm thấy gian lận chỉ xuất hiện ở hai loại `TRANSFER` và `CASH_OUT`, phù hợp với mô tả của PaySim: kẻ gian chuyển tiền sang một tài khoản trung gian rồi rút ra.

### 2.6.2. Lọc loại giao dịch và các đặc trưng theo từng giao dịch

Vì ba loại giao dịch còn lại không có vụ gian lận nào, bước tiền xử lý chỉ giữ `TRANSFER` và `CASH_OUT`. Việc này loại khoảng 56 % số dòng và đưa tỷ lệ gian lận của dữ liệu còn lại từ 0,13 % lên khoảng 0,30 %, tức giảm nhẹ mức mất cân bằng mà không bỏ sót vụ gian lận nào. Hệ thống cũng chỉ chấm điểm hai loại này khi chạy luồng.

Chín đặc trưng đầu vào của mô hình gồm năm cột số có sẵn (`amount` và bốn cột số dư) cùng bốn đặc trưng suy ra:

- `errorBalanceOrig = newbalanceOrig + amount − oldbalanceOrg` và `errorBalanceDest = oldbalanceDest + amount − newbalanceDest`. Nếu số dư được ghi đầy đủ thì tiền rời tài khoản gửi và đến tài khoản nhận, nên hai đại lượng này xấp xỉ bằng 0. Trong PaySim thì ngược với trực giác: giao dịch gian lận thường rút sạch số dư nên `errorBalanceOrig ≈ 0` ở hầu hết vụ, còn khoảng 47 % giao dịch bình thường có số dư trước và sau đều bằng 0 dù `amount` lớn hơn 0, nên sai lệch của chúng lớn. Vì vậy hai đặc trưng này không phải ngưỡng "lệch khỏi 0 là bất thường" mà là tín hiệu để mô hình tự học cách phân biệt, cùng với các cột số dư thô.
- `is_transfer`: bằng 1 nếu loại giao dịch là `TRANSFER`, bằng 0 nếu là `CASH_OUT`.
- `hour_of_day = step mod 24`: giờ trong ngày. Phân tích dữ liệu cho thấy số vụ gian lận mỗi giờ gần như đều nhau trong khi số giao dịch hợp lệ thấp vào ban đêm, nên tỷ lệ gian lận cao nhất ở các giờ vắng giao dịch.

Tất cả đặc trưng chỉ tính từ chính giao dịch đang xét, không dùng lịch sử của tài khoản hay cửa sổ thời gian. Lựa chọn này giúp một giao dịch được chấm điểm độc lập ngay khi đến, không cần giữ trạng thái giữa các giao dịch trong Spark Structured Streaming. Các cột định danh `nameOrig`, `nameDest` không được dùng làm đặc trưng, vì mã tài khoản là chuỗi định danh, không mang ý nghĩa số học và không khái quát được sang tài khoản mới xuất hiện khi chạy thật. Cột `isFraud` chỉ là nhãn, và `isFlaggedFraud` chỉ dùng làm đường cơ sở để so sánh, không đưa vào đầu vào của mô hình nào.

Toàn bộ logic trên nằm trong một mô-đun duy nhất (`src/features/build_features.py`), được gọi chung bởi bước huấn luyện offline và bởi luồng streaming. Nhờ vậy đặc trưng khi huấn luyện và khi chấm điểm luôn cùng một định nghĩa, tránh sai lệch giữa hai môi trường.

### 2.6.3. Xử lý giá trị thiếu và thang đo

Phân tích dữ liệu không ghi nhận ô thiếu nào trong PaySim, và đoạn dữ liệu huấn luyện Autoencoder cũng không có dòng null. Nếu có, XGBoost nhận chúng như giá trị thiếu (NaN) và tự học hướng rẽ mặc định cho nhánh cây [2], còn Autoencoder không chấp nhận NaN nên bước huấn luyện loại các dòng này và ghi lại số dòng bị loại.

`amount` và các cột số dư lệch phải rất mạnh (từ 0 đến hàng chục triệu), và hai cột sai lệch số dư có thể âm. Với các mô hình dựa trên khoảng cách hoặc độ lớn tham số, đầu vào được chuẩn hóa theo trung bình và độ lệch chuẩn tính trên tập huấn luyện của chính mô hình đó. Riêng Autoencoder, bảy cột tiền (`amount`, bốn cột số dư và hai cột sai lệch) được biến đổi bằng hàm log có dấu, sign(x)·log(1 + |x|), trước khi chuẩn hóa; hàm này nén đuôi dài và vẫn giữ được dấu của sai lệch. Các mô hình cây (Random Forest, XGBoost) chỉ phụ thuộc thứ tự giá trị của từng đặc trưng nên không cần biến đổi này.

## 2.7. Chia dữ liệu và xử lý mất cân bằng

### 2.7.1. Chia dữ liệu theo thời gian

Dữ liệu được chia theo `step`, không xáo trộn ngẫu nhiên. Giao dịch về sau không được xuất hiện trong tập dùng để học khi đánh giá trên giao dịch phía trước, nếu không mô hình sẽ vô tình "nhìn thấy tương lai" và kết quả đánh giá bị lạc quan. Cách chia cũng mô phỏng đúng cách hệ thống được dùng thật: học từ quá khứ, chấm điểm giao dịch mới.

Phương án chia gồm bốn phần liên tiếp theo `step`. Tập kiểm tra (test) là 20 % số step cuối. Phần train là 80 % số step đầu, được chia tiếp làm đôi: nửa đầu dùng để huấn luyện Autoencoder, nửa sau dùng để huấn luyện XGBoost. Trong nửa sau, 20 % số step cuối làm tập kiểm định (validation), 80 % số step còn lại để XGBoost học. Việc chia đôi phần train có chủ đích: lỗi tái tạo của Autoencoder mà XGBoost thấy khi huấn luyện phải là lỗi trên dữ liệu mà Autoencoder chưa từng học, giống điều xảy ra trên tập kiểm tra và khi chạy thật. Nếu XGBoost học trên chính dữ liệu đã dùng để huấn luyện Autoencoder, lỗi tái tạo trên đó nhỏ hơn thực tế và XGBoost sẽ đánh giá sai mức hữu ích của đặc trưng này. Tập kiểm định chỉ dùng để dừng sớm, chọn siêu tham số và chọn ngưỡng; tập kiểm tra chỉ dùng để báo cáo. Ranh giới được tính theo số step chứ không theo số dòng. Với dữ liệu của đề tài (sau khi lọc `TRANSFER` và `CASH_OUT`), đoạn Autoencoder là các step ≤ 297, đoạn XGBoost học là step 298–534, đoạn kiểm định là step 535–594 và tập kiểm tra là các step sau 594.

Số giao dịch mỗi ngày giảm mạnh ở nhiều ngày về sau trong khi số vụ gian lận gần như không đổi (khoảng 265 vụ mỗi ngày), nên tỷ lệ gian lận của từng phần phụ thuộc vào chỗ cắt và không đồng đều giữa train và test. Đây là một đặc điểm của dữ liệu mô phỏng nên PR-AUC trên tập kiểm tra phải được so với tỷ lệ gian lận của chính tập đó, không phải 0,13 % của toàn bộ dữ liệu (mục 3.1.4).

### 2.7.2. Class weight

Với phân bố lệch như trên, một mô hình luôn dự đoán "bình thường" đạt độ chính xác (accuracy) khoảng 99,87 % nhưng không phát hiện được vụ gian lận nào, nên accuracy không dùng được để đánh giá. Cách xử lý thứ nhất là gán trọng số theo lớp để sai sót trên lớp hiếm bị phạt nặng hơn. Gọi p là tỷ lệ gian lận trong tập huấn luyện thì mỗi giao dịch gian lận có trọng số 1 − p và mỗi giao dịch bình thường có trọng số p, nên tổng trọng số của hai lớp bằng nhau. Với Logistic Regression và Random Forest (Spark MLlib), trọng số này được truyền qua tham số `weightCol`. Với XGBoost, tham số `scale_pos_weight` bằng số giao dịch bình thường chia cho số giao dịch gian lận của tập `xgb_fit` đóng vai trò tương tự [2]. Trọng số chỉ tính từ tập huấn luyện, không tính từ tập kiểm định hay kiểm tra để không dùng tỷ lệ của dữ liệu tương lai.

### 2.7.3. Undersampling và lý do không dùng SMOTE

Cách thứ hai là undersampling: giữ nguyên toàn bộ giao dịch gian lận của tập huấn luyện và chỉ lấy ngẫu nhiên một phần giao dịch bình thường theo tỷ lệ cho trước (mặc định 10 giao dịch bình thường cho mỗi giao dịch gian lận). Cách này thu nhỏ tập huấn luyện nên huấn luyện nhanh hơn, nhưng loại bỏ thông tin của phần lớn giao dịch bình thường và làm xác suất mô hình dự đoán lệch lên so với tỷ lệ thật [7]. Vì thế undersampling chỉ áp dụng cho tập huấn luyện, không bao giờ áp dụng cho tập kiểm định hay kiểm tra: các tập này phải giữ phân bố thật để độ đo phản ánh đúng điều hệ thống sẽ gặp.

Nhóm không dùng SMOTE (Synthetic Minority Over-sampling Technique) [6], tức sinh mẫu gian lận tổng hợp bằng cách nội suy giữa các mẫu gian lận lân cận. Các đặc trưng ở đây ràng buộc chặt với nhau (số dư trước, số dư sau và số tiền phải khớp qua hai đại lượng sai lệch), nên điểm nội suy có thể không tương ứng với một giao dịch có thể xảy ra; ngoài ra việc sinh mẫu trên khối dữ liệu hàng triệu dòng làm tăng chi phí xử lý phân tán. Đề tài vì vậy giới hạn ở class weight và undersampling, đúng phạm vi đã đăng ký. Trong đó, các mô hình có giám sát ở Chương 3 chỉ dùng class weight; undersampling đã được cài đặt nhưng chưa dùng khi huấn luyện.

## 2.8. Các mô hình

### 2.8.1. Logistic Regression và Random Forest (mô hình cơ sở)

Hai mô hình học máy có giám sát đơn giản làm đường cơ sở được cài đặt bằng Spark MLlib [8], mỗi mô hình là một Pipeline gồm gom đặc trưng thành vector, chuẩn hóa và bộ phân lớp, có class weight.

Logistic Regression ước lượng xác suất gian lận bằng hàm sigmoid áp lên tổ hợp tuyến tính của đặc trưng [9]. Mô hình đơn giản, dễ diễn giải hệ số, nhưng chỉ tạo được biên quyết định tuyến tính trong không gian đặc trưng nên khó nắm bắt quan hệ phi tuyến giữa số tiền, số dư và giờ.

Random Forest là tập hợp nhiều cây quyết định, mỗi cây học trên một mẫu bootstrap của dữ liệu và chỉ xét một tập con ngẫu nhiên đặc trưng ở mỗi lần tách; kết quả là trung bình dự đoán của các cây [3]. Mô hình bắt được quan hệ phi tuyến và tương tác giữa các đặc trưng, ít nhạy với thang đo, nhưng mỗi cây độc lập nên không sửa lỗi của cây trước như phương pháp tăng cường độ dốc.

### 2.8.2. XGBoost

XGBoost là bản cài đặt hiệu quả của phương pháp tăng cường độ dốc (gradient boosting) trên cây quyết định [2]. Các cây được thêm lần lượt, mỗi cây mới học để sửa phần sai số còn lại của tổ hợp cây trước, có hạng điều chuẩn trên độ phức tạp của cây để hạn chế quá khớp, và có cơ chế xử lý giá trị thiếu sẵn. Mô hình được huấn luyện phân tán bằng `SparkXGBClassifier`, chạy cùng cụm Spark với phần còn lại của hệ thống.

Mô hình dùng `scale_pos_weight` như trên và mục tiêu nhị phân; thước đo trong quá trình học là diện tích dưới đường Precision–Recall (`aucpr`). Số cây tối đa đặt lớn (300) và đi kèm dừng sớm: nếu `aucpr` trên tập kiểm định không cải thiện sau 20 cây liên tiếp thì dừng thêm cây, nên không cần dò số cây. Hai siêu tham số còn lại được dò trên lưới nhỏ gồm sáu tổ hợp: độ sâu tối đa của cây (4, 6, 8) và tốc độ học (0,05; 0,1). Tổ hợp có PR-AUC cao nhất trên tập kiểm định được chọn. Vì tập kiểm định vừa dùng để dừng sớm vừa để chọn tham số nên PR-AUC trên đó hơi lạc quan; con số đưa vào báo cáo là PR-AUC trên tập kiểm tra.

### 2.8.3. Autoencoder sâu

Autoencoder là mạng nơ-ron học nén đầu vào về một biểu diễn ngắn rồi dựng lại đầu vào từ biểu diễn đó [4]. Khi chỉ huấn luyện trên giao dịch bình thường, mạng học cách tái tạo tốt các mẫu có cấu trúc giống giao dịch bình thường, còn giao dịch khác thường được tái tạo kém hơn. Sai số tái tạo vì vậy dùng được như điểm bất thường [5]. Cách này không cần nhãn gian lận khi huấn luyện, phù hợp với bối cảnh có rất ít mẫu gian lận và kiểu gian lận có thể thay đổi.

Mạng dùng trong đề tài có cấu trúc đối xứng 9 → 32 → 16 → 8 → 16 → 32 → 9: phần mã hóa nén chín đặc trưng xuống lớp thắt cổ chai 8 chiều, phần giải mã dựng lại chín đặc trưng. Các lớp ẩn dùng hàm kích hoạt ReLU, lớp ra tuyến tính; hàm mất mát là sai số bình phương trung bình (MSE) và bộ tối ưu là Adam [10], cài đặt bằng Keras trên TensorFlow [11]. Huấn luyện tối đa 20 epoch, kích thước lô 1.024, 10 % dữ liệu để kiểm định và dừng sớm sau 3 epoch không cải thiện (khôi phục trọng số tốt nhất). Mạng chỉ học trên giao dịch bình thường của nửa đầu phần train. Đầu vào đi qua hàm log có dấu và chuẩn hóa như mục 2.6.3, với trung bình và độ lệch chuẩn chỉ tính trên đoạn huấn luyện này.

Với mỗi giao dịch, lỗi tái tạo `ae_error` là MSE giữa đầu vào đã biến đổi và đầu ra của mạng. Gọi `ae_p99` là phân vị 99 của `ae_error` trên giao dịch bình thường của đoạn huấn luyện Autoencoder; điểm bất thường chuẩn hóa để hiển thị là `ae_score = min(ae_error / ae_p99, 1)`, nằm trong [0, 1]. Điểm này chỉ dùng cho dashboard, còn mô hình kết hợp dùng giá trị lỗi gốc như mô tả dưới đây.

### 2.8.4. XGBoost dùng lỗi tái tạo của Autoencoder làm đặc trưng

Hai hướng tiếp cận bổ sung cho nhau: XGBoost học từ nhãn nên giỏi với dạng gian lận đã thấy, còn Autoencoder không cần nhãn và có thể phát hiện giao dịch lệch khỏi mẫu bình thường kể cả khi dạng đó ít xuất hiện. Đề tài kết hợp chúng bằng cách đưa lỗi tái tạo vào làm đặc trưng thứ mười của XGBoost, thay vì trộn hai điểm số bằng một công thức đặt tay. Mô hình kết hợp học trọng số của tín hiệu này từ dữ liệu có nhãn và không cần hệ số trộn nào.

Đặc trưng thêm vào là `ae_log_error = log1p(ae_error)`, tức log(1 + `ae_error`) trên lỗi gốc, không cắt theo `ae_p99`. Lỗi tái tạo có phân bố đuôi rất dài (giao dịch bất thường có thể lớn hơn bình thường nhiều bậc), phép log nén thang đo mà vẫn giữ nguyên thứ hạng và độ lớn tương đối, còn việc cắt ở `ae_p99` sẽ làm mất thông tin phân biệt giữa các giao dịch đều vượt ngưỡng đó. Với riêng XGBoost, hàm log là đơn điệu nên không làm đổi thứ tự giá trị mà cây dùng để chia nhánh; ưu điểm của dạng này là giá trị có thang đo gọn, dễ so sánh và dễ trình bày.

Quy trình huấn luyện gồm các bước theo thứ tự:

1. Huấn luyện Autoencoder trên giao dịch bình thường của nửa đầu phần train (mục 2.8.3).
2. Tính `ae_log_error` cho các đoạn `xgb_fit`, kiểm định và kiểm tra bằng Autoencoder đó. Với đoạn `xgb_fit` và kiểm định, Autoencoder chưa từng học dữ liệu này nên lỗi tái tạo là lỗi ngoài mẫu, giống điều sẽ xảy ra khi chạy thật.
3. Huấn luyện lại XGBoost một lần trên chín đặc trưng cũ cộng `ae_log_error`, với cùng cơ chế dừng sớm và dò lưới theo PR-AUC như mục 2.8.2.
4. Chọn ngưỡng cảnh báo trên tập kiểm định: ngưỡng là điểm trên đường Precision–Recall có F1 cao nhất, rồi lưu cùng `ae_p99` vào `threshold.json`.

Điểm số cuối cùng của mô hình (`hybrid_score`) là xác suất gian lận do XGBoost trả về; giao dịch bị cảnh báo khi `hybrid_score` không nhỏ hơn ngưỡng. Theo hợp đồng dữ liệu, ngưỡng chỉ được áp dụng ở một nơi là hàm `score()` dùng khi chấm điểm trong luồng streaming. Để kiểm tra riêng đóng góp của Autoencoder, thực nghiệm ở Chương 3 so sánh mô hình này với XGBoost không có đặc trưng `ae_log_error` huấn luyện trên cùng đoạn dữ liệu.

## 2.9. Độ đo đánh giá

Với bài toán nhị phân có lớp dương (gian lận) rất hiếm, mỗi dự đoán rơi vào một trong bốn ô của ma trận nhầm lẫn: dương thật (TP), dương giả (FP), âm thật (TN) và âm giả (FN). Từ đó:

- Precision = TP / (TP + FP): trong số giao dịch bị cảnh báo, bao nhiêu phần là gian lận thật. Precision thấp nghĩa là nhiều cảnh báo sai, làm quá tải người kiểm tra.
- Recall = TP / (TP + FN): trong số giao dịch gian lận thật, bao nhiêu phần bị phát hiện. Recall thấp nghĩa là bỏ lọt gian lận.
- F1 = 2 · Precision · Recall / (Precision + Recall): trung bình điều hòa của hai đại lượng trên, chỉ cao khi cả hai cùng cao.

Ba đại lượng này phụ thuộc vào ngưỡng. Để so sánh các mô hình mà không phụ thuộc vào một ngưỡng cụ thể, đề tài dùng hai diện tích dưới đường cong. ROC-AUC là diện tích dưới đường cong tỷ lệ dương thật theo tỷ lệ dương giả khi ngưỡng thay đổi. PR-AUC là diện tích dưới đường cong Precision theo Recall. Khi lớp dương rất hiếm, một lượng nhỏ dương giả so với số lượng khổng lồ giao dịch bình thường làm tỷ lệ dương giả vẫn nhỏ, nên ROC-AUC có thể cao dù Precision thực tế rất thấp; PR-AUC không chứa TN nên không bị hiệu ứng này che khuất và phản ánh tốt hơn chất lượng phát hiện trên dữ liệu mất cân bằng [12], [13]. Vì vậy PR-AUC là độ đo chính để so sánh mô hình và chọn siêu tham số; ngưỡng cảnh báo được chọn riêng, là điểm có F1 cao nhất trên đường Precision–Recall của tập kiểm định (mục 2.8.4); ROC-AUC được báo cáo để đối chiếu; Precision, Recall và F1 được báo cáo tại ngưỡng đã chọn trên tập kiểm định.

Tất cả mô hình, kể cả luật cũ `isFlaggedFraud` của hệ thống, được đánh giá trên cùng một tập kiểm tra để so sánh công bằng. Luật cũ chỉ gắn cờ 16 giao dịch trong toàn bộ dữ liệu, tất cả đều đúng, tức Precision cao nhưng Recall gần 0 (bắt được khoảng 0,19 % số vụ gian lận); đây là đường cơ sở mà các mô hình học máy cần vượt qua.

## Tài liệu tham khảo (phần mô hình)

[1] E. A. Lopez-Rojas, A. Elmir, and S. Axelsson, "PaySim: A financial mobile money simulator for fraud detection," in Proc. 28th European Modeling and Simulation Symposium (EMSS), 2016, pp. 249–255.

[2] T. Chen and C. Guestrin, "XGBoost: A Scalable Tree Boosting System," in Proc. 22nd ACM SIGKDD International Conference on Knowledge Discovery and Data Mining, 2016, pp. 785–794.

[3] L. Breiman, "Random Forests," Machine Learning, vol. 45, no. 1, pp. 5–32, 2001.

[4] G. E. Hinton and R. R. Salakhutdinov, "Reducing the Dimensionality of Data with Neural Networks," Science, vol. 313, no. 5786, pp. 504–507, 2006.

[5] M. Sakurada and T. Yairi, "Anomaly Detection Using Autoencoders with Nonlinear Dimensionality Reduction," in Proc. MLSDA 2014 2nd Workshop on Machine Learning for Sensory Data Analysis, 2014, pp. 4–11.

[6] N. V. Chawla, K. W. Bowyer, L. O. Hall, and W. P. Kegelmeyer, "SMOTE: Synthetic Minority Over-sampling Technique," Journal of Artificial Intelligence Research, vol. 16, pp. 321–357, 2002.

[7] A. Dal Pozzolo, O. Caelen, R. A. Johnson, and G. Bontempi, "Calibrating Probability with Undersampling for Unbalanced Classification," in Proc. IEEE Symposium Series on Computational Intelligence (SSCI), 2015, pp. 159–166.

[8] X. Meng et al., "MLlib: Machine Learning in Apache Spark," Journal of Machine Learning Research, vol. 17, no. 34, pp. 1–7, 2016.

[9] D. W. Hosmer, S. Lemeshow, and R. X. Sturdivant, Applied Logistic Regression, 3rd ed. Wiley, 2013.

[10] D. P. Kingma and J. Ba, "Adam: A Method for Stochastic Optimization," in Proc. 3rd International Conference on Learning Representations (ICLR), 2015.

[11] M. Abadi et al., "TensorFlow: A System for Large-Scale Machine Learning," in Proc. 12th USENIX Symposium on Operating Systems Design and Implementation (OSDI), 2016, pp. 265–283.

[12] J. Davis and M. Goadrich, "The Relationship Between Precision-Recall and ROC Curves," in Proc. 23rd International Conference on Machine Learning (ICML), 2006, pp. 233–240.

[13] T. Saito and M. Rehmsmeier, "The Precision-Recall Plot Is More Informative than the ROC Plot When Evaluating Binary Classifiers on Imbalanced Datasets," PLoS ONE, vol. 10, no. 3, e0118432, 2015.
