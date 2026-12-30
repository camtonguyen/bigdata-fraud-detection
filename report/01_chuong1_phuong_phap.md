# CHƯƠNG 1. TỔNG QUAN (phần các phương pháp phát hiện gian lận – T31)

> Ghép sau phần công nghệ (T30) trong cùng chương. Số mục theo `final.docx`; số trong ngoặc vuông là tài liệu tham khảo ở cuối file, khi dàn trang (T38) đánh lại số theo danh mục chung.

## 1.7. Các phương pháp phát hiện gian lận

### 1.7.1. Đặc điểm của bài toán

Phát hiện gian lận thường được xem là bài toán gán cho mỗi giao dịch một điểm nghi ngờ, rồi ưu tiên kiểm tra các giao dịch có điểm cao [1]. So với một bài toán phân loại thông thường, bài toán này có ba khó khăn riêng được nhiều nghiên cứu nhắc tới [1], [2], [3].

Khó khăn đầu tiên là mất cân bằng lớp. Số giao dịch gian lận nhỏ hơn số giao dịch bình thường hàng trăm lần, nên mô hình dễ học cách bỏ qua lớp hiếm mà vẫn đạt độ chính xác tổng thể rất cao. Khó khăn thứ hai là hành vi thay đổi theo thời gian: khách hàng thay đổi thói quen, còn kẻ gian thay đổi thủ đoạn khi cách cũ bị chặn. Khó khăn thứ ba là nhãn đến muộn: trong thực tế, một giao dịch chỉ được xác nhận là gian lận sau khi có người kiểm tra hoặc khách hàng khiếu nại, nên mô hình luôn học từ dữ liệu cũ hơn hiện tại [3].

Các phương pháp phát hiện gian lận có thể chia thành bốn nhóm: dựa trên luật, học có giám sát, học không giám sát và kết hợp.

### 1.7.2. Phương pháp dựa trên luật

Hệ thống dựa trên luật dùng các điều kiện do chuyên gia đặt ra, chẳng hạn gắn cờ giao dịch vượt một số tiền nhất định. Ưu điểm là dễ hiểu, dễ giải thích với khách hàng và cơ quan quản lý, và không cần dữ liệu có nhãn. Nhược điểm là mỗi luật chỉ bắt được đúng trường hợp đã được nghĩ tới. Kẻ gian có thể né luật bằng cách chia nhỏ số tiền, còn việc thêm luật liên tục làm hệ thống ngày càng khó bảo trì.

Bộ dữ liệu PaySim có sẵn một luật như vậy, lưu ở cột `isFlaggedFraud`. Luật này chỉ gắn cờ 16 giao dịch trong toàn bộ dữ liệu. Cả 16 đều đúng là gian lận, nhưng tổng số vụ gian lận là 8.213, tức luật bỏ lọt hơn 99,8 %. Đề tài dùng luật này làm mốc so sánh.

### 1.7.3. Học có giám sát

Các phương pháp học có giám sát học từ những giao dịch đã biết là gian lận hay bình thường, rồi dự đoán cho giao dịch mới.

**Logistic Regression** tính xác suất gian lận từ tổ hợp tuyến tính của các đặc trưng. Mô hình huấn luyện nhanh, trọng số dễ diễn giải, nhưng không tự biểu diễn được quan hệ phi tuyến hoặc tương tác giữa các đặc trưng.

**Random Forest** huấn luyện nhiều cây quyết định trên các mẫu dữ liệu và tập đặc trưng ngẫu nhiên, rồi lấy kết quả tổng hợp [4]. Phương pháp này học được quan hệ phi tuyến, ít bị quá khớp hơn một cây đơn lẻ và ít phải tinh chỉnh.

**Gradient boosting** cũng dùng nhiều cây, nhưng xây tuần tự: mỗi cây mới tập trung sửa phần sai của các cây trước [5]. XGBoost là một hiện thực được dùng rộng rãi của ý tưởng này, bổ sung thành phần điều chuẩn để hạn chế quá khớp, tự xử lý giá trị thiếu và tính toán song song [6]. XGBoost cho phép tăng trọng số của lớp hiếm khi huấn luyện, phù hợp với dữ liệu mất cân bằng.

**Mạng nơ-ron sâu** có thể học biểu diễn phức tạp, kể cả chuỗi giao dịch theo thời gian của một khách hàng. Đổi lại, chúng cần nhiều dữ liệu và tài nguyên hơn, khó giải thích hơn. Với dữ liệu dạng bảng có ít cột như PaySim, lợi ích so với các mô hình dựa trên cây không rõ ràng.

Điểm yếu chung của học có giám sát là phụ thuộc vào nhãn: mô hình nhận ra tốt các dạng gian lận đã có trong dữ liệu huấn luyện, nhưng có thể bỏ qua một thủ đoạn chưa từng xuất hiện.

### 1.7.4. Học không giám sát và phát hiện bất thường

Nhóm này không dùng nhãn gian lận mà tìm những giao dịch khác biệt so với phần đông [7]. Giả định nền tảng là gian lận thì hiếm và khác với hành vi bình thường.

**Isolation Forest** chia dữ liệu bằng các phép cắt ngẫu nhiên; điểm bất thường nằm tách biệt nên bị cô lập sau ít lần cắt hơn [8]. **One-class SVM** tìm một đường biên bao quanh vùng dữ liệu bình thường và xem các điểm nằm ngoài là bất thường [9]; phương pháp này tốn nhiều chi phí tính toán khi số mẫu lớn.

**Autoencoder** là mạng nơ-ron gồm phần mã hóa nén đầu vào thành một biểu diễn ngắn và phần giải mã khôi phục lại đầu vào từ biểu diễn đó [10]. Khi chỉ được huấn luyện trên giao dịch bình thường, mạng học cách tái tạo tốt các mẫu bình thường; gặp giao dịch lạ, mạng tái tạo kém hơn và lỗi tái tạo tăng lên. Lỗi này được dùng làm điểm bất thường [11]. Autoencoder học được quan hệ phi tuyến giữa các đặc trưng, huấn luyện được theo từng lô nhỏ trên dữ liệu lớn và tính điểm nhanh cho giao dịch mới.

Ưu điểm của nhóm không giám sát là có khả năng phát hiện dạng gian lận mới. Nhược điểm là "bất thường" không đồng nghĩa với "gian lận": một khách hàng chuyển số tiền lớn để mua nhà là bất thường nhưng hợp pháp, nên dùng riêng các phương pháp này dễ sinh nhiều cảnh báo sai.

### 1.7.5. Phương pháp kết hợp

Hai nhóm trên bổ sung cho nhau. Có hai cách kết hợp phổ biến. Cách thứ nhất huấn luyện hai mô hình độc lập rồi trộn hai điểm số bằng trọng số chọn trước; cách này đơn giản nhưng trọng số khó chọn và giống nhau cho mọi giao dịch. Cách thứ hai đưa điểm bất thường của mô hình không giám sát vào làm đặc trưng bổ sung cho mô hình có giám sát, để mô hình tự học khi nào nên tin vào tín hiệu đó. Carcillo và cộng sự đã nghiên cứu hướng thứ hai cho gian lận thẻ tín dụng [12].

Đề tài đi theo cách thứ hai: lỗi tái tạo của Autoencoder trở thành đặc trưng thứ mười của XGBoost. Để kiểm tra đặc trưng này có thực sự giúp ích trên PaySim hay không, Chương 3 so sánh mô hình kết hợp với XGBoost không có đặc trưng đó.

### 1.7.6. Phát hiện gian lận trên nền tảng dữ liệu lớn

Phần lớn nghiên cứu đánh giá mô hình trên tệp dữ liệu tĩnh. Khi đưa vào vận hành, hệ thống còn phải tiếp nhận giao dịch liên tục và trả kết quả nhanh. SCARFF là một ví dụ tiêu biểu: hệ thống này ghép Kafka, Spark và Cassandra để phát hiện gian lận thẻ tín dụng theo luồng [13]. Đề tài có cùng hướng tiếp cận nhưng khác ở ba điểm: áp dụng cho giao dịch tiền di động, lưu trữ trên HDFS và Hive theo nội dung môn học, và dùng mô hình XGBoost kết hợp Autoencoder. Bảng 1.2 so sánh các nhóm phương pháp.

## 1.8. So sánh và lý do lựa chọn

**Bảng 1.2. So sánh các nhóm phương pháp**

| Nhóm | Cần nhãn | Phát hiện dạng gian lận mới | Khả năng giải thích | Hạn chế chính |
|---|---|---|---|---|
| Dựa trên luật | Không | Không | Cao | Bỏ lọt nhiều, dễ bị né |
| Học có giám sát | Có | Hạn chế | Trung bình đến cao | Phụ thuộc chất lượng và độ mới của nhãn |
| Học không giám sát | Không | Có | Thấp đến trung bình | Nhiều cảnh báo sai |
| Kết hợp | Có | Có, ở mức độ nhất định | Trung bình | Phức tạp hơn khi huấn luyện và vận hành |

Từ so sánh trên, nhóm chọn các mô hình theo vai trò:

- **Logistic Regression và Random Forest** làm mô hình cơ sở, một tuyến tính và một phi tuyến. Cả hai có sẵn trong Spark MLlib nên huấn luyện trực tiếp trên dữ liệu phân tán.
- **XGBoost** làm mô hình chính, vì phù hợp với dữ liệu dạng bảng, hỗ trợ trọng số cho lớp hiếm và có thư viện tích hợp với Spark cho cả huấn luyện lẫn chấm điểm.
- **Autoencoder** làm nguồn tín hiệu bất thường, vì học được từ lượng lớn giao dịch bình thường mà không cần nhãn gian lận, và chấm điểm đủ nhanh để dùng trong luồng. Isolation Forest và One-class SVM không được chọn vì Spark MLlib không có sẵn hai thuật toán này, trong khi One-class SVM còn khó mở rộng tới hàng triệu mẫu.
- **XGBoost dùng thêm lỗi tái tạo của Autoencoder** là mô hình đề xuất.

Cách lựa chọn này cho phép trả lời lần lượt ba câu hỏi ở Chương 3: học máy có tốt hơn luật cũ không, mô hình phi tuyến có tốt hơn mô hình tuyến tính không, và tín hiệu từ Autoencoder có cải thiện được XGBoost không.

## Tài liệu tham khảo (phần phương pháp)

[1] R. J. Bolton and D. J. Hand, "Statistical Fraud Detection: A Review," Statistical Science, vol. 17, no. 3, pp. 235–255, 2002.

[2] A. Abdallah, M. A. Maarof, and A. Zainal, "Fraud detection system: A survey," Journal of Network and Computer Applications, vol. 68, pp. 90–113, 2016.

[3] A. Dal Pozzolo, G. Boracchi, O. Caelen, C. Alippi, and G. Bontempi, "Credit Card Fraud Detection: A Realistic Modeling and a Novel Learning Strategy," IEEE Transactions on Neural Networks and Learning Systems, vol. 29, no. 8, pp. 3784–3797, 2018.

[4] L. Breiman, "Random Forests," Machine Learning, vol. 45, no. 1, pp. 5–32, 2001.

[5] J. H. Friedman, "Greedy function approximation: A gradient boosting machine," The Annals of Statistics, vol. 29, no. 5, pp. 1189–1232, 2001.

[6] T. Chen and C. Guestrin, "XGBoost: A Scalable Tree Boosting System," in Proc. 22nd ACM SIGKDD International Conference on Knowledge Discovery and Data Mining, 2016, pp. 785–794.

[7] V. Chandola, A. Banerjee, and V. Kumar, "Anomaly detection: A survey," ACM Computing Surveys, vol. 41, no. 3, pp. 1–58, 2009.

[8] F. T. Liu, K. M. Ting, and Z.-H. Zhou, "Isolation Forest," in Proc. 8th IEEE International Conference on Data Mining (ICDM), 2008, pp. 413–422.

[9] B. Schölkopf, J. C. Platt, J. Shawe-Taylor, A. J. Smola, and R. C. Williamson, "Estimating the Support of a High-Dimensional Distribution," Neural Computation, vol. 13, no. 7, pp. 1443–1471, 2001.

[10] G. E. Hinton and R. R. Salakhutdinov, "Reducing the Dimensionality of Data with Neural Networks," Science, vol. 313, no. 5786, pp. 504–507, 2006.

[11] M. Sakurada and T. Yairi, "Anomaly Detection Using Autoencoders with Nonlinear Dimensionality Reduction," in Proc. MLSDA 2014 2nd Workshop on Machine Learning for Sensory Data Analysis, 2014, pp. 4–11.

[12] F. Carcillo, Y.-A. Le Borgne, O. Caelen, Y. Kessaci, F. Oblé, and G. Bontempi, "Combining unsupervised and supervised learning in credit card fraud detection," Information Sciences, vol. 557, pp. 317–331, 2021.

[13] F. Carcillo, A. Dal Pozzolo, Y.-A. Le Borgne, O. Caelen, Y. Mazzer, and G. Bontempi, "SCARFF: A scalable framework for streaming credit card fraud detection with Spark," Information Fusion, vol. 41, pp. 182–194, 2018.
