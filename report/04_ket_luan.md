# KẾT LUẬN

## Kết quả đạt được

Đề tài đã xây dựng được hệ thống phát hiện gian lận giao dịch thanh toán di động gồm đầy đủ các khâu: producer phát lại giao dịch, Kafka tiếp nhận, Spark Structured Streaming tạo đặc trưng và chấm điểm, HDFS và Hive lưu kết quả, Streamlit hiển thị cảnh báo. Huấn luyện và suy luận dùng chung mô-đun đặc trưng và cùng một cách tính lỗi tái tạo của Autoencoder; luồng streaming chấm điểm và áp ngưỡng cảnh báo qua hàm score().

Về mô hình, mọi phương án học máy đều vượt xa luật `isFlaggedFraud`, vốn chỉ bắt được 8 trên 1.654 vụ trong tập kiểm tra. Random Forest, XGBoost và Hybrid cho chất lượng tương đương (PR-AUC 0,9972–0,9999). XGBoost dùng thêm lỗi tái tạo của Autoencoder không bỏ lọt vụ nào tại ngưỡng đã chọn và cảnh báo nhầm ít hơn XGBoost thuần, nhưng PR-AUC thấp hơn một chút; thực nghiệm vì vậy chưa chứng minh được phương án lai tốt hơn.

Về hệ thống, ở chu kỳ trigger 5 giây, độ trễ điển hình tới lúc ghi xong khoảng 5 giây và gần như không đổi khi tải tăng từ 100 lên 5.000 giao dịch/giây. Trên một máy, giới hạn của chu kỳ 5 giây nằm ở khoảng 20.000 giao dịch/giây. Qua 15 lần tắt cưỡng bức job, không có giao dịch nào bị mất; một micro-batch bị ghi trùng và loại được theo `tx_id`.

## Hạn chế

* Dữ liệu là mô phỏng, và các cột số dư mang dấu vết của nhãn nên kết quả mô hình cao hơn mức có thể đạt trong thực tế.

* Đặc trưng chỉ dựa trên một giao dịch, chưa dùng lịch sử hay mối liên hệ giữa các tài khoản.

* Toàn bộ hệ thống chạy trên một máy; Spark chạy ở chế độ local nên chưa đánh giá được khả năng mở rộng theo cụm.

* Ghi dữ liệu chỉ bảo đảm ít nhất một lần.

* Undersampling đã được cài đặt nhưng chưa được dùng khi huấn luyện và chưa được đánh giá bằng thực nghiệm.

* Dashboard chỉ phục vụ tốt một phiên xem, vì các phiên dùng chung một Kafka consumer.

## Hướng phát triển

* Đánh giá lại các mô hình khi loại bỏ bốn cột số dư và hai cột sai lệch, rồi bổ sung đặc trưng theo lịch sử tài khoản trong cửa sổ thời gian, dùng xử lý có trạng thái và watermark.

* Lặp lại thực nghiệm với nhiều hạt ngẫu nhiên và nhiều mốc chia để có khoảng tin cậy.

* Thử trên bộ dữ liệu khác như IEEE-CIS để kiểm tra khả năng khái quát.

* Chạy Spark ở chế độ cụm nhiều nút, khảo sát số partition; ghi mỗi micro-batch theo `batch_id` ở chế độ ghi đè để tránh trùng trong Parquet (cảnh báo gửi qua Kafka vẫn cần lọc theo `tx_id`).

* Giữ Autoencoder trong bộ nhớ giữa các micro-batch để giảm độ trễ.

* Theo dõi sự thay đổi phân bố dữ liệu và tự động huấn luyện lại.

# TÀI LIỆU THAM KHẢO

[1] GSMA, "Mobile Money accounted for $2 trillion in transactions in 2025, doubling since 2021 as active accounts continue to grow," 24/03/2026. https://www.gsma.com/newsroom/press-release/mobile-money-accounted-for-2-trillion-in-transactions-in-2025-doubling-since-2021-as-active-accounts-continue-to-grow/

[2] Báo Sài Gòn Giải Phóng, "Giá trị thanh toán không dùng tiền mặt năm 2025 tăng gấp 28 lần GDP" (dẫn số liệu Ngân hàng Nhà nước Việt Nam), 02/02/2026. https://www.sggp.org.vn/gia-tri-thanh-toan-khong-dung-tien-mat-nam-2025-tang-gap-28-lan-gdp-post836575.html

[3] Báo Sài Gòn Giải Phóng, "Năm 2025, thiệt hại do lừa đảo trực tuyến ở Việt Nam ước tính trên 6.000 tỷ đồng" (dẫn Hiệp hội An ninh mạng quốc gia và Bộ Công an), 07/01/2026. https://www.sggp.org.vn/nam-2025-thiet-hai-do-lua-dao-truc-tuyen-o-viet-nam-uoc-tinh-tren-6000-ty-dong-post832336.html

[4] E. A. Lopez-Rojas, A. Elmir, and S. Axelsson, "PaySim: A financial mobile money simulator for fraud detection," in Proc. 28th European Modeling and Simulation Symposium (EMSS), 2016, pp. 249–255.

[5] D. Laney, "3D Data Management: Controlling Data Volume, Velocity, and Variety," META Group, Application Delivery Strategies, File 949, 2001.

[6] A. Gandomi and M. Haider, "Beyond the hype: Big data concepts, methods, and analytics," International Journal of Information Management, vol. 35, no. 2, pp. 137–144, 2015.

[7] S. Ghemawat, H. Gobioff, and S.-T. Leung, "The Google File System," in Proc. 19th ACM Symposium on Operating Systems Principles (SOSP), 2003, pp. 29–43.

[8] J. Dean and S. Ghemawat, "MapReduce: Simplified Data Processing on Large Clusters," in Proc. 6th USENIX Symposium on Operating Systems Design and Implementation (OSDI), 2004, pp. 137–150.

[9] K. Shvachko, H. Kuang, S. Radia, and R. Chansler, "The Hadoop Distributed File System," in Proc. IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST), 2010, pp. 1–10.

[10] Apache Software Foundation, "HDFS Architecture," Apache Hadoop 3.3 Documentation. https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html (truy cập ngày 30/12/2026).

[11] A. Thusoo et al., "Hive: A Warehousing Solution over a Map-Reduce Framework," Proceedings of the VLDB Endowment, vol. 2, no. 2, pp. 1626–1629, 2009.

[12] Apache Software Foundation, "Apache Parquet Documentation." https://parquet.apache.org/docs/ (truy cập ngày 30/12/2026).

[13] M. Armbrust et al., "Spark SQL: Relational Data Processing in Spark," in Proc. ACM SIGMOD International Conference on Management of Data, 2015, pp. 1383–1394.

[14] J. Kreps, N. Narkhede, and J. Rao, "Kafka: a Distributed Messaging System for Log Processing," in Proc. NetDB Workshop, 2011, pp. 1–7.

[15] Apache Software Foundation, "Apache Kafka Documentation." https://kafka.apache.org/documentation/ (truy cập ngày 30/12/2026).

[16] M. Zaharia et al., "Apache Spark: A Unified Engine for Big Data Processing," Communications of the ACM, vol. 59, no. 11, pp. 56–65, 2016.

[17] M. Zaharia et al., "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing," in Proc. 9th USENIX Symposium on Networked Systems Design and Implementation (NSDI), 2012, pp. 15–28.

[18] M. Armbrust et al., "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark," in Proc. ACM SIGMOD International Conference on Management of Data, 2018, pp. 601–613.

[19] R. J. Bolton and D. J. Hand, "Statistical Fraud Detection: A Review," Statistical Science, vol. 17, no. 3, pp. 235–255, 2002.

[20] A. Abdallah, M. A. Maarof, and A. Zainal, "Fraud detection system: A survey," Journal of Network and Computer Applications, vol. 68, pp. 90–113, 2016.

[21] A. Dal Pozzolo, G. Boracchi, O. Caelen, C. Alippi, and G. Bontempi, "Credit Card Fraud Detection: A Realistic Modeling and a Novel Learning Strategy," IEEE Transactions on Neural Networks and Learning Systems, vol. 29, no. 8, pp. 3784–3797, 2018.

[22] L. Breiman, "Random Forests," Machine Learning, vol. 45, no. 1, pp. 5–32, 2001.

[23] J. H. Friedman, "Greedy function approximation: A gradient boosting machine," The Annals of Statistics, vol. 29, no. 5, pp. 1189–1232, 2001.

[24] T. Chen and C. Guestrin, "XGBoost: A Scalable Tree Boosting System," in Proc. 22nd ACM SIGKDD International Conference on Knowledge Discovery and Data Mining, 2016, pp. 785–794.

[25] V. Chandola, A. Banerjee, and V. Kumar, "Anomaly detection: A survey," ACM Computing Surveys, vol. 41, no. 3, pp. 1–58, 2009.

[26] F. T. Liu, K. M. Ting, and Z.-H. Zhou, "Isolation Forest," in Proc. 8th IEEE International Conference on Data Mining (ICDM), 2008, pp. 413–422.

[27] B. Schölkopf, J. C. Platt, J. Shawe-Taylor, A. J. Smola, and R. C. Williamson, "Estimating the Support of a High-Dimensional Distribution," Neural Computation, vol. 13, no. 7, pp. 1443–1471, 2001.

[28] G. E. Hinton and R. R. Salakhutdinov, "Reducing the Dimensionality of Data with Neural Networks," Science, vol. 313, no. 5786, pp. 504–507, 2006.

[29] M. Sakurada and T. Yairi, "Anomaly Detection Using Autoencoders with Nonlinear Dimensionality Reduction," in Proc. MLSDA 2014 2nd Workshop on Machine Learning for Sensory Data Analysis, 2014, pp. 4–11.

[30] F. Carcillo, Y.-A. Le Borgne, O. Caelen, Y. Kessaci, F. Oblé, and G. Bontempi, "Combining unsupervised and supervised learning in credit card fraud detection," Information Sciences, vol. 557, pp. 317–331, 2021.

[31] F. Carcillo, A. Dal Pozzolo, Y.-A. Le Borgne, O. Caelen, Y. Mazzer, and G. Bontempi, "SCARFF: A scalable framework for streaming credit card fraud detection with Spark," Information Fusion, vol. 41, pp. 182–194, 2018.

[32] N. Marz and J. Warren, Big Data: Principles and Best Practices of Scalable Realtime Data Systems. Manning Publications, 2015.

[33] P. Carbone, A. Katsifodimos, S. Ewen, V. Markl, S. Haridi, and K. Tzoumas, "Apache Flink: Stream and Batch Processing in a Single Engine," Bulletin of the IEEE Computer Society Technical Committee on Data Engineering, vol. 38, no. 4, pp. 28–38, 2015.

[34] A. Dal Pozzolo, O. Caelen, R. A. Johnson, and G. Bontempi, "Calibrating Probability with Undersampling for Unbalanced Classification," in Proc. IEEE Symposium Series on Computational Intelligence (SSCI), 2015, pp. 159–166.

[35] N. V. Chawla, K. W. Bowyer, L. O. Hall, and W. P. Kegelmeyer, "SMOTE: Synthetic Minority Over-sampling Technique," Journal of Artificial Intelligence Research, vol. 16, pp. 321–357, 2002.

[36] X. Meng et al., "MLlib: Machine Learning in Apache Spark," Journal of Machine Learning Research, vol. 17, no. 34, pp. 1–7, 2016.

[37] D. W. Hosmer, S. Lemeshow, and R. X. Sturdivant, Applied Logistic Regression, 3rd ed. Wiley, 2013.

[38] D. P. Kingma and J. Ba, "Adam: A Method for Stochastic Optimization," in Proc. 3rd International Conference on Learning Representations (ICLR), 2015.

[39] M. Abadi et al., "TensorFlow: A System for Large-Scale Machine Learning," in Proc. 12th USENIX Symposium on Operating Systems Design and Implementation (OSDI), 2016, pp. 265–283.

[40] J. Davis and M. Goadrich, "The Relationship Between Precision-Recall and ROC Curves," in Proc. 23rd International Conference on Machine Learning (ICML), 2006, pp. 233–240.

[41] T. Saito and M. Rehmsmeier, "The Precision-Recall Plot Is More Informative than the ROC Plot When Evaluating Binary Classifiers on Imbalanced Datasets," PLoS ONE, vol. 10, no. 3, e0118432, 2015.

[42] E. A. Lopez-Rojas, "Synthetic Financial Datasets For Fraud Detection," Kaggle. https://www.kaggle.com/datasets/ealaxi/paysim1 (truy cập ngày 30/12/2026).

# PHỤ LỤC

## Phụ lục A. Hướng dẫn chạy hệ thống

Yêu cầu: Docker Desktop (cấp ít nhất 8 GB RAM), Python 3.10–3.12, Java 11 và tài khoản Kaggle có API token; trên Windows chạy trong WSL2. Lệnh `make train` mặc định chạy Spark 2 nhân (`TRAIN_CORES=2`) để đủ bộ nhớ với 8 GB RAM, chi tiết xem `docs/setup.md`. Mã nguồn tại https://github.com/camtonguyen/bigdata-fraud-detection.

```bash
make setup                 # tạo .venv, cài thư viện
cp .env.example .env
make up && make topics     # khởi động hạ tầng, tạo topic
make data && make tables   # tải PaySim, đưa lên HDFS, tạo bảng Hive
make train                 # huấn luyện, ghi vào models/registry
make stream                # chạy job streaming (terminal riêng)
head -n 10001 data/raw/PS_*.csv > data/sample/paysim_sample.csv
make produce               # phát giao dịch
make tables                # chạy lại sau khi stream để Hive nhận partition mới
make dashboard             # http://localhost:8501
```

Giao diện web: HDFS NameNode tại cổng 9870, Spark Master tại cổng 8080, dashboard tại cổng 8501.

## Phụ lục B. Ví dụ thông điệp cảnh báo

```json
{"tx_id": "7b0f9f0e-5c1a-4d6e-9a53-1f2b6c1d0a11",
 "event_time": "2026-01-01T01:00:00Z", "step": 1,
 "type": "TRANSFER", "amount": 181.0,
 "nameOrig": "C1305486145", "oldbalanceOrg": 181.0, "newbalanceOrig": 0.0,
 "nameDest": "C553264065", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
 "isFraud": 1, "isFlaggedFraud": 0,
 "ae_score": 0.81, "hybrid_score": 0.92, "is_fraud_pred": 1,
 "reason": "high_hybrid_score", "processed_time": "2026-11-20T08:00:01Z"}
```

Đây là ví dụ định dạng trong hợp đồng dữ liệu, không phải bản ghi đo được.

## Phụ lục C. Kiểm thử

Mã nguồn có kiểm thử tự động cho mô-đun đặc trưng, chia dữ liệu, producer, phân tích thông điệp, phần ghi kết quả, các mô hình và dashboard. Kiểm thử end-to-end (`make e2e`) phát 2.000 giao dịch giả qua Kafka và kiểm tra: mọi giao dịch `TRANSFER`, `CASH_OUT` đều có trong `predictions`; thông điệp cảnh báo đúng trường và thứ tự theo hợp đồng; số cảnh báo khớp nhau giữa topic, bảng `fraud_alerts` và bảng `predictions`; độ trễ được ghi nhận.

## Phụ lục D. Phân công công việc

**Bảng PL.1. Phân công công việc theo thực tế thực hiện**

| MSSV | Họ và tên | Công việc thực hiện |
| ----- | :---- | :---- |
| 26410134 | Nguyễn Thị Cẩm Tố (nhóm trưởng) | Kiến trúc, hợp đồng dữ liệu, EDA, đặc trưng, XGBoost, Autoencoder, thực nghiệm; viết Chương 2 phần mô hình và Chương 3 phần thực nghiệm |
| 26410092 | Huỳnh Duy Phúc (nhóm phó) | Producer, mô hình cơ sở, dashboard, kiểm thử end-to-end, video, đóng gói; viết Chương 3 phần dữ liệu và xây dựng hệ thống |
| 26410042 | Nguyễn Quang Hoà | Docker, Hive, nạp dữ liệu, CI, Spark Streaming, model registry, đo hiệu năng; viết Mở đầu, Chương 1, Chương 2 phần hệ thống và Chương 3 phần hiệu năng |
| 26410158 | Nguyễn Thị Tường Vy | Sơ đồ, wireframe, trực quan hóa, giao diện, slide, dựng video, dàn trang; viết Kết luận, tài liệu tham khảo và phụ lục |

Ghi chú: theo kế hoạch ban đầu, Mở đầu, phần phương pháp của Chương 1 và Chương 2 phần hệ thống do Nguyễn Thị Tường Vy phụ trách; thực tế Nguyễn Quang Hoà phụ trách viết ba phần này, Vy hỗ trợ rà soát nội dung.