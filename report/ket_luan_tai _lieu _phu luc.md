# **KẾT LUẬN**

## **Kết quả đạt được**

Đề tài đã xây dựng được hệ thống phát hiện gian lận giao dịch thanh toán di động gồm đầy đủ các khâu: producer phát lại giao dịch, Kafka tiếp nhận, Spark Structured Streaming tạo đặc trưng và chấm điểm, HDFS và Hive lưu kết quả, Streamlit hiển thị cảnh báo. Một mô-đun đặc trưng và một hàm chấm điểm được dùng chung giữa huấn luyện và suy luận.

Về mô hình, mọi phương án học máy đều vượt xa luật isFlaggedFraud, vốn chỉ bắt được 8 trên 1.654 vụ trong tập kiểm tra. Random Forest đạt kết quả cao nhất (PR-AUC 0,9999). XGBoost dùng thêm lỗi tái tạo của Autoencoder không bỏ lọt vụ nào tại ngưỡng đã chọn và cảnh báo nhầm ít hơn XGBoost thường, nhưng PR-AUC thấp hơn một chút; thực nghiệm vì vậy chưa chứng minh được phương án lai tốt hơn.

Về hệ thống, ở chu kỳ trigger 5 giây, độ trễ điển hình tới lúc ghi xong khoảng 5 giây và gần như không đổi khi tải tăng từ 100 lên 5.000 giao dịch/giây. Trên một máy, giới hạn của chu kỳ 5 giây nằm ở khoảng 20.000 giao dịch/giây. Qua 15 lần tắt cưỡng bức job không có giao dịch nào bị mất; một micro-batch bị ghi trùng và loại được theo tx\_id.

## **Hạn chế**

* Dữ liệu là mô phỏng, và các cột số dư mang dấu vết của nhãn nên kết quả mô hình cao hơn mức có thể đạt trong thực tế.

* Đặc trưng chỉ dựa trên một giao dịch, chưa dùng lịch sử hay mối liên hệ giữa các tài khoản.

* Toàn bộ hệ thống chạy trên một máy; Spark chạy ở chế độ local\[\*\] nên chưa đánh giá được khả năng mở rộng theo cụm.

* Ghi dữ liệu chỉ bảo đảm ít nhất một lần.

* Undersampling đã được cài đặt nhưng chưa được đánh giá bằng thực nghiệm.

* Dashboard chỉ phục vụ tốt một phiên xem, vì các phiên dùng chung một Kafka consumer.

## **Hướng phát triển**

* Đánh giá lại các mô hình khi loại bỏ bốn cột số dư và hai cột sai lệch, rồi bổ sung đặc trưng theo lịch sử tài khoản trong cửa sổ thời gian, dùng xử lý có trạng thái và watermark.

* Lặp lại thực nghiệm với nhiều hạt giống và nhiều mốc chia để có khoảng tin cậy.

* Thử trên bộ dữ liệu khác như IEEE-CIS để kiểm tra khả năng khái quát.

* Chạy Spark ở chế độ cụm nhiều nút, khảo sát số partition; ghi mỗi micro-batch theo batch\_id để tránh trùng.

* Giữ mô hình trong bộ nhớ giữa các micro-batch để giảm độ trễ.

* Theo dõi sự thay đổi phân bố dữ liệu và tự động huấn luyện lại.

# **TÀI LIỆU THAM KHẢO**

\[1\] D. Laney, "3D Data Management: Controlling Data Volume, Velocity, and Variety," META Group, Application Delivery Strategies, File 949, 2001\.

\[2\] A. Gandomi and M. Haider, "Beyond the hype: Big data concepts, methods, and analytics," International Journal of Information Management, vol. 35, no. 2, pp. 137–144, 2015\.

\[3\] E. A. Lopez-Rojas, A. Elmir, and S. Axelsson, "PaySim: A financial mobile money simulator for fraud detection," in Proc. 28th European Modeling and Simulation Symposium (EMSS), 2016\.

\[4\] S. Ghemawat, H. Gobioff, and S.-T. Leung, "The Google File System," in Proc. 19th ACM Symposium on Operating Systems Principles (SOSP), 2003, pp. 29–43.

\[5\] J. Dean and S. Ghemawat, "MapReduce: Simplified Data Processing on Large Clusters," in Proc. 6th USENIX Symposium on Operating Systems Design and Implementation (OSDI), 2004, pp. 137–150.

\[6\] K. Shvachko, H. Kuang, S. Radia, and R. Chansler, "The Hadoop Distributed File System," in Proc. IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST), 2010, pp. 1–10.

\[7\] Apache Software Foundation, "HDFS Architecture," Apache Hadoop 3.3 Documentation. https\://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html

\[8\] A. Thusoo et al., "Hive: A Warehousing Solution over a Map-Reduce Framework," Proceedings of the VLDB Endowment, vol. 2, no. 2, pp. 1626–1629, 2009\.

\[9\] Apache Software Foundation, "Apache Parquet Documentation." https\://parquet.apache.org/docs/

\[10\] M. Armbrust et al., "Spark SQL: Relational Data Processing in Spark," in Proc. ACM SIGMOD International Conference on Management of Data, 2015, pp. 1383–1394.

\[11\] J. Kreps, N. Narkhede, and J. Rao, "Kafka: a Distributed Messaging System for Log Processing," in Proc. NetDB Workshop, 2011\.

\[12\] Apache Software Foundation, "Apache Kafka Documentation." https\://kafka.apache.org/documentation/

\[13\] M. Zaharia et al., "Apache Spark: A Unified Engine for Big Data Processing," Communications of the ACM, vol. 59, no. 11, pp. 56–65, 2016\.

\[14\] M. Zaharia et al., "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing," in Proc. 9th USENIX Symposium on Networked Systems Design and Implementation (NSDI), 2012\.

\[15\] M. Armbrust et al., "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark," in Proc. ACM SIGMOD International Conference on Management of Data, 2018, pp. 601–613.

\[16\] R. J. Bolton and D. J. Hand, "Statistical Fraud Detection: A Review," Statistical Science, vol. 17, no. 3, pp. 235–255, 2002\.

\[17\] A. Abdallah, M. A. Maarof, and A. Zainal, "Fraud detection system: A survey," Journal of Network and Computer Applications, vol. 68, pp. 90–113, 2016\.

\[18\] E. W. T. Ngai, Y. Hu, Y. H. Wong, Y. Chen, and X. Sun, "The application of data mining techniques in financial fraud detection: A classification framework and an academic review of literature," Decision Support Systems, vol. 50, no. 3, pp. 559–569, 2011\.

\[19\] L. Breiman, "Random Forests," Machine Learning, vol. 45, no. 1, pp. 5–32, 2001\.

\[20\] T. Chen and C. Guestrin, "XGBoost: A Scalable Tree Boosting System," in Proc. 22nd ACM SIGKDD International Conference on Knowledge Discovery and Data Mining, 2016, pp. 785–794.

\[21\] V. Chandola, A. Banerjee, and V. Kumar, "Anomaly detection: A survey," ACM Computing Surveys, vol. 41, no. 3, article 15, 2009\.

\[22\] M. Sakurada and T. Yairi, "Anomaly Detection Using Autoencoders with Nonlinear Dimensionality Reduction," in Proc. MLSDA 2014 2nd Workshop on Machine Learning for Sensory Data Analysis, 2014, pp. 4–11.

\[23\] N. V. Chawla, K. W. Bowyer, L. O. Hall, and W. P. Kegelmeyer, "SMOTE: Synthetic Minority Over-sampling Technique," Journal of Artificial Intelligence Research, vol. 16, pp. 321–357, 2002\.

\[24\] A. Dal Pozzolo, O. Caelen, R. A. Johnson, and G. Bontempi, "Calibrating Probability with Undersampling for Unbalanced Classification," in Proc. IEEE Symposium Series on Computational Intelligence (SSCI), 2015, pp. 159–166.

\[25\] T. Saito and M. Rehmsmeier, "The Precision-Recall Plot Is More Informative than the ROC Plot When Evaluating Binary Classifiers on Imbalanced Datasets," PLoS ONE, vol. 10, no. 3, e0118432, 2015\.

\[26\] X. Meng et al., "MLlib: Machine Learning in Apache Spark," Journal of Machine Learning Research, vol. 17, no. 34, pp. 1–7, 2016\.

\[27\] D. W. Hosmer, S. Lemeshow, and R. X. Sturdivant, Applied Logistic Regression, 3rd ed. Wiley, 2013\.

\[28\] G. E. Hinton and R. R. Salakhutdinov, "Reducing the Dimensionality of Data with Neural Networks," Science, vol. 313, no. 5786, pp. 504–507, 2006\.

\[29\] D. P. Kingma and J. Ba, "Adam: A Method for Stochastic Optimization," in Proc. 3rd International Conference on Learning Representations (ICLR), 2015\.

\[30\] M. Abadi et al., "TensorFlow: A System for Large-Scale Machine Learning," in Proc. 12th USENIX Symposium on Operating Systems Design and Implementation (OSDI), 2016, pp. 265–283.

\[31\] J. Davis and M. Goadrich, "The Relationship Between Precision-Recall and ROC Curves," in Proc. 23rd International Conference on Machine Learning (ICML), 2006, pp. 233–240.

\[32\] E. A. Lopez-Rojas, "Synthetic Financial Datasets For Fraud Detection," Kaggle. https\://www\.kaggle.com/datasets/ealaxi/paysim1

# **PHỤ LỤC**

## **Phụ lục A. Hướng dẫn chạy hệ thống**

Yêu cầu: Docker Desktop (cấp ít nhất 8 GB RAM), Python 3.10–3.12, Java 11 và tài khoản Kaggle có API token. Mã nguồn tại https\://github.com/camtonguyen/bigdata-fraud-detection.

make setup                 \# tạo .venv, cài thư viện  
cp .env.example .env  
make up && make topics     \# khởi động hạ tầng, tạo topic  
make data && make tables   \# tải PaySim, đưa lên HDFS, tạo bảng Hive  
make train                 \# huấn luyện, ghi vào models/registry  
make stream                \# chạy job streaming (terminal riêng)  
head \-n 10001 data/raw/PS\_\*.csv \> data/sample/paysim\_sample.csv  
make produce               \# phát giao dịch  
make dashboard             \# http\://localhost:8501  
Giao diện web: HDFS NameNode tại cổng 9870, Spark Master tại cổng 8080, dashboard tại cổng 8501\.

## **Phụ lục B. Ví dụ thông điệp cảnh báo**

{"tx\_id": "7b0f9f0e-5c1a-4d6e-9a53-1f2b6c1d0a11",  
 "event\_time": "2026-01-01T01:00:00Z", "step": 1,  
 "type": "TRANSFER", "amount": 181.0,  
 "nameOrig": "C1305486145", "oldbalanceOrg": 181.0, "newbalanceOrig": 0.0,  
 "nameDest": "C553264065", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,  
 "isFraud": 1, "isFlaggedFraud": 0,  
 "ae\_score": 0.81, "hybrid\_score": 0.92, "is\_fraud\_pred": 1,  
 "reason": "high\_hybrid\_score", "processed\_time": "2026-11-20T08:00:01Z"}  
Đây là ví dụ định dạng trong hợp đồng dữ liệu, không phải bản ghi đo được.

## **Phụ lục C. Kiểm thử**

Mã nguồn có kiểm thử tự động cho mô-đun đặc trưng, chia dữ liệu, producer, phân tích thông điệp, phần ghi kết quả, các mô hình và dashboard. Kiểm thử end-to-end (make e2e) phát 2.000 giao dịch giả qua Kafka và kiểm tra: mọi giao dịch TRANSFER, CASH\_OUT đều có trong predictions; thông điệp cảnh báo đúng trường và thứ tự theo hợp đồng; số cảnh báo khớp nhau giữa topic, bảng fraud\_alerts và bảng predictions; độ trễ được ghi nhận.

## **Phụ lục D. Phân công công việc**

**Bảng PL.1. Phân công theo kế hoạch của nhóm**

| MSSV | Họ và tên | Mảng phụ trách |
| ----- | :---- | :---- |
| 26410134 | Nguyễn Thị Cẩm Tố (nhóm trưởng) | Kiến trúc, hợp đồng dữ liệu, EDA, đặc trưng, XGBoost, Autoencoder, thực nghiệm |
| 26410092 | Huỳnh Duy Phúc (nhóm phó) | Producer, mô hình cơ sở, dashboard, kiểm thử end-to-end, video, đóng gói |
| 26410042 | Nguyễn Quang Hoà | Docker, Hive, nạp dữ liệu, CI, Spark Streaming, model registry, đo hiệu năng |
| 26410158 | Nguyễn Thị Tường Vy | Sơ đồ, wireframe, trực quan hóa, giao diện, Chương 2 phần hệ thống, slide, dàn trang |

