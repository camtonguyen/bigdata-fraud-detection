# CHƯƠNG 1. TỔNG QUAN (phần công nghệ – T30)

> Bản nháp phần công nghệ của Chương 1 (Hoà). Phần các phương pháp phát hiện gian lận (T31) do Vy viết, sẽ ghép vào cùng chương. Viết dạng đoạn văn theo yêu cầu của giảng viên; số trong ngoặc vuông là tài liệu tham khảo ở cuối file, khi dàn trang (T38) đánh lại số theo danh mục chung.

## 1.1. Dữ liệu lớn và đặc trưng 5V

Dữ liệu lớn (Big Data) là những tập dữ liệu có kích thước, tốc độ phát sinh hoặc mức độ đa dạng vượt quá khả năng thu thập, lưu trữ và xử lý của các công cụ cơ sở dữ liệu truyền thống trong một khoảng thời gian chấp nhận được [1], [2]. Sự bùng nổ dữ liệu đến từ điện thoại thông minh, điện toán đám mây, Internet vạn vật và mạng xã hội, khiến lượng dữ liệu toàn cầu tăng theo cấp số mũ. Thách thức không chỉ nằm ở việc lưu trữ mà ở cả chuỗi thu thập, quản lý, tìm kiếm, chia sẻ, truyền tải, phân tích và trực quan hóa dữ liệu.

Laney (2001) mô tả dữ liệu lớn qua ba chiều Volume, Velocity và Variety [1]; về sau giới nghiên cứu bổ sung Value và Veracity thành mô hình 5V [2]. Volume là khối lượng dữ liệu, từ terabyte đến petabyte, buộc dữ liệu phải được phân tán trên nhiều máy thay vì một máy chủ. Velocity là tốc độ dữ liệu được sinh ra và cần được xử lý; với giao dịch thanh toán, giá trị của một cảnh báo gian lận giảm nhanh theo thời gian nên hệ thống phải xử lý gần thời gian thực. Variety là sự đa dạng về định dạng: dữ liệu có cấu trúc (bảng quan hệ), bán cấu trúc (JSON, XML, log) và phi cấu trúc (văn bản, hình ảnh, âm thanh), trong đó dữ liệu phi cấu trúc chiếm phần lớn. Value là giá trị khai thác được, tức dữ liệu chỉ có ý nghĩa khi được chuyển thành thông tin phục vụ ra quyết định. Veracity là độ tin cậy của dữ liệu, gồm thiếu giá trị, nhiễu, bất thường và sai lệch giữa các nguồn.

Bài toán của đề tài thể hiện rõ bốn trong năm đặc trưng. Bộ dữ liệu PaySim gồm 6.362.620 giao dịch mô phỏng một tháng hoạt động của dịch vụ tiền di động [11] (Volume). Giao dịch đến liên tục và cần được chấm điểm ngay khi phát sinh (Velocity). Riêng Variety thể hiện không rõ: PaySim là dữ liệu có cấu trúc với lược đồ cố định, việc truyền giao dịch dưới dạng JSON rồi lưu thành Parquet chỉ là đổi định dạng của cùng một dữ liệu, nên đề tài ít thể hiện đặc trưng này. Giá trị nằm ở việc phát hiện kịp thời khoảng 0,13% giao dịch gian lận lẫn trong các giao dịch bình thường (Value), và dữ liệu có sai lệch số dư giữa trước và sau giao dịch cần được xử lý khi xây dựng đặc trưng (Veracity).

## 1.2. Công nghệ lưu trữ: hệ thống tệp phân tán HDFS

### 1.2.1. Nền tảng từ Google File System và MapReduce

Năm 2003, Google công bố Google File System (GFS), hệ thống tệp phân tán chạy trên hàng trăm máy chủ phổ thông [3]. GFS xuất phát từ ba nhận định: lỗi phần cứng là chuyện thường ngày ở quy mô lớn, tệp dữ liệu thường rất lớn, và phần lớn thao tác là đọc tuần tự hoặc ghi nối thêm vào cuối tệp. Từ đó GFS chia tệp thành các khối (chunk) 64 MB, nhân bản mỗi khối trên nhiều máy, và dùng một máy chủ chính (master) chỉ giữ siêu dữ liệu, còn dữ liệu được truyền trực tiếp giữa máy khách và các máy lưu trữ. Năm 2004, Google công bố mô hình lập trình MapReduce [4], trong đó phép tính được đưa đến nơi chứa dữ liệu: hàm Map chạy song song trên từng khối, kết quả trung gian được xáo trộn và sắp xếp theo khóa, rồi hàm Reduce tổng hợp. Hai công trình này là nền móng của hệ sinh thái Apache Hadoop.

### 1.2.2. Kiến trúc HDFS

Hadoop Distributed File System (HDFS) là bản hiện thực mã nguồn mở theo thiết kế của GFS [5]. Một cụm HDFS gồm một NameNode và nhiều DataNode. NameNode quản lý không gian tên (cây thư mục, tên tệp, quyền truy cập) và ánh xạ từ mỗi tệp đến các khối cùng vị trí của chúng; NameNode không chứa dữ liệu người dùng. DataNode lưu các khối dữ liệu trên đĩa cục bộ, định kỳ gửi tín hiệu nhịp tim (heartbeat) và báo cáo khối (block report) về NameNode. Kích thước khối mặc định từ Hadoop 2 là 128 MB và hệ số nhân bản mặc định là 3 [6]; khi một DataNode ngừng gửi nhịp tim, NameNode tự tạo thêm bản sao cho các khối bị thiếu từ những bản còn lại.

Khi đọc, máy khách hỏi NameNode vị trí các khối rồi đọc trực tiếp từ DataNode gần nhất. Khi ghi, NameNode chọn danh sách DataNode cho từng khối và dữ liệu được truyền theo đường ống (pipeline) qua các bản sao. Cơ chế Secondary NameNode định kỳ gộp nhật ký thay đổi (edit log) vào ảnh hệ thống tệp (fsimage) để tạo điểm kiểm tra (checkpoint), giúp NameNode khởi động lại nhanh hơn; đây không phải là bản dự phòng nóng của NameNode [5]. HDFS phù hợp với khối lượng lớn ghi một lần, đọc nhiều lần, nhưng không phù hợp với nhiều tệp rất nhỏ hoặc cập nhật ngẫu nhiên giữa tệp.

### 1.2.3. Vai trò trong đề tài

Hệ thống dùng HDFS (một NameNode, một DataNode trong Docker Compose, hệ số nhân bản 1 do chỉ có một nút) làm tầng lưu trữ chung. Dữ liệu PaySim gốc được đưa lên `/data/raw/paysim`, sau đó chuyển sang định dạng Parquet tại `/data/curated`. Kết quả chấm điểm từ luồng streaming và trạng thái checkpoint của Spark cũng nằm trên HDFS, để khi tác vụ bị dừng có thể chạy lại từ điểm đã xử lý.

## 1.3. Công nghệ truy vấn: Apache Hive

Apache Hive là kho dữ liệu xây dựng trên Hadoop, cho phép truy vấn dữ liệu trên HDFS bằng ngôn ngữ HiveQL gần với SQL [7]. Thành phần quan trọng nhất của Hive là metastore, nơi lưu lược đồ bảng (tên cột, kiểu dữ liệu, định dạng lưu trữ, vị trí trên HDFS, danh sách phân vùng). Nhờ metastore, cùng một thư mục tệp trên HDFS có thể được xem như một bảng quan hệ. Hive hỗ trợ bảng ngoài (external table), trong đó Hive chỉ quản lý lược đồ còn dữ liệu do công cụ khác ghi; xóa bảng ngoài không xóa dữ liệu. Phân vùng (partition) chia bảng thành thư mục con theo giá trị một cột, ví dụ theo ngày, để truy vấn chỉ đọc phần dữ liệu cần thiết.

Hive làm việc tốt với các định dạng lưu trữ dạng cột như Parquet. Parquet lưu dữ liệu theo từng cột kèm thống kê, nén tốt và cho phép chỉ đọc các cột được truy vấn, nên phù hợp với phân tích trên bảng nhiều dòng [12]. Spark SQL có thể dùng trực tiếp metastore của Hive và đọc ghi các bảng Hive [14].

Trong đề tài, nhóm dùng Hive support có sẵn của Spark (metastore Derby nhúng) thay vì dựng một dịch vụ Hive riêng, để hạ tầng gọn hơn. Ba bảng ngoài `fraud.transactions_raw`, `fraud.predictions` và `fraud.fraud_alerts` trỏ vào các thư mục Parquet trên HDFS; hai bảng sau phân vùng theo cột `dt` (ngày của giao dịch). Lệnh `MSCK REPAIR TABLE` được dùng để đăng ký các phân vùng mới do luồng streaming ghi ra.

## 1.4. Công nghệ truyền tải: Apache Kafka

Apache Kafka là nền tảng truyền thông điệp phân tán theo mô hình xuất bản – đăng ký, được LinkedIn phát triển để thu thập và phân phối dữ liệu sự kiện với thông lượng lớn [8]. Dữ liệu trong Kafka được tổ chức thành các chủ đề (topic); mỗi topic chia thành nhiều phân vùng (partition), mỗi phân vùng là một nhật ký chỉ ghi nối thêm, có thứ tự, và mỗi thông điệp có một vị trí (offset) tăng dần. Bên gửi (producer) chọn phân vùng theo khóa của thông điệp, nên các thông điệp cùng khóa luôn vào cùng một phân vùng và giữ thứ tự. Bên nhận (consumer) thuộc một nhóm (consumer group) chia nhau các phân vùng để đọc song song và tự quản lý offset, nhờ đó có thể đọc lại dữ liệu cũ hoặc tiếp tục từ vị trí đã dừng.

Kafka lưu thông điệp trên đĩa trong thời gian cấu hình (retention) thay vì xóa ngay khi đã đọc, và nhân bản phân vùng giữa các broker để chịu lỗi [10]. Đặc điểm này tách rời tốc độ của bên gửi và bên nhận: khi bên xử lý chậm hoặc khởi động lại, dữ liệu vẫn nằm trong Kafka chờ được đọc. So với các hàng đợi truyền thống như RabbitMQ, Kafka thiên về thông lượng cao và khả năng đọc lại luồng sự kiện, phù hợp làm đầu vào cho xử lý luồng.

Trong đề tài, producer viết bằng Python phát lại giao dịch PaySim theo thứ tự `step` vào topic `transactions` (3 phân vùng, khóa là `nameOrig` để giao dịch của cùng một tài khoản giữ thứ tự). Spark đọc topic này, và các giao dịch bị đánh giá là gian lận được gửi sang topic `fraud-alerts` để dashboard hiển thị. Tốc độ phát của producer điều chỉnh được, phục vụ việc đo thông lượng và độ trễ của hệ thống.

## 1.5. Công nghệ xử lý: Apache Spark và Structured Streaming

### 1.5.1. Apache Spark

Apache Spark là framework tính toán phân tán mã nguồn mở, ra đời tại AMPLab (Đại học California, Berkeley) nhằm khắc phục hạn chế của MapReduce với các tác vụ lặp và tương tác [9]. MapReduce ghi kết quả trung gian xuống đĩa sau mỗi bước, trong khi Spark giữ dữ liệu trong bộ nhớ giữa các bước, nhờ đó nhanh hơn đáng kể với thuật toán học máy và truy vấn nhiều giai đoạn. Cấu trúc dữ liệu nền tảng là RDD (Resilient Distributed Dataset), tập dữ liệu chỉ đọc được chia thành các phân vùng nằm trên nhiều máy [13]. RDD chịu lỗi nhờ lưu "dòng dõi" (lineage) các phép biến đổi đã tạo ra nó: khi mất một phân vùng, Spark tính lại phân vùng đó từ dữ liệu gốc thay vì phải nhân bản dữ liệu.

Các phép toán trên Spark chia thành biến đổi (transformation), được thực thi lười (lazy) và chỉ ghi lại trong đồ thị DAG, và hành động (action), kích hoạt việc tính toán. Một ứng dụng Spark gồm chương trình driver lập kế hoạch DAG và chia thành các giai đoạn (stage) và tác vụ (task), trình quản lý cụm (standalone, YARN hoặc Kubernetes) cấp tài nguyên, và các executor trên worker thực thi task. Trên lõi Spark Core có các thư viện Spark SQL cho dữ liệu có cấu trúc, Structured Streaming cho dữ liệu luồng, MLlib cho học máy và GraphX cho đồ thị. Spark SQL cung cấp API DataFrame và bộ tối ưu Catalyst, tự động tối ưu kế hoạch truy vấn trước khi thực thi [14].

### 1.5.2. Spark Structured Streaming

Structured Streaming là mô-đun xử lý luồng xây dựng trên Spark SQL [15]. Ý tưởng chính là coi luồng dữ liệu như một bảng không giới hạn được nối thêm dòng liên tục: người lập trình viết truy vấn bằng cùng API DataFrame như với dữ liệu tĩnh, còn Spark tự thực thi truy vấn theo kiểu tăng dần trên từng lô nhỏ (micro-batch). Mô hình này thay thế API DStream cũ của Spark Streaming. Mỗi micro-batch đọc một khoảng offset từ nguồn (ví dụ Kafka), xử lý và ghi kết quả ra đích. Offset đã xử lý và trạng thái của truy vấn được ghi vào thư mục checkpoint, nên khi ứng dụng khởi động lại, truy vấn tiếp tục đúng từ vị trí đã dừng. Khi nguồn có thể đọc lại (như Kafka) và đích ghi lũy đẳng, Structured Streaming bảo đảm mỗi bản ghi được phản ánh đúng một lần (exactly-once) [15]. Tuy nhiên, bảo đảm này không tự áp dụng cho đích ghi qua `foreachBatch`: nếu job dừng sau khi đã ghi một lô nhưng trước khi checkpoint ghi nhận lô đó, lần chạy lại sẽ xử lý và ghi lại lô này, tức chỉ đạt mức ít nhất một lần (at-least-once).

Với các phép tính có trạng thái như gộp theo cửa sổ thời gian, Structured Streaming dùng watermark để giới hạn dữ liệu đến muộn và giải phóng trạng thái cũ. Với các phép tính không trạng thái như chấm điểm từng giao dịch độc lập, không cần watermark. API `foreachBatch` cho phép xử lý mỗi micro-batch như một DataFrame tĩnh, từ đó ghi một lô ra nhiều đích khác nhau trong cùng một truy vấn.

### 1.5.3. Vai trò trong đề tài

Spark đảm nhận cả hai luồng của hệ thống. Ở luồng batch, Spark đọc dữ liệu Parquet trên HDFS, tạo đặc trưng và huấn luyện các mô hình. Ở luồng streaming, Structured Streaming đọc topic `transactions`, phân tích thông điệp JSON, giữ dấu thời gian Kafka để đo độ trễ, tạo đặc trưng bằng cùng một mô-đun với luồng batch để tránh lệch đặc trưng giữa huấn luyện và suy luận, rồi chấm điểm bằng mô hình đã huấn luyện. Một truy vấn `foreachBatch` duy nhất ghi kết quả vào bảng `predictions`, `fraud_alerts` và gửi cảnh báo sang Kafka; checkpoint đặt trên HDFS. Vì ghi qua `foreachBatch` nên hệ thống bảo đảm at-least-once: khi job khởi động lại, một lô có thể bị ghi hai lần, dẫn tới giao dịch hoặc cảnh báo trùng `tx_id`; có thể loại trùng theo `tx_id` khi truy vấn. Do chỉ chấm điểm từng giao dịch, luồng không dùng watermark.

## 1.6. Tổng hợp lựa chọn công nghệ

Bảng 1.1 tóm tắt vai trò của từng công nghệ trong kiến trúc của đề tài.

| Tầng | Công nghệ | Vai trò trong đề tài | Lý do lựa chọn |
|---|---|---|---|
| Truyền tải | Apache Kafka | Nhận giao dịch (`transactions`), phát cảnh báo (`fraud-alerts`) | Thông lượng cao, lưu bền, đọc lại được, giữ thứ tự theo khóa tài khoản |
| Xử lý | Spark Structured Streaming, Spark SQL, MLlib | Tạo đặc trưng, huấn luyện, chấm điểm gần thời gian thực | Một API cho cả batch và streaming, xử lý trong bộ nhớ, checkpoint chịu lỗi |
| Lưu trữ | HDFS | Dữ liệu gốc, dữ liệu Parquet, checkpoint | Phân tán, chịu lỗi bằng nhân bản, phù hợp tệp lớn ghi một lần đọc nhiều lần |
| Truy vấn | Hive (qua Spark), Parquet | Bảng `transactions_raw`, `predictions`, `fraud_alerts` | Truy vấn SQL trên HDFS, phân vùng theo ngày, định dạng cột nén tốt |

Các công nghệ thay thế như Apache Flink (xử lý luồng theo từng sự kiện) hay RabbitMQ (hàng đợi thông điệp) cũng có thể đáp ứng bài toán; nhóm chọn bộ Kafka – Spark – HDFS/Hive vì đây là tổ hợp phổ biến, tài liệu phong phú và bám sát nội dung môn học.

## Tài liệu tham khảo (phần công nghệ)

[1] D. Laney, "3D Data Management: Controlling Data Volume, Velocity, and Variety," META Group, Application Delivery Strategies, File 949, 2001.

[2] A. Gandomi and M. Haider, "Beyond the hype: Big data concepts, methods, and analytics," International Journal of Information Management, vol. 35, no. 2, pp. 137–144, 2015.

[3] S. Ghemawat, H. Gobioff, and S.-T. Leung, "The Google File System," in Proc. 19th ACM Symposium on Operating Systems Principles (SOSP), 2003, pp. 29–43.

[4] J. Dean and S. Ghemawat, "MapReduce: Simplified Data Processing on Large Clusters," in Proc. 6th USENIX Symposium on Operating Systems Design and Implementation (OSDI), 2004, pp. 137–150.

[5] K. Shvachko, H. Kuang, S. Radia, and R. Chansler, "The Hadoop Distributed File System," in Proc. IEEE 26th Symposium on Mass Storage Systems and Technologies (MSST), 2010, pp. 1–10.

[6] Apache Software Foundation, "HDFS Architecture," Apache Hadoop 3.3 Documentation. https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html (truy cập ngày 30/12/2026).

[7] A. Thusoo et al., "Hive: A Warehousing Solution over a Map-Reduce Framework," Proceedings of the VLDB Endowment, vol. 2, no. 2, pp. 1626–1629, 2009.

[8] J. Kreps, N. Narkhede, and J. Rao, "Kafka: a Distributed Messaging System for Log Processing," in Proc. NetDB Workshop, 2011, pp. 1–7.

[9] M. Zaharia et al., "Apache Spark: A Unified Engine for Big Data Processing," Communications of the ACM, vol. 59, no. 11, pp. 56–65, 2016.

[10] Apache Software Foundation, "Apache Kafka Documentation." https://kafka.apache.org/documentation/ (truy cập ngày 30/12/2026).

[11] E. A. Lopez-Rojas, A. Elmir, and S. Axelsson, "PaySim: A financial mobile money simulator for fraud detection," in Proc. 28th European Modeling and Simulation Symposium (EMSS), 2016, pp. 249–255.

[12] Apache Software Foundation, "Apache Parquet Documentation." https://parquet.apache.org/docs/ (truy cập ngày 30/12/2026).

[13] M. Zaharia et al., "Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing," in Proc. 9th USENIX Symposium on Networked Systems Design and Implementation (NSDI), 2012, pp. 15–28.

[14] M. Armbrust et al., "Spark SQL: Relational Data Processing in Spark," in Proc. ACM SIGMOD International Conference on Management of Data, 2015, pp. 1383–1394.

[15] M. Armbrust et al., "Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark," in Proc. ACM SIGMOD International Conference on Management of Data, 2018, pp. 601–613.
