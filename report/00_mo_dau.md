# MỞ ĐẦU (T29)

> Số trong ngoặc vuông là tài liệu tham khảo ở cuối file, khi dàn trang (T38) đánh lại số theo danh mục chung.

## 1. Lý do chọn đề tài

Thanh toán qua điện thoại di động đã trở thành một phần của đời sống hằng ngày. Theo Hiệp hội GSMA, năm 2025 thế giới có 2,3 tỷ tài khoản tiền di động và hơn 2.000 tỷ đô la Mỹ được giao dịch qua các tài khoản này, gấp đôi mức của bốn năm trước đó [1]. Tại Việt Nam, Ngân hàng Nhà nước cho biết trong năm 2025, giao dịch không dùng tiền mặt qua kênh điện thoại di động tăng gần 37 % về số lượng và hơn 20 % về giá trị so với năm trước [2].

Đi cùng sự tăng trưởng đó là rủi ro gian lận. Theo số liệu của Bộ Công an được Hiệp hội An ninh mạng quốc gia dẫn lại, chỉ trong 11 tháng đầu năm 2025, lừa đảo trực tuyến ở Việt Nam gây thiệt hại ước tính trên 6.000 tỷ đồng [3]. Với giao dịch di động, tiền được chuyển gần như tức thời và thường được rút ra ngay sau đó, nên một cảnh báo đến chậm vài giờ gần như không còn giá trị. Hệ thống phát hiện gian lận vì vậy không chỉ cần chính xác mà còn phải đưa ra kết quả trong vài giây kể từ khi giao dịch phát sinh.

Bài toán này khó ở ba điểm. Thứ nhất, gian lận rất hiếm: trong bộ dữ liệu mà đề tài sử dụng, chỉ khoảng 0,13 % giao dịch là gian lận. Một mô hình luôn trả lời "bình thường" vẫn đúng 99,87 % nhưng hoàn toàn vô dụng, nên cả cách huấn luyện lẫn cách đánh giá đều phải tính tới sự mất cân bằng này. Thứ hai, các luật cố định do con người đặt ra dễ bị vượt qua: luật có sẵn trong bộ dữ liệu chỉ gắn cờ được 16 trên 8.213 vụ gian lận. Thứ ba, giao dịch đến liên tục với số lượng lớn, vượt khả năng của cách xử lý tuần tự trên một cơ sở dữ liệu truyền thống.

Hai điểm đầu là bài toán của học máy, điểm thứ ba là bài toán của công nghệ dữ liệu lớn. Một mô hình tốt nhưng chỉ chạy được trên tệp dữ liệu tĩnh thì chưa giải quyết được nhu cầu thực tế; một đường ống dữ liệu nhanh nhưng dùng luật đơn giản thì bỏ lọt phần lớn gian lận. Đây là lý do nhóm chọn đề tài **"Xây dựng hệ thống Kafka – Spark Structured Streaming – HDFS/Hive và mô hình XGBoost kết hợp Autoencoder (học sâu) cho phát hiện gian lận giao dịch thanh toán di động thời gian thực"**, trong đó mô hình học máy và hệ thống xử lý dữ liệu được xây dựng và đánh giá cùng nhau.

## 2. Mục tiêu của đề tài

Mục tiêu tổng quát là xây dựng một hệ thống hoàn chỉnh, từ lúc giao dịch phát sinh tới lúc cảnh báo hiện trên màn hình giám sát, có khả năng chấm điểm gian lận cho từng giao dịch gần thời gian thực. Mục tiêu này được chia thành bốn mục tiêu cụ thể:

1. Xây dựng đường ống dữ liệu gồm Apache Kafka để tiếp nhận giao dịch, Spark Structured Streaming để xử lý và chấm điểm, HDFS cùng Hive để lưu trữ, và một dashboard để theo dõi cảnh báo.
2. Xây dựng mô hình phát hiện gian lận kết hợp học có giám sát (XGBoost) với học không giám sát (Autoencoder), trong đó lỗi tái tạo của Autoencoder được dùng làm một đặc trưng đầu vào của XGBoost.
3. So sánh mô hình đề xuất với các mô hình cơ sở (Logistic Regression, Random Forest), với từng mô hình thành phần và với luật cũ của hệ thống, trên cùng một tập kiểm tra.
4. Đánh giá hệ thống bằng số liệu đo được: thông lượng, độ trễ, số giao dịch bị mất hoặc bị ghi trùng.

## 3. Phát biểu bài toán

**Đầu vào** là luồng giao dịch thanh toán di động. Mỗi giao dịch gồm thời điểm, loại giao dịch, số tiền, mã tài khoản gửi và nhận, cùng số dư của hai tài khoản trước và sau giao dịch.

**Đầu ra** cho mỗi giao dịch thuộc loại chuyển tiền (`TRANSFER`) hoặc rút tiền (`CASH_OUT`) gồm một điểm số trong khoảng từ 0 đến 1 thể hiện khả năng gian lận, và một kết luận có cảnh báo hay không dựa trên ngưỡng đã chọn. Mọi kết quả được lưu lại để tra cứu; các giao dịch bị cảnh báo được gửi ngay tới dashboard.

**Dữ liệu huấn luyện và kiểm tra** được chia theo thời gian chứ không chia ngẫu nhiên: phần đầu của tháng dùng để huấn luyện và chọn tham số, 20 % số bước thời gian cuối dùng để kiểm tra. Cách chia này mô phỏng đúng thực tế là mô hình học từ quá khứ để dự đoán tương lai, và tránh việc thông tin của tương lai lọt vào quá trình huấn luyện.

**Độ đo chính** là diện tích dưới đường cong Precision–Recall (PR-AUC), vì độ đo này phản ánh đúng chất lượng phát hiện khi lớp gian lận rất hiếm. Precision, Recall, F1 và ROC-AUC được báo cáo kèm để đối chiếu.

## 4. Đối tượng và phạm vi nghiên cứu

Đối tượng nghiên cứu là các phương pháp phát hiện giao dịch gian lận và các công nghệ xử lý dữ liệu lớn theo luồng.

Về dữ liệu, đề tài dùng bộ PaySim với 6.362.620 giao dịch, mô phỏng một tháng hoạt động của một dịch vụ tiền di động [4]. PaySim là dữ liệu mô phỏng, được tạo ra từ các đặc tính thống kê của nhật ký giao dịch thật. Dữ liệu thật của ngân hàng và ví điện tử hầu như không được công bố vì lý do bảo mật, nên đây là lựa chọn khả thi. Hệ quả là các kết quả về độ chính xác trong báo cáo chỉ có ý nghĩa trên bộ dữ liệu này, không thể suy ra trực tiếp cho dữ liệu thật.

Về hệ thống, toàn bộ các thành phần được triển khai bằng Docker Compose trên một máy tính. Cách triển khai này giữ đúng vai trò của từng thành phần nhưng chưa phản ánh khả năng mở rộng trên một cụm nhiều máy.

Đề tài chỉ dùng bộ PaySim, không dùng thêm bộ dữ liệu khác, và xử lý mất cân bằng bằng class weight, không sinh mẫu tổng hợp bằng SMOTE. Kỹ thuật undersampling đã được cài đặt nhưng chưa dùng khi huấn luyện. Đề tài cũng không bao gồm việc chặn giao dịch tự động, không xây dựng đặc trưng theo lịch sử từng tài khoản trong luồng streaming, và không so sánh thực nghiệm với các nền tảng xử lý luồng khác như Apache Flink. Các nội dung này được nêu ở phần hướng phát triển.

## 5. Phương pháp thực hiện

Nhóm kết hợp nghiên cứu lý thuyết với thực nghiệm. Phần lý thuyết tìm hiểu các công nghệ dữ liệu lớn, các hướng tiếp cận phát hiện gian lận và cách đánh giá mô hình trên dữ liệu mất cân bằng. Phần thực nghiệm đi theo hai luồng.

Luồng thứ nhất là luồng batch: dữ liệu PaySim được đưa lên HDFS, khám phá, tạo đặc trưng rồi dùng để huấn luyện và so sánh các mô hình. Mô hình đề xuất (XGBoost dùng thêm lỗi tái tạo của Autoencoder làm đặc trưng) cùng các tham số đi kèm được lưu thành phiên bản trong kho mô hình.

Luồng thứ hai là luồng streaming: một chương trình phát lại giao dịch PaySim vào Kafka để đóng vai hệ thống thanh toán; Spark đọc luồng này, tạo đặc trưng bằng đúng mô-đun đã dùng khi huấn luyện, nạp mô hình từ kho và chấm điểm. Hiệu năng được đo khi thay đổi tốc độ phát giao dịch.

## 6. Ý nghĩa của đề tài

Về mặt học thuật, đề tài kiểm chứng trên cùng một tập dữ liệu việc đưa tín hiệu bất thường của Autoencoder vào một mô hình có giám sát, và so sánh với việc dùng riêng từng mô hình. Về mặt thực tiễn, đề tài cho thấy cách ghép các công cụ mã nguồn mở thành một hệ thống chấm điểm giao dịch gần thời gian thực có thể dựng lại bằng vài lệnh, kèm số liệu cụ thể về hiệu năng và giới hạn của nó.

## 7. Bố cục báo cáo

Ngoài phần Mở đầu và Kết luận, báo cáo gồm ba chương:

- **Chương 1. Tổng quan** trình bày đặc trưng của dữ liệu lớn, các công nghệ HDFS, Hive, Kafka, Spark, và các phương pháp phát hiện gian lận cùng lý do lựa chọn.
- **Chương 2. Phân tích và thiết kế** trình bày kiến trúc hệ thống, luồng dữ liệu, cách tiền xử lý, xử lý mất cân bằng, các mô hình và độ đo đánh giá.
- **Chương 3. Thực nghiệm** mô tả dữ liệu, quá trình xây dựng hệ thống, kết quả so sánh các mô hình và kết quả đo hiệu năng hệ thống.

## Tài liệu tham khảo (phần Mở đầu)

[1] GSMA, "Mobile Money accounted for $2 trillion in transactions in 2025, doubling since 2021 as active accounts continue to grow," 24/03/2026. https://www.gsma.com/newsroom/press-release/mobile-money-accounted-for-2-trillion-in-transactions-in-2025-doubling-since-2021-as-active-accounts-continue-to-grow/

[2] Báo Sài Gòn Giải Phóng, "Giá trị thanh toán không dùng tiền mặt năm 2025 tăng gấp 28 lần GDP" (dẫn số liệu Ngân hàng Nhà nước Việt Nam), 02/02/2026. https://www.sggp.org.vn/gia-tri-thanh-toan-khong-dung-tien-mat-nam-2025-tang-gap-28-lan-gdp-post836575.html

[3] Báo Sài Gòn Giải Phóng, "Năm 2025, thiệt hại do lừa đảo trực tuyến ở Việt Nam ước tính trên 6.000 tỷ đồng" (dẫn Hiệp hội An ninh mạng quốc gia và Bộ Công an), 07/01/2026. https://www.sggp.org.vn/nam-2025-thiet-hai-do-lua-dao-truc-tuyen-o-viet-nam-uoc-tinh-tren-6000-ty-dong-post832336.html

[4] E. A. Lopez-Rojas, A. Elmir, and S. Axelsson, "PaySim: A financial mobile money simulator for fraud detection," in Proc. 28th European Modeling and Simulation Symposium (EMSS), 2016, pp. 249–255.
