# Style guide (T03)

Quy ước trình bày dùng chung cho sơ đồ, hình và bảng trong báo cáo, slide và dashboard.
Bảng màu, cỡ chữ và kích thước dưới đây lấy trực tiếp từ `docs/diagrams/T03-so-do-kien-truc.drawio`.

## 1. Bảng màu

Mỗi nhóm thành phần có ba màu: nền, viền, chữ. Chữ phụ (dòng mô tả nhỏ) dùng màu viền của nhóm.

| Nhóm | Dùng cho | Nền | Viền / chữ phụ | Chữ chính |
|---|---|---|---|---|
| Kafka | Topic `transactions`, `fraud-alerts` | `#EEEDFE` | `#534AB7` | `#3C3489` |
| Spark | Bước xử lý, huấn luyện, chấm điểm | `#E1F5EE` | `#0F6E56` | `#085041` |
| Trung tính | Nguồn dữ liệu, lưu trữ, hiển thị (PaySim, HDFS + Hive, Model registry, Streamlit, file kết quả) | `#F1EFE8` | `#5F5E5A` | `#444441` |

Màu phụ trợ:

| Dùng cho | Màu |
|---|---|
| Tiêu đề khối (đậm) | `#2C2C2A` |
| Viền khung nhóm (nét đứt `4 4`) | `#888780` |
| Mũi tên | `#73726C` |

Màu dữ liệu (biểu đồ EDA, dashboard). Khác màu thành phần ở trên, các màu này mã hóa ý nghĩa của dữ liệu:

| Ý nghĩa | Màu |
|---|---|
| Giao dịch bình thường | `#0F6E56` |
| Gian lận, cảnh báo | `#C0392B` |
| Nhóm thứ 3 và 4 khi so sánh nhiều nhóm | `#534AB7`, `#5F5E5A` |

Thứ tự màu cho biểu đồ nhiều nhóm: `#0F6E56`, `#534AB7`, `#5F5E5A`, `#C0392B`. Luôn có nhãn hoặc chú giải đi kèm, không dựa vào màu một mình.

Quy tắc: không thêm nhóm màu mới nếu chưa cập nhật bảng này. Không dùng màu làm phương tiện duy nhất để phân biệt (luôn có nhãn chữ), để bản in đen trắng vẫn đọc được.

## 2. Font và cỡ chữ

| Thành phần | Cỡ | Kiểu |
|---|---|---|
| Tên khối trong ô | 14 | Đậm |
| Dòng mô tả trong ô | 12 | Thường, màu viền của nhóm |
| Tiêu đề khung nhóm | 14 | Đậm, căn phải |
| Chú thích khung, legend | 12 | Thường, `#5F5E5A` |

Font: mặc định của draw.io (Helvetica, dự phòng Arial). Không chỉ định font riêng trong file `.drawio`, để máy nào mở cũng ra giống nhau.
Biểu đồ matplotlib (T10): tiêu đề 14 đậm `#2C2C2A`; nhãn trục và chú thích 12 `#5F5E5A`; bỏ viền trên và phải; chỉ kẻ lưới ngang, mảnh, màu `#888780` nhạt; dùng trục log cho đại lượng lệch phải (số giao dịch, `amount`); mỗi hình lưu PNG nền trắng, 200 dpi, tên `eda_<nội dung>.png` trong `results/figures/`.
Nhãn dùng tiếng Việt có dấu. Tên kỹ thuật (topic, cột, đường dẫn) giữ nguyên dạng gốc, ví dụ `ae_log_error`, `nameOrig`, `results/benchmark/benchmark.csv`.

## 3. Mẫu hình (draw.io)

**Ô (box)**

- Bo góc `rounded=1; arcSize=14`, viền 1 pt.
- Ô thường rộng 130 x cao 56. Ô nhiều dòng hoặc nhãn dài rộng hơn (150 đến 195), giữ cao 56 (hoặc 94 khi có 3 dòng mô tả).
- Một dòng tên đậm, tối đa hai dòng mô tả. Nhãn dài thì nới rộng ô, không thu nhỏ chữ.

**Khung nhóm (luồng)**

- Bo góc `arcSize=4`, nét đứt `4 4`, không nền, viền `#888780`, 1 pt.
- Tiêu đề khung đặt góc trên bên phải.

**Mũi tên**

- Đầu mũi tên mở (`endArrow=open; endFill=0; endSize=7`), nét 1,5 pt, màu `#73726C`.
- Nét liền: luồng dữ liệu. Nét đứt `5 4`: nạp mô hình từ registry vào streaming (có trong legend).
- Hạn chế đường gấp khúc; nếu cần, đi theo góc vuông.

**Legend**

- Đặt dưới cùng sơ đồ, ô mẫu 12 x 12 kèm nhãn nhóm màu, dùng đúng tên ở bảng mục 1.

**Cách đặt tên nhãn**

- Kafka: ghi cả số partition và khóa, ví dụ "3 partition, key = nameOrig".
- Chấm điểm: ghi "XGBoost + ae_log_error", không ghi "Hybrid", vì không có công thức trộn điểm.

## 4. Mẫu bảng

Dùng cho bảng trong báo cáo và slide (so sánh mô hình, benchmark).

| Thành phần | Quy ước |
|---|---|
| Hàng tiêu đề | Chữ đậm, nền `#F1EFE8`, viền dưới `#5F5E5A` |
| Hàng dữ liệu | Nền trắng, đường kẻ ngang mảnh `#888780`, không kẻ dọc |
| Số | Căn phải, cùng số chữ số thập phân trong một cột |
| Chữ | Căn trái |
| Giá trị tốt nhất trong cột | In đậm, không tô màu |
| Đơn vị | Ghi trong tiêu đề cột, ví dụ "Thời gian (s)" |
| Chú thích | Một dòng dưới bảng, cỡ nhỏ hơn bảng một bậc |

Bảng so sánh mô hình dùng chung một thứ tự ở mọi nơi, theo `docs/data_contract.md` mục 5: LR, RF, XGBoost, Autoencoder, rồi mô hình cuối. Mô hình cuối hiển thị là "XGBoost + ae_log_error" (khóa `Hybrid` trong `metrics.json`); luật cũ `Rule_isFlaggedFraud` đặt cuối bảng.

## 5. Xuất file và đặt tên

- Chỉnh sửa trên file nguồn `docs/diagrams/T03-so-do-kien-truc.drawio`; PNG chỉ là bản xuất ra, không sửa tay.
- Xuất PNG từ draw.io: nền trắng, viền 10 px, rộng tối thiểu 1400 px. Thường phóng 200%; trang nào hẹp hơn thì phóng cao hơn cho đủ 1400 px.
- Tên file (cả `.drawio` và PNG): không dấu, không dấu cách, nối bằng gạch ngang. Mã task viết hoa (`T03`), phần còn lại viết thường. PNG theo mẫu `T<mã>-<số trang>-<mô-tả>.png`; file nguồn theo mẫu `T<mã>-<mô-tả>.drawio`.

| Trang | File |
|---|---|
| 1 | `T03-1-kien-truc-tong-the.png` |
| 2 | `T03-2-luong-streaming-chi-tiet.png` |
| 3 | `T03-3-luong-batch-chi-tiet.png` |

- Tên nhánh: `docs/<mảng>-<mô-tả>`, chữ thường, gạch ngang.

## 6. Áp dụng cho Streamlit (T23) và biểu đồ EDA (T10)

T10 (`results/figures/`) và T23 (`src/dashboard/`) dùng chung bảng màu mục 1 và cỡ chữ mục 2.

Giá trị theme mà T23 áp dụng. `src/dashboard/.streamlit/config.toml` hiện đang là giá trị tạm (đỏ `#C0392B` làm màu chính), T23 cập nhật theo bảng này:

| Khóa theme | Giá trị | Lý do |
|---|---|---|
| `primaryColor` | `#0F6E56` | Màu nhóm Spark |
| `backgroundColor` | `#FFFFFF` | Nền trắng như sơ đồ |
| `secondaryBackgroundColor` | `#F1EFE8` | Nền nhóm trung tính |
| `textColor` | `#2C2C2A` | Chữ tiêu đề trong sơ đồ |
| `font` | `"sans serif"` | Giá trị hợp lệ của Streamlit, gần Helvetica/Arial của sơ đồ |

Màu gian lận `#C0392B` dùng cho biểu đồ cảnh báo; thứ tự màu biểu đồ nhiều nhóm theo mục 1.
