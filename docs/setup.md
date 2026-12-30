# Hướng dẫn cài đặt (T05 – Phúc)

Yêu cầu: Docker Desktop (≥ 8 GB RAM), **Python 3.10–3.12** (tensorflow chưa hỗ trợ 3.13+), Java 11, tài khoản Kaggle (API token).

```bash
make setup                     # tạo .venv, cài requirements, kiểm tra môi trường, bật git hook
cp .env.example .env
make up && make topics && make data && make tables
```

`make setup` tự chọn python3.12 / 3.11 / 3.10 có trên máy và báo cách cài nếu thiếu. `make test`, `make lint`, `make produce`, `make dashboard` tự dùng `.venv`, không cần `source .venv/bin/activate`.

## Cấu hình riêng từng người (tùy chọn)

Sao chép `Makefile.local.example` thành `Makefile.local` (file này không bị commit) rồi bỏ comment dòng cần dùng:

```make
PY = /opt/homebrew/bin/python3.12             # chọn đúng bản Python
export JAVA_HOME = /opt/homebrew/opt/openjdk@11   # Java 11 không phải bản mặc định
```

Hoặc chỉ ghi đè một lần: `make setup PY=python3.11`. Người dùng pyenv/uv có sẵn `.python-version` (3.12).

## Lỗi thường gặp

| Triệu chứng | Cách xử lý |
|---|---|
| `No matching distribution found for tensorflow` | `python3` mặc định là 3.13+. `brew install python@3.12` rồi `make setup` |
| `libomp.dylib could not be loaded` (xgboost) | `brew install libomp` |
| `Unable to locate a Java Runtime` | `brew install openjdk@11`, đặt `JAVA_HOME` (xem trên) |
| Cảnh báo `platform (linux/amd64) does not match` khi `make up` | Bình thường trên Mac Apple Silicon: image Hadoop (bde2020) chỉ có amd64 nên chạy qua giả lập, khởi động chậm hơn 1–2 phút |
| `make up` xong nhưng HDFS có 0 datanode, log datanode báo `hostname cannot be resolved` | Docker engine trong WSL2/Linux không tra ngược IP ra tên container. `infra/hadoop/hadoop.env` đã tắt kiểm tra này (`dfs.namenode.datanode.registration.ip-hostname-check=false`); nếu vẫn gặp, chạy `make down` rồi `docker volume rm infra_namenode infra_datanode` và `make up` lại |
| `make up` báo xong nhưng container `kafka` thoát (`Exited (1)`), log có `NodeExistsException` ở `registerBroker`; `make topics` lỗi vì không có broker | Thường gặp ở lần `make up` đầu sau khi container cũ bị tạo lại: ZooKeeper còn giữ bản đăng ký broker của phiên cũ. Chờ khoảng 30 giây rồi `docker compose -f infra/docker-compose.yml start kafka`, kiểm tra bằng `docker compose -f infra/docker-compose.yml ps` rồi chạy lại `make topics` (#76) |
| `PYTHON_VERSION_MISMATCH` (Spark) | worker dùng Python khác driver: chạy qua `make test`, hoặc `export PYSPARK_PYTHON=$PWD/.venv/bin/python` |

## Windows

Chạy trong WSL2 (Ubuntu); Makefile và script viết cho Linux/macOS nên không chạy trực tiếp bằng PowerShell hay Git Bash.

- Docker Desktop: bật WSL integration cho Ubuntu. Clone repo trong thư mục của WSL (vd `~/code`), không đặt ở `/mnt/c/...` vì rất chậm.
- Trong Ubuntu: `sudo apt install make python3-venv openjdk-11-jdk`, rồi làm như phần đầu trang.
- Nếu vẫn dùng Git Bash: chưa có `make`, và Git Bash tự đổi đường dẫn bắt đầu bằng `/` khi gọi `docker compose exec` (lỗi `No FileSystem for scheme "C"`), nên phải `export MSYS_NO_PATHCONV=1` trước.

## Mô hình và đo hiệu năng (T17, T26)

`make stream` ở chế độ `SCORE_MODE=auto` và `make benchmark` cần mô hình trong `models/registry/v001/` (thư mục này không commit). Có hai cách để có mô hình:

- Chạy `make train` sau `make up`, `make data`: khoảng 2–3 phút (đo trên Mac M2, Docker 8 GB), xong tự thoát. Mặc định Spark chạy 2 nhân (`TRAIN_CORES=2`) vì mỗi nhân mở một tiến trình Python nạp TensorFlow (tới khoảng 1,5 GB), dùng hết nhân thì Docker 8 GB hết RAM (#79); Docker có nhiều RAM hơn thì `make train TRAIN_CORES=4`. Số nhân cũng là số worker của XGBoost: cùng số nhân thì lần chạy nào cũng ra cùng mô hình, đổi số nhân có thể ra mô hình hơi khác.
- Tải thư mục `v001` mà nhóm đã để trên Drive nhóm, chép vào `models/registry/v001/` (bên trong có `feature_cols.json`, `scaler.json`, `threshold.json`, `autoencoder.keras`, `xgb/`).

Số liệu của Hybrid trong báo cáo (T25, T35: threshold 0,8267, PR-AUC test 0,9972) là của `v001` trên Drive. Mô hình tự `make train` với `TRAIN_CORES=2` cho threshold 0,1775, PR-AUC test 0,9996; muốn khớp báo cáo thì dùng `v001` trên Drive.

Đo lại `results/benchmark/benchmark.csv`:

```bash
make up                # Kafka, HDFS, Spark
make data              # tải PaySim vào data/raw
make benchmark         # mặc định 100, 1000, 5000 tx/s, mỗi mức 120 giây, chạy nóng 30 giây (khoảng 7 phút)
```

Benchmark tự tạo topic và thư mục HDFS riêng nên không lẫn vào bảng `fraud.*`. Kết quả ghi vào `results/benchmark/benchmark.csv` (dashboard đọc file này) và `benchmark_detail.json` (có thêm độ trễ tới lúc ghi xong, tốc độ phát thực tế `offered_rate`, số giao dịch mất/trùng). Đổi tham số bằng `ARGS`, ví dụ `make benchmark ARGS="--rates 1000 --duration 60"`.

## Không muốn cài Python/Java trên máy (tùy chọn, Docker)

Image `fraud-spark` đã có pyspark, xgboost, tensorflow và Java, repo được mount ở `/opt/app`. `make train` và `make stream` vốn đã chạy trong container. Chạy test trong container:

```bash
make up
docker compose -f infra/docker-compose.yml exec spark-master sh -c "pip install -q pytest && cd /opt/app && python -m pytest -q"
```

Cách này chậm hơn và cần Docker đang chạy; lint (`ruff`) và hook git vẫn cần `make setup` trên máy.

`make tables` tạo bảng Hive `fraud.*`; chạy lại sau khi streaming ghi dữ liệu mới để đăng ký partition. Derby chỉ cho 1 phiên truy vấn bảng cùng lúc.

`make stream` tự dùng model thật nếu `models/registry/` đã có thư mục `v001`…, chưa có thì dùng điểm giả. Ép một chế độ bằng `make stream SCORE_MODE=dummy` (hoặc `model`); Makefile truyền biến này vào container qua `-e`.

Giao diện:
- HDFS NameNode: http://localhost:9870
- Spark Master: http://localhost:8080
- Spark UI của job đang chạy (`make stream`, `make train`): http://localhost:4040
- Dashboard: http://localhost:8501
