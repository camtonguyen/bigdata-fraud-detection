# Cấu hình riêng từng người (PY=, JAVA_HOME=...), không commit: xem Makefile.local.example
-include Makefile.local

# tensorflow chỉ có cho Python 3.10-3.12: tự chọn bản có sẵn trên máy; ghi đè bằng `make setup PY=...`
PY ?= $(firstword $(foreach v,3.12 3.11 3.10,$(shell command -v python$(v))))
# Dùng công cụ trong .venv (nếu có) cho test, lint, produce, dashboard mà không cần activate
BIN = $(if $(wildcard .venv/bin/python),.venv/bin/)

COMPOSE = docker compose -f infra/docker-compose.yml
# Job chạy trong container nên Kafka là kafka:29092 (localhost:9092 chỉ dùng được từ máy host)
# exec không kế thừa biến của shell: SCORE_MODE (auto|model|dummy) phải truyền qua -e, vd `make stream SCORE_MODE=dummy`
SCORE_MODE ?= auto
SPARK_SUBMIT = $(COMPOSE) exec -u root -e PYTHONPATH=/opt/app -e KAFKA_BOOTSTRAP=kafka:29092 -e SCORE_MODE=$(SCORE_MODE) \
	spark-master spark-submit \
	--conf spark.executorEnv.PYTHONPATH=/opt/app --conf spark.jars.ivy=/tmp/.ivy2 \
	--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0

.PHONY: up down data topics tables train stream produce dashboard test e2e lint issues setup setup-hooks

up:            ## Khởi động hạ tầng
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

data:          ## Tải PaySim, đưa lên HDFS, chuyển sang Parquet (transactions_raw)
	bash scripts/download_data.sh
	bash scripts/init_hdfs.sh
	$(COMPOSE) exec -u root -e PYTHONPATH=/opt/app spark-master spark-submit \
		--conf spark.executorEnv.PYTHONPATH=/opt/app /opt/app/src/ingestion/load_to_hive.py

topics:        ## Tạo topic Kafka
	bash scripts/create_topics.sh

tables:        ## Tạo bảng Hive (external, Parquet trên HDFS)
	$(COMPOSE) exec -u root -e PYTHONPATH=/opt/app spark-master spark-sql -f /opt/app/sql/hive/01_create_tables.sql \
		--conf spark.hadoop.javax.jdo.option.ConnectionURL='jdbc:derby:;databaseName=/opt/app/metastore_db;create=true' \
		--conf spark.sql.warehouse.dir=hdfs://namenode:9000/user/hive/warehouse --conf spark.jars.ivy=/tmp/.ivy2

# Mỗi nhân chạy một tiến trình Python nạp TensorFlow (tới ~1,5 GB): dùng hết nhân sẽ hết RAM khi Docker có 8 GB
TRAIN_CORES ?= 2
train:         ## Huấn luyện offline; máy nhiều RAM: make train TRAIN_CORES=4
	$(SPARK_SUBMIT) --master 'local[$(TRAIN_CORES)]' /opt/app/src/models/train.py

stream:        ## Chạy job streaming
	$(SPARK_SUBMIT) /opt/app/src/streaming/fraud_stream.py

produce:       ## Phát giao dịch vào Kafka
	$(BIN)python -m src.producer.paysim_producer --rate 200

.PHONY: benchmark
benchmark:     ## Đo throughput/latency (T26), mặc định 100 1000 5000 tx/s, 120 giây mỗi mức; đổi bằng ARGS="--rates ... --duration ..."
	$(SPARK_SUBMIT) /opt/app/src/streaming/benchmark.py $(ARGS)

dashboard:
	$(BIN)python -m streamlit run src/dashboard/app.py  # python -m: thêm thư mục repo vào sys.path để import được src.*

test:
	$(BIN)pytest -q

e2e:           ## Kiểm thử end-to-end: cần make up, make topics và make stream đang chạy
	E2E=1 $(BIN)python -m pytest -q -s tests/test_e2e.py

lint:
	$(BIN)ruff check src tests

issues:        ## Tạo GitHub issue từ .github/tasks.csv (cần gh CLI)
	bash scripts/create_issues.sh

setup:           ## Tạo .venv (Python 3.10-3.12), cài requirements, kiểm tra môi trường, bật git hook
	@[ -n "$(PY)" ] || { echo "Không thấy Python 3.10-3.12 (tensorflow chưa hỗ trợ 3.13+). Cài: brew install python@3.12, hoặc make setup PY=/đường/dẫn/python"; exit 1; }
	$(PY) -m venv .venv && .venv/bin/pip install -q -r requirements.txt
	@.venv/bin/python -c "import tensorflow, xgboost" 2>&1 | tail -1 | grep . && echo "^ Lỗi import. macOS thiếu OpenMP: brew install libomp" || true
	@java -version >/dev/null 2>&1 || echo "Cảnh báo: chưa có Java 11 (cần cho Spark/pytest): brew install openjdk@11 rồi đặt JAVA_HOME"
	$(MAKE) setup-hooks

setup-hooks:     ## Bật git hook lint/test trước commit/push
	git config core.hooksPath .githooks
