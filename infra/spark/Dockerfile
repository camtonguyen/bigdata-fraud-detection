# Image Spark cho đồ án: thêm thư viện Python mà job train/stream cần (xgboost, tensorflow, kafka-python).
FROM bitnamilegacy/spark:3.5
RUN pip install --no-cache-dir \
    "xgboost>=2.1,<3" scikit-learn numpy pandas pyarrow tensorflow kafka-python==2.3.2
