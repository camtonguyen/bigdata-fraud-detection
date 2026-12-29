# Image Spark cho đồ án: thêm thư viện Python mà job train/stream cần (xgboost, tensorflow, kafka-python).
# numpy<2.6: numpy 2.6.0 làm import tensorflow lỗi nên make stream/train không chạy.
# tensorflow ghim bản đã dùng để huấn luyện và chạy v001, tránh build lại ra bản khác.
FROM bitnamilegacy/spark:3.5
RUN pip install --no-cache-dir \
    "xgboost>=2.1,<3" scikit-learn "numpy<2.6" pandas pyarrow tensorflow==2.21.0 kafka-python==2.3.2
