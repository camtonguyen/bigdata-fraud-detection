| Mô hình | PR-AUC | ROC-AUC | Precision | Recall | F1 |
|---|---|---|---|---|---|
| Luật isFlaggedFraud | 0.0369 | 0.5024 | 1.0000 | 0.0048 | 0.0096 |
| LR | 0.9950 | 0.9974 | 0.9969 | 0.9867 | 0.9918 |
| RF | 0.9999 | 1.0000 | 0.9982 | 1.0000 | 0.9991 |
| XGBoost | 0.9993 | 1.0000 | 0.9838 | 0.9933 | 0.9886 |
| Autoencoder | 0.9975 | 0.9999 | 0.9901 | 0.9704 | 0.9802 |
| XGBoost + ae_log_error | 0.9972 | 0.9999 | 0.9946 | 1.0000 | 0.9973 |

Tập test: step >= 595, 51286 giao dịch TRANSFER/CASH_OUT, tỷ lệ gian lận 0.0323 (cũng là PR-AUC của mô hình đoán ngẫu nhiên).
Nguồn dữ liệu: PS_20174392719_1491204439457_log.csv. Autoencoder và Hybrid: registry v001. Seed 42 (baseline, XGBoost, Autoencoder).
Luật isFlaggedFraud chỉ có điểm 0/1: PR-AUC của luật là Average Precision = Precision × Recall + (1 − Recall) × tỷ lệ gian lận (tính cả ngưỡng 0).
PR-AUC của các mô hình còn lại là `areaUnderPR` của Spark (nội suy tuyến tính), nên không so trực tiếp với dòng luật.
