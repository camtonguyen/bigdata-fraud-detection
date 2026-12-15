"""T24 (Phúc) — dữ liệu từ T25 (Tố). — So sánh LR / RF / XGBoost / Autoencoder / XGBoost+ae_log_error."""
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.results import METRICS_PATH, best_model, load_metrics

# 3 màu đầu của bảng màu phân loại (phân biệt được cả với người mù màu)
COLORS = ["#2a78d6", "#eb6834", "#1baf7a"]

st.set_page_config(page_title="So sánh mô hình – Nhóm 9", layout="wide")
st.title("So sánh mô hình")
df, sample = load_metrics()
if sample:
    st.warning(f"Chưa có `{METRICS_PATH.relative_to(METRICS_PATH.parents[2])}` (T25): đang hiển thị **dữ liệu mẫu** "
               "để xem bố cục, không phải kết quả thật.")

best = best_model(df)
c1, c2, c3 = st.columns(3)
c1.metric("Mô hình tốt nhất (PR-AUC)", best["label"])
c2.metric("PR-AUC", f"{best['pr_auc']:.3f}")
c3.metric("Recall / Precision tại ngưỡng", f"{best['recall']:.2f} / {best['precision']:.2f}")
st.caption("PR-AUC là độ đo chính vì gian lận rất hiếm (≈ 0,13 %): ROC-AUC có thể cao dù cảnh báo sai nhiều. "
           "Tất cả mô hình đánh giá trên cùng tập test (20 % số step cuối).")


def bars(cols: list[tuple[str, str]], title: str) -> go.Figure:
    fig = go.Figure([go.Bar(name=name, x=df["label"], y=df[col], marker_color=COLORS[i],
                            marker_line_width=0, hovertemplate=f"%{{x}}<br>{name}: %{{y:.3f}}<extra></extra>")
                     for i, (col, name) in enumerate(cols)])
    fig.update_layout(title=title, barmode="group", bargap=0.3, bargroupgap=0.08, yaxis_range=[0, 1.05],
                      legend={"orientation": "h", "y": 1.12}, margin={"t": 70, "b": 10}, height=380)
    fig.update_yaxes(gridcolor="rgba(0,0,0,0.08)")
    return fig


left, right = st.columns(2)
left.plotly_chart(bars([("pr_auc", "PR-AUC"), ("roc_auc", "ROC-AUC")], "Không phụ thuộc ngưỡng"),
                  width="stretch")
right.plotly_chart(bars([("precision", "Precision"), ("recall", "Recall"), ("f1", "F1")],
                        "Tại ngưỡng chọn trên validation"), width="stretch")

st.subheader("Bảng số liệu")
cols = ["label", "pr_auc", "roc_auc", "precision", "recall", "f1"]
st.dataframe(df[cols].rename(columns={"label": "Mô hình", "pr_auc": "PR-AUC", "roc_auc": "ROC-AUC",
                                      "precision": "Precision", "recall": "Recall", "f1": "F1"}),
             hide_index=True, width="stretch",
             column_config={c: st.column_config.NumberColumn(format="%.3f")
                            for c in ["PR-AUC", "ROC-AUC", "Precision", "Recall", "F1"]})
st.caption("XGBoost + ae_log_error: XGBoost nhận thêm lỗi tái tạo của Autoencoder (log1p) làm đặc trưng. "
           "Luật isFlaggedFraud là luật cũ của hệ thống, dùng làm đường cơ sở.")
