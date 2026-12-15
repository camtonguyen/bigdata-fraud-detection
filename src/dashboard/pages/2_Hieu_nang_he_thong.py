"""T24 (Phúc) — dữ liệu từ T26 (Hoà): Throughput, latency end-to-end theo tốc độ producer."""
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.results import BENCHMARK_PATH, load_benchmark

COLORS = ["#2a78d6", "#eb6834"]  # 2 màu đầu của bảng màu phân loại

st.set_page_config(page_title="Hiệu năng hệ thống – Nhóm 9", layout="wide")
st.title("Hiệu năng hệ thống")
df, sample = load_benchmark()
if sample:
    st.warning(f"Chưa có `{BENCHMARK_PATH.relative_to(BENCHMARK_PATH.parents[2])}` (T26): đang hiển thị "
               "**dữ liệu mẫu** để xem bố cục, không phải kết quả đo thật.")

top = df.iloc[-1]
c1, c2, c3 = st.columns(3)
c1.metric("Throughput cao nhất", f"{df['throughput'].max():,.1f} tx/s")
c2.metric(f"Latency p50 ở {top['rate_tx_per_s']:,.0f} tx/s", f"{top['p50_latency_ms']:,.0f} ms")
c3.metric(f"Latency p95 ở {top['rate_tx_per_s']:,.0f} tx/s", f"{top['p95_latency_ms']:,.0f} ms")
st.caption("Kafka 3 partition cố định. Throughput = tổng numInputRows của query `predictions` chia thời gian đo; "
           "latency = processed_time − timestamp Kafka (data contract mục 2, 5).")


def layout(fig: go.Figure, title: str, ytitle: str) -> go.Figure:
    fig.update_layout(title=title, xaxis_title="Tốc độ producer (tx/s)", yaxis_title=ytitle, height=380,
                      legend={"orientation": "h", "y": 1.12}, margin={"t": 70, "b": 10}, hovermode="x unified")
    fig.update_yaxes(gridcolor="rgba(0,0,0,0.08)", rangemode="tozero")
    fig.update_xaxes(tickvals=df["rate_tx_per_s"])
    return fig


x = df["rate_tx_per_s"]
tp = go.Figure([
    go.Scatter(name="Theo kịp producer", x=x, y=x, mode="lines", line={"color": "#9a9893", "width": 2, "dash": "dash"},
               hovertemplate="%{y:,.0f} tx/s<extra>lý tưởng</extra>"),
    go.Scatter(name="Throughput đo được", x=x, y=df["throughput"], mode="lines+markers",
               line={"color": COLORS[0], "width": 2}, marker={"size": 9},
               hovertemplate="%{y:,.1f} tx/s<extra>đo được</extra>"),
])
lat = go.Figure([
    go.Scatter(name=name, x=x, y=df[col], mode="lines+markers", line={"color": COLORS[i], "width": 2},
               marker={"size": 9}, hovertemplate=f"%{{y:,.0f}} ms<extra>{name}</extra>")
    for i, (col, name) in enumerate([("p50_latency_ms", "p50"), ("p95_latency_ms", "p95")])
])
left, right = st.columns(2)
left.plotly_chart(layout(tp, "Throughput", "giao dịch / giây"), width="stretch")
right.plotly_chart(layout(lat, "Latency end-to-end", "mili giây"), width="stretch")

st.subheader("Bảng số liệu")
st.dataframe(df.rename(columns={"rate_tx_per_s": "Tốc độ producer (tx/s)", "throughput": "Throughput (tx/s)",
                                "p50_latency_ms": "p50 (ms)", "p95_latency_ms": "p95 (ms)"}),
             hide_index=True, width="stretch")
