"""T22 (Phúc; wireframe T21 & review UI: Vy) — Dashboard cảnh báo gian lận thời gian thực.

Đọc topic fraud-alerts (data contract mục 2), tự làm mới mỗi 2 giây. Không kết nối được Kafka, hoặc đặt
DASHBOARD_SOURCE=demo, thì dùng cảnh báo giả cùng định dạng để xem giao diện trước khi streaming chạy.
"""
import json
import os
import random

import plotly.graph_objects as go
import streamlit as st

from src.common.config import KAFKA_BOOTSTRAP, TOPIC_ALERTS
from src.dashboard.alerts import fake_alert, kpis, per_minute, to_frame

MAX_ALERTS = 1000  # giữ trong phiên, đủ cho bảng và biểu đồ theo phút
SOURCE = os.getenv("DASHBOARD_SOURCE", "auto")  # auto | kafka | demo

st.set_page_config(page_title="Fraud Monitor – Nhóm 9", layout="wide")
st.title("Giám sát gian lận giao dịch thời gian thực")


@st.cache_resource(show_spinner="Đang kết nối Kafka…")
def consumer():
    from kafka import KafkaConsumer
    return KafkaConsumer(TOPIC_ALERTS, bootstrap_servers=KAFKA_BOOTSTRAP, group_id=None,
                         auto_offset_reset="latest", value_deserializer=lambda v: json.loads(v.decode()))


def pick_source() -> str:
    """Chọn nguồn một lần mỗi phiên: auto thử Kafka trước, lỗi thì chuyển sang dữ liệu giả."""
    if SOURCE == "demo":
        return "demo"
    from kafka.errors import KafkaError
    try:
        consumer()
        return "kafka"
    except (KafkaError, ValueError, OSError) as e:  # NoBrokersAvailable, sai địa chỉ…
        if SOURCE == "kafka":
            st.error(f"Không kết nối được Kafka ở {KAFKA_BOOTSTRAP}: {e}")
            st.stop()
        st.session_state.kafka_error = f"{type(e).__name__}: {e}"
        return "demo"


if "source" not in st.session_state:
    st.session_state.update(source=pick_source(), alerts=[], rng=random.Random(9), step=1)


def fetch() -> list[dict]:
    if st.session_state.source == "kafka":
        records = consumer().poll(timeout_ms=500, max_records=500)
        return [r.value for batch in records.values() for r in batch]
    rng = st.session_state.rng
    st.session_state.step = min(st.session_state.step + rng.randint(0, 1), 743)
    return [fake_alert(rng, step=st.session_state.step) for _ in range(rng.randint(0, 4))]


with st.sidebar:
    if st.session_state.source == "kafka":
        st.success(f"Nguồn: Kafka `{TOPIC_ALERTS}` ở `{KAFKA_BOOTSTRAP}`")
    else:
        st.warning("Nguồn: **dữ liệu giả** theo data contract (chưa có Kafka/streaming)")
        if err := st.session_state.get("kafka_error"):
            st.caption(f"Lỗi kết nối Kafka: {err}")
    st.toggle("Tạm dừng cập nhật", key="paused")
    if st.button("Xoá cảnh báo trong phiên"):
        st.session_state.alerts = []
    st.caption("Tự làm mới mỗi 2 giây; chỉ hiện cảnh báo đến sau khi mở trang.")


@st.fragment(run_every="2s")
def live() -> None:
    if not st.session_state.paused:
        st.session_state.alerts = (st.session_state.alerts + fetch())[-MAX_ALERTS:]
    df = to_frame(st.session_state.alerts)
    k = kpis(df)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Cảnh báo (phiên)", f"{k['count']:,}")
    c2.metric("Tổng tiền nghi gian lận", f"{k['amount']:,.0f}")
    c3.metric("Điểm hybrid trung bình", "–" if k["mean_score"] is None else f"{k['mean_score']:.2f}")
    c4.metric("Cảnh báo đúng (nhãn PaySim)", "–" if k["precision"] is None else f"{k['precision']:.0%}",
              help="Tỷ lệ cảnh báo có isFraud = 1: chỉ đo được vì PaySim có nhãn, hệ thống thật không có.")

    m = per_minute(df)
    fig = go.Figure(go.Bar(x=m["minute"], y=m["alerts"], marker_color="#2a78d6", marker_line_width=0,
                           hovertemplate="%{x|%H:%M} UTC<br>%{y} cảnh báo<extra></extra>"))
    fig.update_layout(title="Số cảnh báo theo phút", height=260, margin={"t": 50, "b": 10},
                      xaxis_title="processed_time (UTC)", xaxis_tickformat="%H:%M", bargap=0.15)
    fig.update_yaxes(gridcolor="rgba(0,0,0,0.08)", rangemode="tozero")
    st.plotly_chart(fig, width="stretch")

    st.subheader("Cảnh báo mới nhất")
    latest = df.sort_values("processed_time", ascending=False).head(50)
    st.dataframe(
        latest[["processed_time", "type", "amount", "nameOrig", "nameDest", "hybrid_score", "ae_score", "isFraud",
                "tx_id"]],
        hide_index=True, width="stretch",
        column_config={
            "processed_time": st.column_config.DatetimeColumn("Thời điểm chấm điểm", format="HH:mm:ss"),
            "type": "Loại", "nameOrig": "TK gửi", "nameDest": "TK nhận",
            "amount": st.column_config.NumberColumn("Số tiền", format="%,.0f"),
            "hybrid_score": st.column_config.ProgressColumn("Điểm hybrid", min_value=0.0, max_value=1.0,
                                                            format="%.2f"),
            "ae_score": st.column_config.NumberColumn("ae_score", format="%.2f"),
            "isFraud": st.column_config.CheckboxColumn("Gian lận thật"),
            "tx_id": "tx_id",
        })


live()
