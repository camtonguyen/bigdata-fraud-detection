"""T22 (Phúc) — Điểm vào dashboard: `make dashboard` (streamlit run src/dashboard/app.py).

Khai báo trang bằng st.navigation để menu có tên tiếng Việt theo wireframe T21; khi dùng st.navigation,
Streamlit không tự quét thư mục pages/ nữa nên trang nào cũng phải có tên ở đây.
"""
import streamlit as st

st.set_page_config(layout="wide")  # tiêu đề tab lấy theo title của từng st.Page
# Thứ tự menu theo thứ tự trong danh sách này; tiền tố 1_, 2_ trong tên file pages/ không còn tác dụng.
st.navigation([
    st.Page("canh_bao.py", title="Cảnh báo real-time", default=True),
    st.Page("pages/1_So_sanh_mo_hinh.py", title="So sánh mô hình"),
    st.Page("pages/2_Hieu_nang_he_thong.py", title="Hiệu năng hệ thống"),
]).run()
