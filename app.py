"""
app.py — Streamlit Frontend
THÊM MỚI: Dead Letter Queue Monitor trong Admin Area
FIX (v3):
1. [UX] Thêm st.session_state để lưu kết quả phán quyết — không bị mất
         khi user tương tác với các widget khác (Streamlit rerun script mỗi
         lần có interaction).
2. [REFACTOR] Import timeout constants từ config.py thay vì hardcode.
"""
import streamlit as st
import requests
from config import HTTP_REQUEST_TIMEOUT, DLQ_READ_TIMEOUT
st.set_page_config(page_title="Distributed Dispute Management System", layout="centered")
# ---------------------------------------------------------------------------
# SESSION STATE: Giữ kết quả phán quyết qua các lần rerun
# ---------------------------------------------------------------------------
# Streamlit rerun toàn bộ script mỗi khi có interaction (button click, v.v.)
# Nếu không dùng session_state, kết quả biến mất khi user click widget khác.
if "last_result" not in st.session_state:
    st.session_state.last_result = None
if "last_order_code" not in st.session_state:
    st.session_state.last_order_code = None
if "last_error" not in st.session_state:
    st.session_state.last_error = None
# --- SIDEBAR: Role-Based Access ---
st.sidebar.title("🔐 Role-Based Access")
user_role = st.sidebar.selectbox("Chọn vai trò:", ["Customer", "Admin"])
# --- HEADER ---
st.title("⚖️ Thương Vụ Bạc Tỷ: Trọng Tài Khiếu Nại AI")
st.write(f"Đang chạy với quyền: **{user_role}**")
st.write("---")
# --- FORM GỬI KHIẾU NẠI ---
st.subheader("📝 Gửi Yêu Cầu Khiếu Nại Đổi Trả")
order_code = st.text_input(
    "1. Nhập mã đơn hàng:",
    placeholder="Ví dụ: ORD001, ORD002, ORD003...",
)
user_complaint = st.text_area(
    "2. Nhập lý do khiếu nại:",
    placeholder="Ví dụ: Sản phẩm bị rách, giao sai màu, điện thoại bị lỗi...",
)
if st.button("🚀 Kích Hoạt Trọng Tài AI", type="primary"):
    if not order_code.strip() or not user_complaint.strip():
        st.warning("⚠️ Vui lòng điền đầy đủ Mã đơn hàng và Lý do khiếu nại!")
    else:
        gateway_url = "http://127.0.0.1:8000/api/dispute"
        params = {
            "order_id": order_code.strip(),
            "user_complaint": user_complaint.strip(),
        }
        # Reset trạng thái trước khi gửi request mới
        st.session_state.last_result = None
        st.session_state.last_error = None
        with st.spinner(f"🔄 Hệ thống phân tán đang xử lý ca **{order_code}**..."):
            try:
                response = requests.post(
                    gateway_url, params=params, timeout=HTTP_REQUEST_TIMEOUT
                )
                if response.status_code == 200:
                    result = response.json()
                    # Lưu vào session_state để persist qua reruns
                    st.session_state.last_result = result
                    st.session_state.last_order_code = order_code
                    st.session_state.last_error = None
                elif response.status_code == 504:
                    st.session_state.last_error = (
                        "⏳ **Timeout!** Hệ thống quá tải hoặc một Worker Node đã dừng. "
                        "Admin có thể kiểm tra Dead Letter Queue để xem ca lỗi."
                    )
                else:
                    st.session_state.last_error = (
                        f"❌ Lỗi từ Master API (HTTP {response.status_code})\n\n"
                        f"Chi tiết: {response.text[:300]}"
                    )
            except requests.exceptions.Timeout:
                st.session_state.last_error = (
                    f"⏳ **Request Timeout ({HTTP_REQUEST_TIMEOUT}s)!** Master API không phản hồi. "
                    "Kiểm tra master.py đã chạy chưa."
                )
            except requests.exceptions.ConnectionError:
                st.session_state.last_error = (
                    "🧯 **Không thể kết nối tới Master API** (Port 8000). "
                    "Hãy chạy lệnh: `python master.py`"
                )
# ---------------------------------------------------------------------------
# HIỂN THỊ KẾT QUẢ TỪ SESSION STATE (persist qua reruns)
# ---------------------------------------------------------------------------
if st.session_state.last_error:
    st.error(st.session_state.last_error)
if st.session_state.last_result:
    result = st.session_state.last_result
    ai_judgment = result.get("ai_judgment", {})
    decision = ai_judgment.get("decision", "REJECTED")
    reason = ai_judgment.get("reason", "Không có giải thích.")
    st.success(
        f"🎉 Kết quả phán quyết cho ca **{st.session_state.last_order_code}**:"
    )
    if decision == "APPROVED":
        st.balloons()
        st.success(f"### ✅ ĐÃ DUYỆT (APPROVED)\n\n**Lý do:** {reason}")
    else:
        st.error(f"### ❌ TỪ CHỐI (REJECTED)\n\n**Lý do:** {reason}")
    with st.expander("🔍 Xem dữ liệu JSON phản hồi thô"):
        st.json(result)
# --- ADMIN AREA ---
if user_role == "Admin":
    st.write("---")
    st.subheader("⚙️ Vùng Quản Trị (Admin Only)")
    st.info("Đồng bộ trạng thái dữ liệu và kiểm soát các Node phân tán.")
    col1, col2 = st.columns(2)
    with col1:
        if st.button("🔄 Đồng Bộ Toàn Bộ Database"):
            st.success("✅ Lệnh đồng bộ đã phát tới tất cả Worker Nodes qua RabbitMQ Fanout!")
    with col2:
        if st.button("📊 Kiểm Tra Trạng Thái Node"):
            st.info(
                "**Master API:** http://localhost:8000\n\n"
                "**RabbitMQ Dashboard:** http://localhost:15672\n\n"
                "**Elasticsearch:** http://localhost:9200"
            )
    # ── DLQ MONITOR ──────────────────────────────────────────────────────
    st.write("---")
    st.subheader("💀 Dead Letter Queue Monitor")
    st.caption(
        "Các ca khiếu nại bị lỗi hạ tầng (Elasticsearch down, Worker crash) "
        "được giữ lại đây thay vì mất hoàn toàn."
    )
    dlq_col1, dlq_col2 = st.columns([2, 1])
    with dlq_col1:
        dlq_target = st.selectbox("Chọn DLQ cần xem:", ["order_dlq", "policy_dlq"])
    with dlq_col2:
        dlq_limit = st.number_input("Số message:", min_value=1, max_value=50, value=10)
    if st.button("🔍 Kiểm Tra Dead Letter Queue"):
        try:
            dlq_response = requests.get(
                "http://127.0.0.1:8000/api/dlq",
                params={"queue": dlq_target, "limit": int(dlq_limit)},
                timeout=DLQ_READ_TIMEOUT,
            )
            if dlq_response.status_code == 200:
                dlq_data = dlq_response.json()
                count = dlq_data.get("message_count", 0)
                if count == 0:
                    st.success(f"✅ `{dlq_target}` trống — không có ca lỗi nào!")
                else:
                    st.warning(f"⚠️ Tìm thấy **{count}** ca lỗi trong `{dlq_target}`:")
                    for i, msg in enumerate(dlq_data["messages"], 1):
                        with st.expander(f"Ca lỗi #{i} — routing_key: {msg.get('routing_key')}"):
                            st.json(msg)
            else:
                st.error(f"Lỗi API: {dlq_response.text}")
        except requests.exceptions.ConnectionError:
            st.error("🧯 Không kết nối được Master API. Hãy chạy master.py trước.")
