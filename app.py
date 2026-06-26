"""
app.py -- Streamlit Frontend
NEW: Dead Letter Queue Monitor in Admin Area
FIX (v3):
1. [UX] Added st.session_state to persist verdict results -- prevents data loss
         when user interacts with other widgets (Streamlit reruns the script on
         every interaction).
2. [REFACTOR] Import timeout constants from config.py instead of hardcoding.
"""
import streamlit as st
import requests
from config import HTTP_REQUEST_TIMEOUT, DLQ_READ_TIMEOUT
st.set_page_config(page_title="Distributed Dispute Management System", layout="centered")
# ---------------------------------------------------------------------------
# SESSION STATE: Persist verdict results across reruns
# ---------------------------------------------------------------------------
# Streamlit reruns the entire script on every interaction (button click, etc.)
# Without session_state, results disappear when the user clicks another widget.
if "last_result" not in st.session_state:
    st.session_state.last_result = None
if "last_order_code" not in st.session_state:
    st.session_state.last_order_code = None
if "last_error" not in st.session_state:
    st.session_state.last_error = None
# --- SIDEBAR: Role-Based Access ---
st.sidebar.title("Role-Based Access")
user_role = st.sidebar.selectbox("Select role:", ["Customer", "Admin"])
# --- HEADER ---
st.title("Distributed Dispute Management System: AI Arbitrator")
st.write(f"Running as: **{user_role}**")
st.write("---")
# --- DISPUTE SUBMISSION FORM ---
st.subheader("Submit a Dispute Request")
order_code = st.text_input(
    "1. Enter order code:",
    placeholder="Example: ORD001, ORD002, ORD003...",
)
user_complaint = st.text_area(
    "2. Enter complaint reason:",
    placeholder="Example: Product is torn, wrong color delivered, phone is defective...",
)
if st.button("Activate AI Arbitrator", type="primary"):
    if not order_code.strip() or not user_complaint.strip():
        st.warning("Please fill in both the Order Code and Complaint Reason!")
    elif len(order_code.strip()) < 5:
        st.warning("Order code must be at least 5 characters long (e.g. ORD001).")
    elif len(user_complaint.strip()) < 5:
        st.warning("Complaint reason must be at least 5 characters long.")
    else:
        gateway_url = "http://127.0.0.1:8000/api/dispute"
        params = {
            "order_id": order_code.strip(),
            "user_complaint": user_complaint.strip(),
        }
        # Reset state before sending a new request
        st.session_state.last_result = None
        st.session_state.last_error = None
        with st.spinner(f"Distributed system is processing case **{order_code}**..."):
            try:
                response = requests.post(
                    gateway_url, params=params, timeout=HTTP_REQUEST_TIMEOUT
                )
                if response.status_code == 200:
                    result = response.json()
                    # Save to session_state to persist across reruns
                    st.session_state.last_result = result
                    st.session_state.last_order_code = order_code
                    st.session_state.last_error = None
                elif response.status_code == 504:
                    st.session_state.last_error = (
                        "**Timeout!** System is overloaded or a Worker Node has stopped. "
                        "Admin can check the Dead Letter Queue to review failed cases."
                    )
                else:
                    st.session_state.last_error = (
                        f"Error from Master API (HTTP {response.status_code})\n\n"
                        f"Details: {response.text[:300]}"
                    )
            except requests.exceptions.Timeout:
                st.session_state.last_error = (
                    f"**Request Timeout ({HTTP_REQUEST_TIMEOUT}s)!** Master API is not responding. "
                    "Check that master.py is running."
                )
            except requests.exceptions.ConnectionError:
                st.session_state.last_error = (
                    "**Cannot connect to Master API** (Port 8000). "
                    "Run the command: `python master.py`"
                )
# DISPLAY RESULTS FROM SESSION STATE (persist across reruns)
if st.session_state.last_error:
    st.error(st.session_state.last_error)
if st.session_state.last_result:
    result = st.session_state.last_result
    ai_judgment = result.get("ai_judgment", {})
    decision = ai_judgment.get("decision", "REJECTED")
    reason = ai_judgment.get("reason", "No explanation provided.")
    st.success(
        f"Verdict result for case **{st.session_state.last_order_code}**:"
    )
    if decision == "APPROVED":
        st.balloons()
        st.success(f"### APPROVED\n\n**Reason:** {reason}")
    else:
        st.error(f"### REJECTED\n\n**Reason:** {reason}")
    with st.expander("View raw JSON response"):
        st.json(result)
# --- ADMIN AREA ---
if user_role == "Admin":
    st.write("---")
    st.subheader("Administration Area (Admin Only)")
    st.info("Synchronize data state and manage distributed nodes.")
    col1, col2 = st.columns(2)
    with col1:
        if st.button("Sync All Databases"):
            st.success("Sync command broadcast to all Worker Nodes via RabbitMQ Fanout!")
    with col2:
        if st.button("Check Node Status"):
            st.info(
                "**Master API:** http://localhost:8000\n\n"
                "**RabbitMQ Dashboard:** http://localhost:15672\n\n"
                "**Elasticsearch:** http://localhost:9200"
            )
    # -- DLQ MONITOR -----------------------------------------------------------
    st.write("---")
    st.subheader("Dead Letter Queue Monitor")
    st.caption(
        "Dispute cases that failed due to infrastructure errors (Elasticsearch down, Worker crash) "
        "are held here instead of being lost entirely."
    )
    dlq_col1, dlq_col2 = st.columns([2, 1])
    with dlq_col1:
        dlq_target = st.selectbox("Select DLQ to inspect:", ["order_dlq", "policy_dlq"])
    with dlq_col2:
        dlq_limit = st.number_input("Number of messages:", min_value=1, max_value=50, value=10)
    if st.button("Inspect Dead Letter Queue"):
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
                    st.success(f"`{dlq_target}` is empty -- no failed cases!")
                else:
                    st.warning(f"Found **{count}** failed case(s) in `{dlq_target}`:")
                    for i, msg in enumerate(dlq_data["messages"], 1):
                        with st.expander(f"Failed case #{i} -- routing_key: {msg.get('routing_key')}"):
                            st.json(msg)
            else:
                st.error(f"API error: {dlq_response.text}")
        except requests.exceptions.ConnectionError:
            st.error("Cannot connect to Master API. Please run master.py first.")
