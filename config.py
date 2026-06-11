"""
config.py — Cấu hình hạ tầng RabbitMQ trung tâm
THÊM MỚI: Dead Letter Queue (DLQ) pattern
─────────────────────────────────────────
Vấn đề cũ: Khi worker crash hoặc timeout, message bị drop hoàn toàn — không
            có cách nào biết ca khiếu nại nào đã bị mất.
Giải pháp DLQ:
  - Mỗi queue chính (order_queue, policy_queue) được gắn thêm 2 tham số:
      x-dead-letter-exchange  : tên exchange sẽ nhận message "chết"
      x-message-ttl           : thời gian sống tối đa (10 giây) — hết hạn → chết
  - Tạo thêm 1 exchange kiểu 'direct' tên 'dispute_dlx' và 2 queue DLQ tương ứng
  - Khi message hết TTL hoặc bị reject (basic_nack), RabbitMQ tự động
    chuyển sang DLX → vào DLQ → có thể monitor hoặc retry sau
Luồng:
  dispute_exchange (fanout)
       ├─→ order_queue  ──[timeout/nack]──→ dispute_dlx ──→ order_dlq
       └─→ policy_queue ──[timeout/nack]──→ dispute_dlx ──→ policy_dlq
THÊM MỚI v2: Centralize SIMULATED_TODAY
─────────────────────────────────────────
Vấn đề cũ: SIMULATED_TODAY bị hardcode riêng lẻ ở cả master.py và setup_db.py
            → dễ gây inconsistency nếu một nơi sửa mà nơi kia quên sửa.
Giải pháp: Định nghĩa 1 lần duy nhất tại đây, các module khác import dùng chung.
THÊM MỚI v3: Centralize Timeout & Infrastructure Constants
─────────────────────────────────────────────────────────────
Vấn đề cũ: Timeout values (RPC 5s, TTL 10s, HTTP 15s) bị hardcode rải rác
            ở master.py, config.py, app.py → dễ inconsistent khi sửa.
Giải pháp: Tập trung tất cả constants tại đây, các module import dùng chung.
"""
import pika
import os
# ---------------------------------------------------------------------------
# MỐC THỜI GIAN GIẢ LẬP DÙNG CHUNG TOÀN HỆ THỐNG
# ---------------------------------------------------------------------------
# Định dạng chuỗi "YYYY-MM-DD" — dùng trực tiếp trong prompt của master.py
# và được parse thành datetime trong setup_db.py để tính purchase_date.
SIMULATED_TODAY = "2026-06-08"
# ---------------------------------------------------------------------------
# CENTRALIZED TIMEOUT & INFRASTRUCTURE CONSTANTS
# ---------------------------------------------------------------------------
# Tất cả timeout và config hạ tầng tập trung tại đây để tránh inconsistency.
# Các module khác (master.py, app.py, worker_*.py) import từ đây.
RPC_TIMEOUT_SECONDS = 5           # Master chờ gom đủ 2 response từ workers
MESSAGE_TTL_MS = 10_000           # TTL message trong queue (ms) trước khi vào DLQ
HTTP_REQUEST_TIMEOUT = 15         # Streamlit → Master HTTP request timeout (seconds)
DLQ_READ_TIMEOUT = 10             # Timeout đọc DLQ endpoint từ Streamlit (seconds)
RABBITMQ_HEARTBEAT = 600          # RabbitMQ connection heartbeat interval (seconds)
RABBITMQ_BLOCKED_TIMEOUT = 300    # Blocked connection timeout (seconds)
RABBITMQ_HOST_DEFAULT = "localhost"
ELASTICSEARCH_HOST_DEFAULT = "http://localhost:9200"
WORKER_MAX_RETRIES = 5            # Số lần retry kết nối cho workers khi khởi động
WORKER_RETRY_DELAY = 3            # Delay giữa các lần retry (seconds)
def get_rabbitmq_channel():
    rabbitmq_host = os.getenv("RABBITMQ_HOST", RABBITMQ_HOST_DEFAULT)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=rabbitmq_host,
            heartbeat=RABBITMQ_HEARTBEAT,
            blocked_connection_timeout=RABBITMQ_BLOCKED_TIMEOUT,
        )
    )
    channel = connection.channel()
    # ── 1. MAIN EXCHANGE (Fanout) ──────────────────────────────────────────
    channel.exchange_declare(
        exchange="dispute_exchange",
        exchange_type="fanout",
        durable=True,
    )
    # ── 2. DEAD LETTER EXCHANGE (Direct) ──────────────────────────────────
    # Direct exchange: dùng routing_key để phân loại DLQ (order vs policy)
    channel.exchange_declare(
        exchange="dispute_dlx",
        exchange_type="direct",
        durable=True,
    )
    # ── 3. DEAD LETTER QUEUES ─────────────────────────────────────────────
    # Queue chứa message "chết" từ order_queue
    channel.queue_declare(queue="order_dlq", durable=True)
    # Queue chứa message "chết" từ policy_queue
    channel.queue_declare(queue="policy_dlq", durable=True)
    # Bind DLQ vào DLX với routing_key tương ứng
    channel.queue_bind(exchange="dispute_dlx", queue="order_dlq",  routing_key="order_dead")
    channel.queue_bind(exchange="dispute_dlx", queue="policy_dlq", routing_key="policy_dead")
    # ── 4. MAIN QUEUES (có gắn DLX) ───────────────────────────────────────
    # x-dead-letter-exchange: khi message "chết" → chuyển sang exchange này
    # x-dead-letter-routing-key: routing_key dùng khi chuyển sang DLX
    # x-message-ttl: sử dụng constant MESSAGE_TTL_MS thay vì hardcode
    channel.queue_declare(
        queue="order_queue",
        durable=True,
        arguments={
            "x-dead-letter-exchange":    "dispute_dlx",
            "x-dead-letter-routing-key": "order_dead",
            "x-message-ttl":             MESSAGE_TTL_MS,
        },
    )
    channel.queue_declare(
        queue="policy_queue",
        durable=True,
        arguments={
            "x-dead-letter-exchange":    "dispute_dlx",
            "x-dead-letter-routing-key": "policy_dead",
            "x-message-ttl":             MESSAGE_TTL_MS,
        },
    )
    # Bind main queues vào fanout exchange
    channel.queue_bind(exchange="dispute_exchange", queue="order_queue")
    channel.queue_bind(exchange="dispute_exchange", queue="policy_queue")
    return connection, channel
