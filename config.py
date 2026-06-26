"""
config.py -- Central RabbitMQ infrastructure configuration
NEW: Dead Letter Queue (DLQ) pattern
─────────────────────────────────────────
Old problem: When a worker crashed or timed out, messages were dropped entirely --
             there was no way to know which dispute cases had been lost.
DLQ solution:
  - Each main queue (order_queue, policy_queue) is declared with 2 extra arguments:
      x-dead-letter-exchange  : the exchange that receives "dead" messages
      x-message-ttl           : maximum message lifetime (10 seconds) -- expires -> dead
  - An additional 'direct' exchange named 'dispute_dlx' and 2 corresponding DLQ queues
    are created.
  - When a message expires (TTL) or is rejected (basic_nack), RabbitMQ automatically
    routes it to the DLX -> into the DLQ -> available for monitoring or later retry.
Flow:
  dispute_exchange (fanout)
       |-> order_queue  --[timeout/nack]--> dispute_dlx --> order_dlq
       `-> policy_queue --[timeout/nack]--> dispute_dlx --> policy_dlq
NEW v2: Centralize SIMULATED_TODAY
─────────────────────────────────────────
Old problem: SIMULATED_TODAY was hardcoded separately in both master.py and setup_db.py
             which could cause inconsistency if one place was updated but the other was not.
Solution: Define it once here; other modules import and share it.
NEW v3: Centralize Timeout & Infrastructure Constants
─────────────────────────────────────────────────────────────
Old problem: Timeout values (RPC 5s, TTL 10s, HTTP 15s) were hardcoded across
             master.py, config.py, app.py -- prone to inconsistency when changed.
Solution: Centralize all constants here; other modules import from this file.
"""
import pika
import os
# ---------------------------------------------------------------------------
# SIMULATED DATE SHARED ACROSS THE ENTIRE SYSTEM
# ---------------------------------------------------------------------------
# Format: "YYYY-MM-DD" string -- used directly in master.py prompts
# and parsed into a datetime in setup_db.py to compute purchase_date.
SIMULATED_TODAY = "2026-06-23"
# ---------------------------------------------------------------------------
# CENTRALIZED TIMEOUT & INFRASTRUCTURE CONSTANTS
# ---------------------------------------------------------------------------
# All timeouts and infrastructure config are centralized here to avoid inconsistency.
# Other modules (master.py, app.py, worker_*.py) import from here.
RPC_TIMEOUT_SECONDS = 5           # Master waits to collect 2 responses from workers
MESSAGE_TTL_MS = 10_000           # Message TTL in queue (ms) before entering DLQ
HTTP_REQUEST_TIMEOUT = 15         # Streamlit -> Master HTTP request timeout (seconds)
DLQ_READ_TIMEOUT = 10             # Timeout for reading DLQ endpoint from Streamlit (seconds)
RABBITMQ_HEARTBEAT = 600          # RabbitMQ connection heartbeat interval (seconds)
RABBITMQ_BLOCKED_TIMEOUT = 300    # Blocked connection timeout (seconds)
RABBITMQ_HOST_DEFAULT = "localhost"
ELASTICSEARCH_HOST_DEFAULT = "http://localhost:9200"
WORKER_MAX_RETRIES = 5            # Number of connection retry attempts for workers on startup
WORKER_RETRY_DELAY = 3            # Delay between retry attempts (seconds)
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
    # -- 1. MAIN EXCHANGE (Fanout) ---------------------------------------------
    channel.exchange_declare(
        exchange="dispute_exchange",
        exchange_type="fanout",
        durable=True,
    )
    # -- 2. DEAD LETTER EXCHANGE (Direct) --------------------------------------
    # Direct exchange: uses routing_key to classify DLQ (order vs policy)
    channel.exchange_declare(
        exchange="dispute_dlx",
        exchange_type="direct",
        durable=True,
    )
    # -- 3. DEAD LETTER QUEUES -------------------------------------------------
    # Queue holding "dead" messages from order_queue
    channel.queue_declare(queue="order_dlq", durable=True)
    # Queue holding "dead" messages from policy_queue
    channel.queue_declare(queue="policy_dlq", durable=True)
    # Bind DLQs to DLX with corresponding routing keys
    channel.queue_bind(exchange="dispute_dlx", queue="order_dlq",  routing_key="order_dead")
    channel.queue_bind(exchange="dispute_dlx", queue="policy_dlq", routing_key="policy_dead")
    # -- 4. MAIN QUEUES (with DLX attached) ------------------------------------
    # x-dead-letter-exchange: when a message "dies" -> route to this exchange
    # x-dead-letter-routing-key: routing_key used when transferring to DLX
    # x-message-ttl: uses MESSAGE_TTL_MS constant instead of hardcoding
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
    # Bind main queues to the fanout exchange
    channel.queue_bind(exchange="dispute_exchange", queue="order_queue")
    channel.queue_bind(exchange="dispute_exchange", queue="policy_queue")
    return connection, channel
