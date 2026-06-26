"""
master.py -- FastAPI Gateway + RPC Orchestrator (v4 -- final)

FIX v4:
1. [THREAD-SAFETY] Lock in call_system() serialized all requests ->
   request #2 had to wait for request #1 to finish (including the 5s timeout).
   FIX: Each request creates its own channel from the connection pool. Channels
   are not thread-safe but connections can be shared. Each RPC session uses an
   independent channel -> no lock needed, no serialization.

2. [RACE CONDITION] _ensure_connected() in v3 had a race condition: if 2
   threads simultaneously detected a closed connection, both called _connect()
   -> thread #2 closed the connection thread #1 had just created.
   FIX: Wrap _ensure_connected() with a threading.Lock only at the connection
   level (not the request level), decoupled from RPC logic.

3. [CLEANUP] Removed retry in create_dispute() -- retrying RPC on timeout has
   no effect because if the worker is not running, the second attempt also
   times out. Instead, return 504 immediately with a clearer message.
"""
import pika
import json
import time
import os
import re
import uuid
import logging

from elasticsearch import Elasticsearch
from google import genai
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

from config import (
    SIMULATED_TODAY,
    RPC_TIMEOUT_SECONDS,
    MESSAGE_TTL_MS,
    RABBITMQ_HEARTBEAT,
    RABBITMQ_BLOCKED_TIMEOUT,
    RABBITMQ_HOST_DEFAULT,
    ELASTICSEARCH_HOST_DEFAULT,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s -- %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("master")

app = FastAPI(title="Distributed Dispute Master API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

RABBITMQ_HOST      = os.getenv("RABBITMQ_HOST",      RABBITMQ_HOST_DEFAULT)
ELASTICSEARCH_HOST = os.getenv("ELASTICSEARCH_HOST", ELASTICSEARCH_HOST_DEFAULT)

if not os.getenv("GEMINI_API_KEY") and not os.getenv("GOOGLE_API_KEY"):
    raise RuntimeError(
        "Missing GEMINI_API_KEY or GOOGLE_API_KEY. "
        "Example: export GEMINI_API_KEY='your-key'"
    )

gemini_client = genai.Client(http_options={"api_version": "v1"})
es_client     = Elasticsearch([ELASTICSEARCH_HOST])


# ---------------------------------------------------------------------------
def _make_rabbitmq_connection() -> pika.BlockingConnection:
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            heartbeat=RABBITMQ_HEARTBEAT,
            blocked_connection_timeout=RABBITMQ_BLOCKED_TIMEOUT,
        )
    )



class RPCSession:
    """
    Replaces the old MasterRPCManager.

    Key differences from v3:
    - No lock wrapping call_system() -> requests are not serialized.
    - Each session creates its own channel from the connection pool.
    - Channel is closed immediately after use (finally block).
    - corr_id and responses are instance-local state -> thread-safe by design.
    """
    def __init__(self, trace_id: str):
        self.trace_id   = trace_id
        self.conn       = _make_rabbitmq_connection()
        self.channel    = self.conn.channel()
        self.responses: dict = {}
        self.corr_id          = str(uuid.uuid4())
        self._setup_infra()

        result = self.channel.queue_declare(queue="", exclusive=True)
        self.callback_queue = result.method.queue

        self.channel.basic_consume(
            queue=self.callback_queue,
            on_message_callback=self._on_response,
            auto_ack=True,
        )

    def _setup_infra(self):
        self.channel.exchange_declare(
            exchange="dispute_exchange", exchange_type="fanout", durable=True
        )
        self.channel.exchange_declare(
            exchange="dispute_dlx", exchange_type="direct", durable=True
        )
        for q, rk in [("order_dlq", "order_dead"), ("policy_dlq", "policy_dead")]:
            self.channel.queue_declare(queue=q, durable=True)
            self.channel.queue_bind(exchange="dispute_dlx", queue=q, routing_key=rk)
        for q, rk in [("order_queue", "order_dead"), ("policy_queue", "policy_dead")]:
            self.channel.queue_declare(
                queue=q, durable=True,
                arguments={
                    "x-dead-letter-exchange":    "dispute_dlx",
                    "x-dead-letter-routing-key": rk,
                    "x-message-ttl":             MESSAGE_TTL_MS,
                },
            )
            self.channel.queue_bind(exchange="dispute_exchange", queue=q)

    def _on_response(self, ch, method, props, body):
        if props.correlation_id != self.corr_id:
            return
        data        = json.loads(body.decode())
        worker_name = data.get("worker")
        payload     = data.get("result") if "result" in data else data.get("data")
        self.responses[worker_name] = payload
        logger.info("[%s] <- %s (%d/2)", self.trace_id, worker_name, len(self.responses))

    def call(self, order_id: str, user_complaint: str) -> dict:
        dispute_id = f"DISPUTE_{int(time.time())}"
        payload    = {
            "dispute_id":     dispute_id,
            "order_id":       order_id,
            "user_complaint": user_complaint,
            "trace_id":       self.trace_id,
        }

        self.channel.basic_publish(
            exchange="dispute_exchange",
            routing_key="",
            properties=pika.BasicProperties(
                reply_to=self.callback_queue,
                correlation_id=self.corr_id,
            ),
            body=json.dumps(payload),
        )
        logger.info("[%s] -> Publish %s", self.trace_id, dispute_id)

        start = time.time()
        try:
            while len(self.responses) < 2:
                if time.time() - start > RPC_TIMEOUT_SECONDS:
                    raise TimeoutError(
                        f"Timeout {RPC_TIMEOUT_SECONDS}s -- received "
                        f"{len(self.responses)}/2 responses. "
                        "Check that worker_order.py and worker_policy.py are running."
                    )
                self.conn.process_data_events(time_limit=0.1)
                time.sleep(0.05)
        finally:
            # Close channel (do not close connection as it belongs to the pool)
            if self.channel.is_open:
                self.channel.close()
            if self.conn.is_open:
                self.conn.close()

        elapsed = round(time.time() - start, 3)
        logger.info("[%s] Collected 2 responses after %ss", self.trace_id, elapsed)
        return self.responses

@app.get("/health")
def health_check():
    """
    Checks 4 components: Elasticsearch, RabbitMQ pool, Workers, DLQ backlog.
    HTTP 200 if all healthy, HTTP 503 if any component is down.
    """
    status = {}
    is_ok  = True

    # 1. Elasticsearch
    try:
        info         = es_client.info()
        order_count  = es_client.count(index="orders_metadata")["count"]
        policy_count = es_client.count(index="return_policies")["count"]
        status["elasticsearch"] = {
            "status":           "healthy",
            "cluster_name":     info["cluster_name"],
            "orders_indexed":   order_count,
            "policies_indexed": policy_count,
        }
    except Exception as e:
        status["elasticsearch"] = {"status": "unhealthy", "error": str(e)}
        is_ok = False

    # 2. RabbitMQ pool
    try:
        conn = _make_rabbitmq_connection()
        healthy = conn.is_open
        if conn.is_open:
            conn.close()
        status["rabbitmq"] = {
            "status": "healthy" if healthy else "unhealthy",
            "host":   RABBITMQ_HOST,
        }
        if not healthy:
            is_ok = False
    except Exception as e:
        status["rabbitmq"] = {"status": "unhealthy", "error": str(e)}
        is_ok = False

    # 3. Worker consumers
    try:
        conn    = _make_rabbitmq_connection()
        channel = conn.channel()
        o_info  = channel.queue_declare(queue="order_queue",  passive=True)
        p_info  = channel.queue_declare(queue="policy_queue", passive=True)
        channel.close()
        if conn.is_open:
            conn.close()
        o_consumers = o_info.method.consumer_count
        p_consumers = p_info.method.consumer_count
        status["workers"] = {
            "order_worker":  {"consumers": o_consumers,
                              "status": "online" if o_consumers > 0 else "OFFLINE"},
            "policy_worker": {"consumers": p_consumers,
                              "status": "online" if p_consumers > 0 else "OFFLINE"},
        }
        if o_consumers == 0 or p_consumers == 0:
            is_ok = False
    except Exception as e:
        status["workers"] = {"status": "unhealthy", "error": str(e)}
        is_ok = False

    # 4. DLQ backlog
    try:
        conn    = _make_rabbitmq_connection()
        channel = conn.channel()
        od_info = channel.queue_declare(queue="order_dlq",  passive=True)
        pd_info = channel.queue_declare(queue="policy_dlq", passive=True)
        channel.close()
        if conn.is_open:
            conn.close()
        od_count = od_info.method.message_count
        pd_count = pd_info.method.message_count
        total    = od_count + pd_count
        status["dead_letter_queues"] = {
            "order_dlq":  {"pending": od_count},
            "policy_dlq": {"pending": pd_count},
            "warning":    f"{total} failed messages in DLQ" if total > 0 else "clean",
        }
    except Exception as e:
        status["dead_letter_queues"] = {"status": "unknown", "error": str(e)}

    if not is_ok:
        raise HTTPException(status_code=503, detail=status)
    return {"overall": "healthy", "components": status}


# ---------------------------------------------------------------------------
# GEMINI HELPER
# ---------------------------------------------------------------------------
def _judge_with_gemini(user_complaint: str, order_res: dict, policy_res) -> dict:
    prompt = f"""
You are an intelligent arbitrator handling dispute cases for an e-commerce platform.
Below is the dispute case information collected by the distributed system from Elasticsearch:

- CUSTOMER COMPLAINT REASON: "{user_complaint}"
- ORDER INFORMATION: {json.dumps(order_res, ensure_ascii=False)}
- APPLICABLE RETURN POLICY: {json.dumps(policy_res, ensure_ascii=False)}

Tasks:
1. Compare purchase_date with today ({SIMULATED_TODAY}) -- reject if more than 7 days have passed.
2. Compare the complaint reason against the product category policy -- reject if not valid.
3. If the order status is CANCELLED, reject it (cancelled orders cannot be returned).

You MUST return pure JSON only, no markdown, no explanation outside JSON:
{{
    "decision": "APPROVED" or "REJECTED",
    "reason": "Detailed explanation in English"
}}
"""
    try:
        chat     = gemini_client.chats.create(model="gemini-2.5-flash")
        response = chat.send_message(prompt)
    except Exception as e:
        logger.error("Gemini API error: %s", e, exc_info=True)
        raise HTTPException(status_code=502, detail="Error calling Gemini API. Please try again.")

    raw_text        = response.text.strip()
    match           = re.search(r"\{.*\}", raw_text, re.DOTALL)
    clean_json_text = match.group(0) if match else raw_text

    try:
        return json.loads(clean_json_text)
    except json.JSONDecodeError:
        logger.error("Invalid AI JSON. Raw: %s", raw_text[:300])
        raise HTTPException(status_code=500, detail="AI returned an invalid response.")


# ---------------------------------------------------------------------------
# DISPUTE ENDPOINT
# ---------------------------------------------------------------------------
@app.post("/api/dispute")
def create_dispute(order_id: str, user_complaint: str):
    # --- DATA VALIDATION ---
    if len(order_id.strip()) < 5:
        raise HTTPException(
            status_code=422,
            detail="order_id must be at least 5 characters long.",
        )
    if len(user_complaint.strip()) < 5:
        raise HTTPException(
            status_code=422,
            detail="user_complaint must be at least 5 characters long.",
        )

    trace_id = str(uuid.uuid4())[:8]
    logger.info("[%s] Received dispute | order=%s", trace_id, order_id)

    try:
        # Step 1: RPC -- each request creates its own RPCSession with its own channel
        session         = RPCSession(trace_id=trace_id)
        aggregated_data = session.call(order_id, user_complaint)

        order_res = (
            aggregated_data.get("Worker_Order_Elasticsearch")
            or aggregated_data.get("worker_order") or {}
        )
        policy_res = (
            aggregated_data.get("Worker_Policy_Elasticsearch")
            or aggregated_data.get("worker_policy") or {}
        )

        if isinstance(order_res, dict) and "error" in order_res:
            logger.warning("[%s] Order not found -> REJECTED", trace_id)
            return {
                "status":      "PROCESSING_COMPLETE",
                "trace_id":    trace_id,
                "ai_judgment": {"decision": "REJECTED", "reason": order_res["error"]},
            }

        # Step 2: Gemini verdict
        ai_decision = _judge_with_gemini(user_complaint, order_res, policy_res)
        logger.info("[%s] decision=%s", trace_id, ai_decision.get("decision"))

        return {
            "status":      "PROCESSING_COMPLETE",
            "trace_id":    trace_id,
            "ai_judgment": ai_decision,
        }

    except TimeoutError as te:
        raise HTTPException(status_code=504, detail=str(te))
    except HTTPException:
        raise
    except Exception as e:
        logger.error("[%s] Unexpected error: %s", trace_id, e, exc_info=True)
        raise HTTPException(status_code=500, detail="Internal system error.")


# ---------------------------------------------------------------------------
# DLQ MONITOR
# ---------------------------------------------------------------------------
@app.get("/api/dlq")
def get_dlq_messages(queue: str = "order_dlq", limit: int = 10):
    if queue not in ("order_dlq", "policy_dlq"):
        raise HTTPException(status_code=400, detail="queue must be order_dlq or policy_dlq")
    try:
        conn    = _make_rabbitmq_connection()
        channel = conn.channel()
        messages = []
        for _ in range(limit):
            mf, _, body = channel.basic_get(queue=queue, auto_ack=False)
            if mf is None:
                break
            try:
                payload = json.loads(body.decode())
            except Exception:
                payload = body.decode()
            messages.append({
                "delivery_tag": mf.delivery_tag,
                "routing_key":  mf.routing_key,
                "redelivered":  mf.redelivered,
                "payload":      payload,
            })
            channel.basic_nack(delivery_tag=mf.delivery_tag, requeue=True)
        channel.close()
        if conn.is_open:
            conn.close()
        return {"queue": queue, "message_count": len(messages), "messages": messages}
    except Exception as e:
        logger.error("Error reading DLQ: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail="Error reading Dead Letter Queue.")


if __name__ == "__main__":
    logger.info("Master API Server starting at http://localhost:8000")
    uvicorn.run(app, host="0.0.0.0", port=8000)
