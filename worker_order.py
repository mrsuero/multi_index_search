"""
worker_order.py -- Worker that looks up order metadata from Elasticsearch
NEW: basic_nack on critical errors
─────────────────────────────────────────────────
When Elasticsearch is completely unreachable (not "order not found" but a real
infrastructure failure), use basic_nack(requeue=False) instead of ack.
-> RabbitMQ routes the message to order_dlq to preserve it for debugging/retry.
Two types of errors are distinguished:
  - "Order code not found" -> still ACK normally, return error to Master
    (this is a valid result, not a system error)
  - "Elasticsearch connection error" -> NACK, push to DLQ
    (this is an infrastructure failure that needs to be preserved for retry)
FIX (v3):
1. [RELIABILITY] Added retry loop on startup for RabbitMQ connection -- similar
                 pattern to worker_policy.py. Previously, if RabbitMQ was not
                 ready (e.g. Docker container starting slowly), the worker
                 crashed immediately without retrying.
2. [REFACTOR] Import constants from config.py instead of hardcoding.
"""
import pika
import json
import time
import os
from elasticsearch import Elasticsearch, ConnectionError as ESConnectionError
from config import get_rabbitmq_channel, WORKER_MAX_RETRIES, WORKER_RETRY_DELAY, ELASTICSEARCH_HOST_DEFAULT
ELASTICSEARCH_HOST = os.getenv("ELASTICSEARCH_HOST", ELASTICSEARCH_HOST_DEFAULT)
es_client = Elasticsearch([ELASTICSEARCH_HOST])
def callback(ch, method, properties, body):
    data       = json.loads(body.decode())
    dispute_id = data.get("dispute_id")
    order_id   = data.get("order_id")
    print(f"\n[Worker Order] Processing case: {dispute_id} | Order code: {order_id}")
    infrastructure_error = False
    try:
        response = es_client.search(
            index="orders_metadata",
            query={"term": {"order_code": order_id}},
        )
        hits = response["hits"]["hits"]
        if hits:
            es_result = hits[0]["_source"]
            print(f"[Worker Order] Found: {es_result}")
        else:
            # Order not found -> valid result, not a system error
            es_result = {"error": f"Order code '{order_id}' does not exist in the system!"}
            print(f"[Worker Order] Order code not found: {order_id}")
    except ESConnectionError as e:
        # ES connection error -> real infrastructure failure -> push to DLQ
        es_result = {"error": f"Elasticsearch unavailable: {str(e)}"}
        infrastructure_error = True
        print(f"[Worker Order] Elasticsearch connection error: {str(e)}")
    except Exception as e:
        es_result = {"error": f"Unknown error: {str(e)}"}
        infrastructure_error = True
        print(f"[Worker Order] Exception: {str(e)}")
    if infrastructure_error:
        # NACK + requeue=False -> RabbitMQ routes to order_dlq
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        print("[Worker Order] Message routed to Dead Letter Queue (order_dlq).")
        return
    
    response_payload = {
        "dispute_id": dispute_id,
        "worker":     "Worker_Order_Elasticsearch",
        "result":     es_result,
    }
    ch.basic_publish(
        exchange="",
        routing_key=properties.reply_to,
        properties=pika.BasicProperties(correlation_id=properties.correlation_id),
        body=json.dumps(response_payload, ensure_ascii=False),
    )
    ch.basic_ack(delivery_tag=method.delivery_tag)
    print("[Worker Order] Response sent to Master.")
def connect_with_retry():
    """
    FIX (v3, point 1): Retry loop for RabbitMQ connection on startup.
    Previously, if RabbitMQ was not ready (Docker container starting slowly),
    the worker crashed immediately. Now it retries WORKER_MAX_RETRIES times
    with WORKER_RETRY_DELAY seconds between each attempt.
    """
    for attempt in range(1, WORKER_MAX_RETRIES + 1):
        try:
            print(f"[Worker Order] Connecting to RabbitMQ (attempt {attempt}/{WORKER_MAX_RETRIES})...")
            connection, channel = get_rabbitmq_channel()
            print("[Worker Order] RabbitMQ connection successful.")
            return connection, channel
        except Exception as e:
            print(f"[Worker Order] Attempt {attempt} failed: {str(e)}")
            if attempt < WORKER_MAX_RETRIES:
                print(f"[Worker Order] Retrying in {WORKER_RETRY_DELAY}s...")
                time.sleep(WORKER_RETRY_DELAY)
            else:
                raise RuntimeError(
                    f"Could not connect to RabbitMQ after {WORKER_MAX_RETRIES} attempts."
                ) from e

connection, channel = connect_with_retry()
channel.basic_qos(prefetch_count=1)
channel.basic_consume(
    queue="order_queue",
    on_message_callback=callback,
    auto_ack=False,
)
print("[*] Worker Order (Elasticsearch) is ready. Waiting for messages from RabbitMQ...")
channel.start_consuming()
