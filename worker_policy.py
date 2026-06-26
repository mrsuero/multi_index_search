"""Worker that looks up return policies directly from Elasticsearch."""

import json
import os

import pika
from elasticsearch import Elasticsearch

from config import (
    ELASTICSEARCH_HOST_DEFAULT,
    RABBITMQ_HOST_DEFAULT,
    get_rabbitmq_channel,
)


RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", RABBITMQ_HOST_DEFAULT)
ELASTICSEARCH_HOST = os.getenv("ELASTICSEARCH_HOST", ELASTICSEARCH_HOST_DEFAULT)

es_client = Elasticsearch([ELASTICSEARCH_HOST])


def _get_order_category(order_id: str) -> str | None:
    """Look up the product category for an order from orders_metadata index."""
    if not order_id:
        return None
    try:
        response = es_client.search(
            index="orders_metadata",
            query={"term": {"order_code": order_id}},
            size=1,
        )
        hits = response.get("hits", {}).get("hits", [])
        if hits:
            return hits[0]["_source"].get("category")
    except Exception:
        pass
    return None


def _lookup_policy(order_id: str, reason: str) -> str:
    # Step 1: get the exact category from the order record
    category = _get_order_category(order_id)

    # Step 2: if category found, do exact match on return_policies
    if category:
        response = es_client.search(
            index="return_policies",
            query={"term": {"category": category}},
            size=1,
        )
    else:
        # Fallback: full-text search on policy_text using the complaint reason
        response = es_client.search(
            index="return_policies",
            query={"match": {"policy_text": reason}},
            size=1,
        )

    hits = response.get("hits", {}).get("hits", [])
    if not hits:
        return "No matching policy found in the system."
    return hits[0].get("_source", {}).get("policy_text", "No matching policy found in the system.")


def process_policy_request(ch, method, props, body):
    data = json.loads(body.decode())
    reason = data.get("user_complaint") or data.get("reason", "")
    order_id = data.get("order_id", "")
    dispute_id = data.get("dispute_id", "unknown")

    print(f"\n[Worker Policy] Case {dispute_id} | order={order_id} | Looking up policy for: '{reason}'")

    try:
        policy_text = _lookup_policy(order_id, reason)
        print(f"[Worker Policy] Result: {policy_text[:120]}...")

        result = {
            "worker": "Worker_Policy_Elasticsearch",
            "result": policy_text,
        }

        ch.basic_publish(
            exchange="",
            routing_key=props.reply_to,
            properties=pika.BasicProperties(correlation_id=props.correlation_id),
            body=json.dumps(result, ensure_ascii=False),
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)
        print("[Worker Policy] Response sent to Master.")

    except Exception as e:
        print(f"[Worker Policy] Critical error during query: {str(e)}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        print("[Worker Policy] Message routed to Dead Letter Queue (policy_dlq).")


def start_worker():
    connection, channel = get_rabbitmq_channel()
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue="policy_queue",
        on_message_callback=process_policy_request,
        auto_ack=False,
    )
    print(f"[*] Worker Policy (Elasticsearch direct lookup) ready on [{RABBITMQ_HOST}]...")
    channel.start_consuming()


if __name__ == "__main__":
    start_worker()
