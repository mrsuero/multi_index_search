"""Worker tra cứu chính sách đổi trả trực tiếp từ Elasticsearch."""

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


def _lookup_policy(reason: str) -> str:
    normalized_reason = reason.lower()
    category_terms = {
        "electronics": "Electronics",
        "điện tử": "Electronics",
        "clothing": "Clothing",
        "thời trang": "Clothing",
        "lingerie": "Lingerie",
        "đồ lót": "Lingerie",
        "furniture": "Furniture",
        "nội thất": "Furniture",
        "beauty": "Beauty",
        "mỹ phẩm": "Beauty",
    }

    matched_category = None
    for hint, category in category_terms.items():
        if hint in normalized_reason:
            matched_category = category
            break

    if matched_category:
        response = es_client.search(
            index="return_policies",
            query={"term": {"category": matched_category}},
            size=1,
        )
    else:
        response = es_client.search(
            index="return_policies",
            query={"match": {"policy_text": reason}},
            size=1,
        )

    hits = response.get("hits", {}).get("hits", [])
    if not hits:
        return "Không tìm thấy chính sách phù hợp trong hệ thống."
    return hits[0].get("_source", {}).get("policy_text", "Không tìm thấy chính sách phù hợp trong hệ thống.")


def process_policy_request(ch, method, props, body):
    data = json.loads(body.decode())
    reason = data.get("user_complaint") or data.get("reason", "")
    dispute_id = data.get("dispute_id", "unknown")

    print(f"\n[Worker Policy] 🔍 Ca {dispute_id} | Truy vấn luật cho: '{reason}'")

    try:
        policy_text = _lookup_policy(reason)
        print(f"[Worker Policy] 📜 Kết quả: {policy_text[:120]}...")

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
        print("[Worker Policy] ✓ Đã gửi response về Master.")

    except Exception as e:
        print(f"[Worker Policy] ❌ Lỗi nghiêm trọng khi query: {str(e)}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        print("[Worker Policy] ⚠️  Message đã được chuyển vào Dead Letter Queue (policy_dlq).")


def start_worker():
    connection, channel = get_rabbitmq_channel()
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(
        queue="policy_queue",
        on_message_callback=process_policy_request,
        auto_ack=False,
    )
    print(f"[*] Worker Policy (Elasticsearch direct lookup) sẵn sàng trên [{RABBITMQ_HOST}]...")
    channel.start_consuming()


if __name__ == "__main__":
    start_worker()