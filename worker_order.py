"""
worker_order.py — Worker tra cứu metadata đơn hàng từ Elasticsearch
THÊM MỚI: basic_nack khi xử lý lỗi nghiêm trọng
─────────────────────────────────────────────────
Khi Elasticsearch hoàn toàn không kết nối được (không phải "không tìm thấy đơn"
mà là lỗi hạ tầng thực sự), dùng basic_nack(requeue=False) thay vì ack.
→ RabbitMQ chuyển message sang order_dlq để giữ lại cho việc debug/retry sau.
Phân biệt 2 loại lỗi:
  - "Không tìm thấy mã đơn" → vẫn ACK bình thường, trả error về Master
    (đây là kết quả hợp lệ, không phải lỗi hệ thống)
  - "Elasticsearch connection error" → NACK, đẩy vào DLQ
    (đây là lỗi hạ tầng, cần giữ lại để retry)
FIX (v3):
1. [RELIABILITY] Thêm retry loop khi khởi động kết nối RabbitMQ — tương tự
                 pattern trong worker_policy.py. Trước đây nếu RabbitMQ chưa
                 sẵn sàng (ví dụ Docker container khởi động chậm), worker
                 crash ngay lập tức mà không thử lại.
2. [REFACTOR] Import constants từ config.py thay vì hardcode.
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
    print(f"\n[Worker Order] 📦 Xử lý ca: {dispute_id} | Mã đơn: {order_id}")
    infrastructure_error = False
    try:
        response = es_client.search(
            index="orders_metadata",
            query={"term": {"order_code": order_id}},
        )
        hits = response["hits"]["hits"]
        if hits:
            es_result = hits[0]["_source"]
            print(f"[Worker Order] ✅ Tìm thấy: {es_result}")
        else:
            # Không tìm thấy đơn → kết quả hợp lệ, không phải lỗi hệ thống
            es_result = {"error": f"Mã đơn hàng '{order_id}' không tồn tại trong hệ thống!"}
            print(f"[Worker Order] ⚠️ Không tìm thấy mã đơn: {order_id}")
    except ESConnectionError as e:
        # Lỗi kết nối ES → lỗi hạ tầng thực sự → cần đẩy vào DLQ
        es_result = {"error": f"Elasticsearch không khả dụng: {str(e)}"}
        infrastructure_error = True
        print(f"[Worker Order] ❌ Lỗi kết nối Elasticsearch: {str(e)}")
    except Exception as e:
        es_result = {"error": f"Lỗi không xác định: {str(e)}"}
        infrastructure_error = True
        print(f"[Worker Order] ❌ Exception: {str(e)}")
    if infrastructure_error:
        # NACK + requeue=False → RabbitMQ chuyển sang order_dlq
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        print("[Worker Order] ⚠️  Message đã chuyển vào Dead Letter Queue (order_dlq).")
        return
    # Trường hợp bình thường (kể cả "không tìm thấy đơn") → ACK + trả về Master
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
    print("[Worker Order] ✓ Đã gửi response về Master.")
def connect_with_retry():
    """
    FIX (v3, mục 1): Retry loop khi khởi động kết nối RabbitMQ.
    Trước đây nếu RabbitMQ chưa sẵn sàng (Docker container khởi động chậm),
    worker crash ngay lập tức. Giờ thử lại WORKER_MAX_RETRIES lần với delay
    WORKER_RETRY_DELAY giữa mỗi lần.
    """
    for attempt in range(1, WORKER_MAX_RETRIES + 1):
        try:
            print(f"[Worker Order] 🔧 Kết nối RabbitMQ (lần {attempt}/{WORKER_MAX_RETRIES})...")
            connection, channel = get_rabbitmq_channel()
            print("[Worker Order] ✅ Kết nối RabbitMQ thành công.")
            return connection, channel
        except Exception as e:
            print(f"[Worker Order] ❌ Lần {attempt} thất bại: {str(e)}")
            if attempt < WORKER_MAX_RETRIES:
                print(f"[Worker Order] ⏳ Thử lại sau {WORKER_RETRY_DELAY}s...")
                time.sleep(WORKER_RETRY_DELAY)
            else:
                raise RuntimeError(
                    f"Không thể kết nối RabbitMQ sau {WORKER_MAX_RETRIES} lần thử."
                ) from e
# Khởi động worker với retry
connection, channel = connect_with_retry()
channel.basic_qos(prefetch_count=1)
channel.basic_consume(
    queue="order_queue",
    on_message_callback=callback,
    auto_ack=False,
)
print("[*] Worker Order (Elasticsearch) đã sẵn sàng. Đang chờ message từ RabbitMQ...")
channel.start_consuming()