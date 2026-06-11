"""
setup_db.py — Khởi tạo Elasticsearch indices và nạp dữ liệu mẫu
FIX (v1): Không có thay đổi logic lớn, nhưng chuẩn hóa lại error handling
          và thêm verify sau khi ingest để chắc chắn data đã vào đúng.
FIX (v2):
1. [REFACTOR] SIMULATED_TODAY import từ config.py thay vì hardcode riêng
              → đồng bộ tuyệt đối với mốc thời gian dùng trong prompt của
              master.py.
2. [DATA] Mở rộng return_policies lên 5 categories (thêm "Beauty") với
          policy_text dài và chi tiết hơn.
3. [DATA] Thêm ORD006 (category Beauty) để có thể test ca khiếu nại liên
          quan đến policy mới.
FIX (v3):
4. [SAFETY] Thêm kiểm tra biến môi trường APP_ENV — nếu đang chạy trên
            production thì yêu cầu xác nhận trước khi xóa toàn bộ data.
            Tránh trường hợp chạy nhầm script trên production gây mất dữ liệu.
"""
from elasticsearch import Elasticsearch
from datetime import datetime, timedelta
import warnings
import sys
import os
from config import SIMULATED_TODAY as SIMULATED_TODAY_STR
warnings.filterwarnings("ignore")
ELASTICSEARCH_HOST = os.getenv("ELASTICSEARCH_HOST", "http://localhost:9200")
es = Elasticsearch([ELASTICSEARCH_HOST])
# Mốc thời gian giả lập cho toàn bộ hệ thống — đồng bộ với prompt trong master.py
# FIX (v2): parse từ chuỗi định nghĩa trong config.py, không hardcode lại.
SIMULATED_TODAY = datetime.strptime(SIMULATED_TODAY_STR, "%Y-%m-%d")
def setup_indices():
    print("--- Giai đoạn 1: Khởi tạo Chỉ mục Phân tán ---")
    orders_mapping = {
        "properties": {
            "order_code":    {"type": "keyword"},
            "purchase_date": {"type": "date"},
            "status":        {"type": "keyword"},
            "shop_name":     {"type": "text"},
            "category":      {"type": "keyword"},
        }
    }
    policies_mapping = {
        "properties": {
            "category":    {"type": "keyword"},
            "policy_text": {"type": "text"},
        }
    }
    for index_name in ["orders_metadata", "return_policies"]:
        es.indices.delete(index=index_name, ignore_unavailable=True)
        print(f" [✓] Đã xóa index cũ: {index_name}")
    es.indices.create(index="orders_metadata", mappings=orders_mapping)
    es.indices.create(index="return_policies", mappings=policies_mapping)
    print("✅ Hoàn thành Giai đoạn 1\n")
def ingest_data():
    print("--- Giai đoạn 2: Ingest Dữ liệu Mẫu ---")
    today = SIMULATED_TODAY
    sample_orders = [
        {
            "order_code": "ORD001",
            "purchase_date": (today - timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%S"),
            "status": "DELIVERED",
            "shop_name": "Tech Store",
            "category": "Electronics",
        },
        {
            "order_code": "ORD002",
            "purchase_date": (today - timedelta(days=15)).strftime("%Y-%m-%dT%H:%M:%S"),
            "status": "DELIVERED",
            "shop_name": "Fashion Hub",
            "category": "Clothing",
        },
        {
            "order_code": "ORD003",
            "purchase_date": (today - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S"),
            "status": "DELIVERED",
            "shop_name": "Secret Wear",
            "category": "Lingerie",
        },
        {
            "order_code": "ORD004",
            "purchase_date": (today - timedelta(days=5)).strftime("%Y-%m-%dT%H:%M:%S"),
            "status": "RETURN_REQUESTED",
            "shop_name": "Home Goods",
            "category": "Furniture",
        },
        {
            "order_code": "ORD005",
            "purchase_date": today.strftime("%Y-%m-%dT%H:%M:%S"),
            "status": "CANCELLED",
            "shop_name": "Tech Store",
            "category": "Electronics",
        },
        # FIX (v2, mục 3): Thêm đơn hàng ngành Beauty để test policy mới
        {
            "order_code": "ORD006",
            "purchase_date": (today - timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%S"),
            "status": "DELIVERED",
            "shop_name": "Beauty World",
            "category": "Beauty",
        },
    ]
    sample_policies = [
        {
            "category": "Electronics",
            "policy_text": (
                "Quy định sàn: Chấp nhận trả hàng hoàn tiền trong vòng 7 ngày kể từ ngày giao hàng thành công. "
                "Yêu cầu sản phẩm còn nguyên seal, chưa bóc hộp, bao bì không rách nát. "
                "Nếu sản phẩm gặp lỗi kỹ thuật do nhà sản xuất, không chạy được, màn hình bị lỗi hiển thị, "
                "hoặc pin không sạc được, khách hàng được hỗ trợ đổi mới hoặc hoàn tiền."
            ),
        },
        {
            "category": "Clothing",
            "policy_text": (
                "Quy định sàn: Sản phẩm thời trang được đổi trả trong vòng 7 ngày. "
                "Yêu cầu sản phẩm còn nguyên mác, chưa qua giặt là, không có mùi lạ hoặc dấu hiệu đã qua sử dụng. "
                "Trường hợp giao sai size, sai màu, hoặc chất liệu không đúng như mô tả trên trang sản phẩm, "
                "khách hàng được đổi sản phẩm khác miễn phí vận chuyển."
            ),
        },
        {
            "category": "Lingerie",
            "policy_text": (
                "Quy định sàn: Tuyệt đối không chấp nhận đổi trả hoặc hoàn tiền đối với các sản phẩm thuộc "
                "ngành hàng Đồ lót (Lingerie) vì lý do an toàn vệ sinh và sức khỏe người tiêu dùng, "
                "ngoại trừ trường hợp sản phẩm bị lỗi sản xuất nghiêm trọng và còn nguyên tem niêm phong."
            ),
        },
        {
            "category": "Furniture",
            "policy_text": (
                "Quy định sàn: Hàng nội thất được hỗ trợ đổi trả trong vòng 7 ngày nếu lỗi do nhà sản xuất, "
                "ví dụ như gãy chân bàn, hỏng bản lề, hoặc bề mặt gỗ bị nứt khi nhận hàng. "
                "Khách hàng chịu chi phí vận chuyển ngược lại nếu đổi ý không liên quan đến lỗi sản phẩm."
            ),
        },
        {
            "category": "Beauty",
            "policy_text": (
                "Quy định sàn: Sản phẩm mỹ phẩm, chăm sóc da và trang điểm KHÔNG được đổi trả sau khi đã mở "
                "nắp hoặc bóc seal vì lý do vệ sinh, trừ trường hợp sản phẩm bị lỗi từ nhà sản xuất "
                "như rò rỉ, biến chất, hoặc sai hạn sử dụng in trên bao bì. "
                "Nếu sản phẩm gây kích ứng da hoặc có mùi lạ bất thường ngay khi mở hộp, "
                "khách hàng cần cung cấp hình ảnh trong vòng 24 giờ để được xem xét hoàn tiền."
            ),
        },
    ]
    for order in sample_orders:
        es.index(index="orders_metadata", id=order["order_code"], document=order)
    for policy in sample_policies:
        es.index(index="return_policies", id=policy["category"], document=policy)
    # Ép flush để data có hiệu lực tìm kiếm ngay lập tức (không đợi 1-giây refresh cycle)
    es.indices.refresh(index="orders_metadata")
    es.indices.refresh(index="return_policies")
    print(
        f"✅ Hoàn thành Giai đoạn 2: {len(sample_orders)} đơn hàng + "
        f"{len(sample_policies)} chính sách đã nạp vào Elasticsearch!\n"
    )
def sample_worker_search(order_code: str):
    print(f"--- [TEST] Giả lập quy trình quét cho ca {order_code} ---")
    order_result = es.search(
        index="orders_metadata",
        query={"term": {"order_code": order_code}},
    )
    if order_result["hits"]["total"]["value"] > 0:
        order_data = order_result["hits"]["hits"][0]["_source"]
        print(f"📦 Tìm thấy: [{order_data['category']}] tại [{order_data['shop_name']}]")
        policy_result = es.search(
            index="return_policies",
            query={"term": {"category": order_data["category"]}},
        )
        if policy_result["hits"]["total"]["value"] > 0:
            policy_text = policy_result["hits"]["hits"][0]["_source"]["policy_text"]
            print(f"📜 Luật áp dụng: {policy_text}\n")
    else:
        print(f"❌ Không tìm thấy mã đơn: {order_code}\n")
if __name__ == "__main__":
    # ── FIX (v3, mục 4): Production Safety Check ─────────────────────────
    # Nếu APP_ENV=production, yêu cầu xác nhận trước khi xóa toàn bộ data.
    # Mặc định APP_ENV=development → chạy bình thường không cần xác nhận.
    app_env = os.getenv("APP_ENV", "development").lower()
    if app_env == "production":
        print("⚠️  CẢNH BÁO: Bạn đang chạy setup_db.py trên môi trường PRODUCTION!")
        print("   Script này sẽ XÓA TOÀN BỘ dữ liệu hiện tại và tạo lại từ đầu.")
        confirm = input("   Nhập 'yes' để tiếp tục, bất kỳ phím nào khác để hủy: ")
        if confirm.strip().lower() != "yes":
            print("❌ Đã hủy. Không thay đổi gì.")
            sys.exit(0)
    setup_indices()
    ingest_data()
    sample_worker_search("ORD003")
    sample_worker_search("ORD002")
    sample_worker_search("ORD006")