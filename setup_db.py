"""
setup_db.py -- Initialize Elasticsearch indices and load sample data
FIX (v1): No major logic changes, but standardized error handling
          and added post-ingest verification to confirm data was correctly inserted.
FIX (v2):
1. [REFACTOR] SIMULATED_TODAY imported from config.py instead of hardcoded
              -> perfectly synchronized with the date used in master.py prompts.
2. [DATA] Expanded return_policies to 5 categories (added "Beauty") with
          longer and more detailed policy_text.
3. [DATA] Added ORD006 (Beauty category) for testing complaints related to the new policy.
FIX (v3):
4. [SAFETY] Added APP_ENV environment variable check -- if running in production,
            requires confirmation before deleting all data.
            Prevents accidentally running the script in production and losing data.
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
SIMULATED_TODAY = datetime.strptime(SIMULATED_TODAY_STR, "%Y-%m-%d")
def setup_indices():
    print("--- Phase 1: Initialize Distributed Indices ---")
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
        print(f" [ok] Deleted old index: {index_name}")
    es.indices.create(index="orders_metadata", mappings=orders_mapping)
    es.indices.create(index="return_policies", mappings=policies_mapping)
    print("Phase 1 complete\n")
def ingest_data():
    print("--- Phase 2: Ingest Sample Data ---")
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
                "Platform policy: Returns and refunds accepted within 7 days of successful delivery. "
                "Product must be unopened, original seal intact, packaging undamaged. "
                "If the product has a manufacturer defect, does not power on, has display issues, "
                "or the battery does not charge, the customer is entitled to a replacement or refund."
            ),
        },
        {
            "category": "Clothing",
            "policy_text": (
                "Platform policy: Fashion products may be returned within 7 days. "
                "Product must still have tags attached, unwashed, no unusual odor or signs of use. "
                "If the wrong size, wrong color, or incorrect material was delivered as described on the product page, "
                "the customer is entitled to a free exchange including shipping."
            ),
        },
        {
            "category": "Lingerie",
            "policy_text": (
                "Platform policy: Returns and refunds are strictly not accepted for products in the "
                "Lingerie category for hygiene and consumer health reasons, "
                "except in cases of serious manufacturing defects with the original seal still intact."
            ),
        },
        {
            "category": "Furniture",
            "policy_text": (
                "Platform policy: Furniture supports returns within 7 days for manufacturer defects, "
                "such as broken legs, damaged hinges, or cracked wood surfaces upon receipt. "
                "The customer bears return shipping costs if the return is not due to a product defect."
            ),
        },
        {
            "category": "Beauty",
            "policy_text": (
                "Platform policy: Cosmetics, skincare and makeup products CANNOT be returned after the "
                "seal has been broken or the cap opened for hygiene reasons, unless the product has a "
                "manufacturer defect such as leaking, discoloration, or incorrect expiry date printed on the packaging. "
                "If the product causes skin irritation or has an unusual odor immediately upon opening, "
                "the customer must provide photos within 24 hours for a refund review."
            ),
        },
    ]
    for order in sample_orders:
        es.index(index="orders_metadata", id=order["order_code"], document=order)
    for policy in sample_policies:
        es.index(index="return_policies", id=policy["category"], document=policy)
    # Force flush so data is immediately searchable (no need to wait for the 1-second refresh cycle)
    es.indices.refresh(index="orders_metadata")
    es.indices.refresh(index="return_policies")
    print(
        f"Phase 2 complete: {len(sample_orders)} orders + "
        f"{len(sample_policies)} policies loaded into Elasticsearch!\n"
    )
def sample_worker_search(order_code: str):
    print(f"--- [TEST] Simulating scan for case {order_code} ---")
    order_result = es.search(
        index="orders_metadata",
        query={"term": {"order_code": order_code}},
    )
    if order_result["hits"]["total"]["value"] > 0:
        order_data = order_result["hits"]["hits"][0]["_source"]
        print(f"Found: [{order_data['category']}] at [{order_data['shop_name']}]")
        policy_result = es.search(
            index="return_policies",
            query={"term": {"category": order_data["category"]}},
        )
        if policy_result["hits"]["total"]["value"] > 0:
            policy_text = policy_result["hits"]["hits"][0]["_source"]["policy_text"]
            print(f"Applicable policy: {policy_text}\n")
    else:
        print(f"Order code not found: {order_code}\n")
if __name__ == "__main__":
    app_env = os.getenv("APP_ENV", "development").lower()
    if app_env == "production":
        print("WARNING: You are running setup_db.py in a PRODUCTION environment!")
        print("   This script will DELETE ALL current data and recreate it from scratch.")
        confirm = input("   Type 'yes' to continue, any other key to cancel: ")
        if confirm.strip().lower() != "yes":
            print("Cancelled. No changes made.")
            sys.exit(0)
    setup_indices()
    ingest_data()
    sample_worker_search("ORD003")
    sample_worker_search("ORD002")
    sample_worker_search("ORD006")
