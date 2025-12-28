import json
import uuid
import random
import time
import boto3
from datetime import datetime, timezone

REGION = "us-east-1"
FIREHOSE_STREAM_NAME = "megazone-clickstream-firehose"

MIN_DELAY_SECONDS = 0.3
MAX_DELAY_SECONDS = 3.0

firehose = boto3.client("firehose", region_name=REGION)

EVENT_TYPES = [
    "page_view",
    "product_view",
    "add_to_cart",
    "checkout_start",
    "purchase"
]

PAGES = [
    "/",
    "/search",
    "/product",
    "/cart",
    "/checkout"
]

PRODUCTS = [
    {"id": "sku-10001", "category": "electronics", "brand": "sony", "name": "Noise Cancelling Headphones"},
    {"id": "sku-10002", "category": "electronics", "brand": "apple", "name": "iPhone 15"},
    {"id": "sku-10003", "category": "electronics", "brand": "samsung", "name": "Galaxy S24"},
    {"id": "sku-10004", "category": "electronics", "brand": "lg", "name": "4K OLED TV"},
    {"id": "sku-10005", "category": "electronics", "brand": "bose", "name": "Bluetooth Speaker"},
    {"id": "sku-20001", "category": "audio", "brand": "sony", "name": "Wireless Earbuds"},
    {"id": "sku-20002", "category": "audio", "brand": "jbl", "name": "Portable Speaker"},
    {"id": "sku-20003", "category": "audio", "brand": "sennheiser", "name": "Studio Headphones"},
    {"id": "sku-30001", "category": "accessories", "brand": "anker", "name": "USB-C Charger"},
    {"id": "sku-30002", "category": "accessories", "brand": "belkin", "name": "Wireless Charging Pad"},
    {"id": "sku-30003", "category": "accessories", "brand": "logitech", "name": "Wireless Mouse"},
    {"id": "sku-30004", "category": "accessories", "brand": "logitech", "name": "Mechanical Keyboard"},
    {"id": "sku-40001", "category": "wearables", "brand": "apple", "name": "Apple Watch"},
    {"id": "sku-40002", "category": "wearables", "brand": "samsung", "name": "Galaxy Watch"},
    {"id": "sku-40003", "category": "wearables", "brand": "fitbit", "name": "Fitness Tracker"},
    {"id": "sku-50001", "category": "computing", "brand": "dell", "name": "XPS Laptop"},
    {"id": "sku-50002", "category": "computing", "brand": "hp", "name": "Ultrabook Laptop"},
    {"id": "sku-50003", "category": "computing", "brand": "lenovo", "name": "ThinkPad Laptop"},
]

def generate_price(category):
    if category == "electronics":
        return round(random.uniform(199.99, 1999.99), 2)
    if category == "computing":
        return round(random.uniform(799.99, 2499.99), 2)
    if category == "wearables":
        return round(random.uniform(99.99, 599.99), 2)
    if category == "audio":
        return round(random.uniform(49.99, 399.99), 2)
    return round(random.uniform(19.99, 199.99), 2)


def generate_event():
    product = random.choice(PRODUCTS)
    event_type = random.choice(EVENT_TYPES)

    return {
        "event_id": f"evt-{uuid.uuid4()}",
        "event_type": event_type,
        "event_time": datetime.now(timezone.utc).isoformat(),

        "user": {
            "user_id": f"u-{random.randint(100000, 999999)}",
            "session_id": f"sess-{uuid.uuid4().hex[:8]}",
            "is_logged_in": random.choice([True, False])
        },

        "page": {
            "url": random.choice(PAGES),
            "referrer": random.choice(PAGES + [None])
        },

        "product": {
            "product_id": product["id"],
            "name": product["name"],
            "category": product["category"],
            "brand": product["brand"],
            "price": generate_price(product["category"]),
            "currency": "USD"
        },

        "device": {
            "device_type": random.choice(["mobile", "desktop"]),
            "os": random.choice(["iOS", "Android", "Windows", "macOS"]),
            "browser": random.choice(["Chrome", "Safari", "Firefox"]),
            "user_agent": "Mozilla/5.0"
        },

        "geo": {
            "country": "US",
            "region": random.choice(["CA", "NY", "TX"]),
            "city": random.choice(["San Francisco", "New York", "Austin"])
        },

        "network": {
            "ip_address": f"203.0.113.{random.randint(1, 254)}"
        }
    }


def send_event(event):
    firehose.put_record(
        DeliveryStreamName=FIREHOSE_STREAM_NAME,
        Record={
            "Data": json.dumps(event) + "\n"
        }
    )


print("Starting real-time clickstream simulation")
print("Press Ctrl+C to stop\n")

try:
    while True:
        event = generate_event()
        send_event(event)

        print(f"Sent {event['event_type']} | {event['product']['brand']} | {event['product']['name']}")

        time.sleep(random.uniform(MIN_DELAY_SECONDS, MAX_DELAY_SECONDS))

except KeyboardInterrupt:
    print("\n🛑 Simulation stopped")
