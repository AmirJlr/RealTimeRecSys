import json
import random
import time
import uuid
from datetime import datetime, timedelta
from collections import defaultdict
from zoneinfo import ZoneInfo

from kafka import KafkaProducer
from faker import Faker
import os

from .utils import (
        get_user_profile, 
        get_item_details, 
        generate_session_id,
        ITEM_CATEGORIES,
        CATEGORY_WEIGHTS,
        CATEGORY_PRICE_RANGES
)

from config import KAFKA_BOOTSTRAP_SERVERS

# --------------------
# Kafka configuration
# --------------------

TOPIC = "user_interactions"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8")
)



# --------------------
# Faker & randomness
# --------------------
Faker.seed(42)
random.seed(42)
fake = Faker()



# --------------------
# Domain configuration
# --------------------
USERS = [f"user_{i}" for i in range(1, 501)]
ITEMS = [f"item_{i}" for i in range(1, 201)]

COUNTRIES = ["IR", "US", "DE", "TR", "AE", "GB", "FR", "CA"]
COUNTRY_WEIGHTS = [0.6, 0.1, 0.08, 0.07, 0.05, 0.04, 0.03, 0.03]

EVENT_TYPES = ["view", "click", "wishlist_add", "add_to_cart", "purchase"]

PLATFORMS = ["web", "mobile", "tablet", "app"]
PLATFORM_WEIGHTS = [0.4, 0.3, 0.1, 0.2]

# User activity profile (long-lived behavior)
user_activity_level = defaultdict(
    lambda: random.choice(["low", "medium", "high"])
)



# --------------------
# Event generator
# --------------------
def generate_event():
    """Generate one synthetic user_interactions event using Asia/Tehran local time."""
    user_id = random.choice(USERS)
    item_id = random.choice(ITEMS)

    user_profile = get_user_profile(user_id)
    item_details = get_item_details(item_id)

    tehran_tz = ZoneInfo("Asia/Tehran")
    now = datetime.now(tehran_tz)

    # Late event simulation (10%)
    is_late = random.random() < 0.1
    event_time = (
        now - timedelta(minutes=random.randint(10, 60))
        if is_late
        else now - timedelta(seconds=random.randint(0, 10))
    )

    activity = user_activity_level[user_id]
    weights = {
        "high":   [0.4, 0.25, 0.12, 0.1, 0.13],
        "medium": [0.5, 0.2, 0.15, 0.1, 0.05],
        "low":    [0.7, 0.15, 0.08, 0.05, 0.02]
    }[activity]

    event_type = random.choices(EVENT_TYPES, weights=weights)[0]

    discount = None
    final_price = None
    if event_type == "purchase":
        discount = random.choice([0, 5, 10, 15, 20])
        final_price = round(
            item_details["base_price"] * (1 - discount / 100), 2
        )

    preferred_action = (
        item_details["category"] == user_profile["preferred_category"]
    )

    # Format timestamps in a ClickHouse-friendly format (no timezone, millisecond precision)
    event_time_str = event_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    processing_time_str = now.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

    return {
        "event_id": str(uuid.uuid4()),
        "session_id": generate_session_id(user_id),
        "user_id": user_id,
        "item_id": item_id,

        "event_type": event_type,
        "event_time": event_time_str,
        "event_source": random.choice(["web_server", "mobile_app"]),

        "user_age_group": user_profile["age_group"],
        "user_gender": user_profile["gender"],
        "user_member_since": user_profile["member_since"].isoformat(),

        "item_category": item_details["category"],
        "item_subcategory": item_details["subcategory"],
        "item_brand": item_details["brand"],
        "item_rating": item_details["rating"],
        "item_stock_status": item_details["stock_status"],

        "base_price": item_details["base_price"],
        "final_price": final_price,
        "discount_percent": discount,
        "currency": "USD",

        "platform": random.choices(PLATFORMS, weights=PLATFORM_WEIGHTS)[0],
        "country": random.choices(COUNTRIES, weights=COUNTRY_WEIGHTS)[0],
        "device_type": random.choice(["desktop", "mobile", "tablet"]),
        "browser": fake.user_agent() if random.random() > 0.5 else None,

        "is_late_event": is_late,
        "preferred_category_action": preferred_action,
        "processing_time": processing_time_str
    }



# --------------------
# Produce loop
# --------------------
if __name__ == "__main__":
    print(f"Kafka producer started on Topic: {TOPIC}")
    print(f"Connecting to: {KAFKA_BOOTSTRAP_SERVERS}")
    
    event_count = 0
    max_events = int(os.getenv("MAX_EVENTS", -1))  # -1 means infinite

    while max_events == -1 or event_count < max_events:
        try:
            event = generate_event()
            # Send and wait for metadata to ensure it's actually sent
            # Alternatively, use a callback for high throughput
            producer.send(TOPIC, event).add_errback(
                lambda e: print(f"Error sending event: {e}")
            )
            
            event_count += 1
            if event_count % 10 == 0 or event_count == 1:
                print(
                    f"[{datetime.now(ZoneInfo('Asia/Tehran')).strftime('%H:%M:%S')}] "
                    f"Event #{event_count:04d} | "
                    f"User: {event['user_id']:8s} | "
                    f"Item: {event['item_id']:7s} | "
                    f"Action: {event['event_type']:12s}"
                )

            time.sleep(random.uniform(0.5, 2))

        except KeyboardInterrupt:
            print(f"\nTotal events sent: {event_count}")
            break
        except Exception as e:
            print(f"Unexpected error in simulation loop: {e}")
            time.sleep(5)  # Wait before retrying on error

    print("Stopping producer...")
    producer.flush()
    producer.close()
