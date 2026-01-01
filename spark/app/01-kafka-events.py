import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from collections import defaultdict

from kafka import KafkaProducer
from faker import Faker

# --------------------
# Kafka configuration
# --------------------
producer = KafkaProducer(
    bootstrap_servers="redpanda:29092",
    value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8")
)

TOPIC = "user_interactions"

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

ITEM_CATEGORIES = [
    "electronics", "clothing", "books", "home",
    "sports", "beauty", "toys", "food"
]
CATEGORY_WEIGHTS = [0.2, 0.25, 0.15, 0.1, 0.1, 0.1, 0.05, 0.05]

COUNTRIES = ["IR", "US", "DE", "TR", "AE", "GB", "FR", "CA"]
COUNTRY_WEIGHTS = [0.6, 0.1, 0.08, 0.07, 0.05, 0.04, 0.03, 0.03]

CATEGORY_PRICE_RANGES = {
    "electronics": (100, 2000),
    "clothing": (20, 300),
    "books": (10, 100),
    "home": (50, 800),
    "sports": (30, 600),
    "beauty": (15, 250),
    "toys": (10, 150),
    "food": (5, 80)
}

EVENT_TYPES = ["view", "click", "wishlist_add", "add_to_cart", "purchase"]

PLATFORMS = ["web", "mobile", "tablet", "app"]
PLATFORM_WEIGHTS = [0.4, 0.3, 0.1, 0.2]

# User activity profile (long-lived behavior)
user_activity_level = defaultdict(
    lambda: random.choice(["low", "medium", "high"])
)

# --------------------
# Helper functions
# --------------------
def get_user_profile(user_id):
    """Generate deterministic user profile."""
    # Create a deterministic seed for this user
    seed_value = hash(user_id) % 10000
    
    Faker.seed(seed_value)
    
   
    user_fake = Faker()
    
    return {
        "age_group": random.choice(["18-24", "25-34", "35-44", "45-54", "55+"]),
        "gender": random.choice(["M", "F"]),
        "member_since": user_fake.date_between(start_date="-3y", end_date="today"),
        "preferred_category": random.choices(
            ITEM_CATEGORIES,
            weights=[0.3, 0.25, 0.15, 0.1, 0.08, 0.07, 0.03, 0.02]
        )[0]
    }

def get_item_details(item_id):
    """Generate deterministic item metadata."""
    # Create a deterministic seed for this item
    seed_value = hash(item_id) % 10000 + 1000
    # Use the class method instead of instance method
    Faker.seed(seed_value)
    
    # Create a fresh Faker instance with the seeded generator
    item_fake = Faker()
    category = random.choices(ITEM_CATEGORIES, weights=CATEGORY_WEIGHTS)[0]
    price_range = CATEGORY_PRICE_RANGES[category]

    return {
        "category": category,
        "subcategory": item_fake.word(),
        "brand": item_fake.company() if random.random() > 0.3 else None,
        "base_price": round(random.uniform(*price_range), 2),
        "rating": round(random.uniform(3.0, 5.0), 1),
        "stock_status": random.choice(["in_stock", "low_stock", "out_of_stock"])
    }

def generate_session_id(user_id):
    """Generate realistic session identifier."""
    return f"{user_id}_{int(time.time())}_{random.randint(1000, 9999)}"

# --------------------
# Event generator
# --------------------
def generate_event():
    user_id = random.choice(USERS)
    item_id = random.choice(ITEMS)

    user_profile = get_user_profile(user_id)
    item_details = get_item_details(item_id)

    # Use UTC for generation, Spark will convert to Asia/Tehran
    now = datetime.now(timezone.utc)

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

    return {
        "event_id": str(uuid.uuid4()),
        "session_id": generate_session_id(user_id),
        "user_id": user_id,
        "item_id": item_id,

        "event_type": event_type,
        "event_time": event_time.isoformat(),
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
        "processing_time": now.isoformat()
    }

# --------------------
# Produce loop
# --------------------
if __name__ == "__main__":
    print(f"Kafka producer started on Topic: {TOPIC}")
    event_count = 0

    try:
        while True:
            event = generate_event()
            producer.send(TOPIC, event)
            
            event_count += 1
            print(
                f"[{datetime.now().strftime('%H:%M:%S')}] "
                f"Event #{event_count:04d} | "
                f"User: {event['user_id']:8s} | "
                f"Item: {event['item_id']:7s} | "
                f"Action: {event['event_type']:12s} | "
                f"Category: {event['item_category']:10s} | "
                f"Country: {event['country']}"
            )

            time.sleep(random.uniform(0.5, 2))

    except KeyboardInterrupt:
        print(f"\nTotal events sent: {event_count}")
        print("Stopping producer...")
    finally:
        producer.flush()
        producer.close()