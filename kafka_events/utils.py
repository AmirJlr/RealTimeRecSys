import random
import time
from faker import Faker

# --------------------
# Domain configuration
# --------------------
ITEM_CATEGORIES = [
    "electronics", "clothing", "books", "home",
    "sports", "beauty", "toys", "food"
]

CATEGORY_WEIGHTS = [0.2, 0.25, 0.15, 0.1, 0.1, 0.1, 0.05, 0.05]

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

# --------------------
# Helper functions
# --------------------
def get_user_profile(user_id):
    """Generate deterministic user profile."""
    # Create a deterministic seed for this user
    seed_value = hash(user_id) % 10000
    
    # Use a local Random instance to avoid global state interference
    local_random = random.Random(seed_value)
    
    Faker.seed(seed_value)
    user_fake = Faker()
    
    return {
        "age_group": local_random.choice(["18-24", "25-34", "35-44", "45-54", "55+"]),
        "gender": local_random.choice(["M", "F"]),
        "member_since": user_fake.date_between(start_date="-3y", end_date="today"),
        "preferred_category": local_random.choices(
            ITEM_CATEGORIES,
            weights=[0.3, 0.25, 0.15, 0.1, 0.08, 0.07, 0.03, 0.02]
        )[0]
    }



def get_item_details(item_id):
    """Generate deterministic item metadata."""
    
    seed_value = hash(item_id) % 10000 + 1000
   
    # Use a local Random instance
    local_random = random.Random(seed_value)

    Faker.seed(seed_value)
    item_fake = Faker()
    
    # Use local_random instead of global random
    category = local_random.choices(ITEM_CATEGORIES, weights=CATEGORY_WEIGHTS)[0]
    price_range = CATEGORY_PRICE_RANGES[category]

    return {
        "category": category,
        "subcategory": item_fake.word(),
        "brand": item_fake.company() if local_random.random() > 0.3 else None,
        "base_price": round(local_random.uniform(*price_range), 2),
        "rating": round(local_random.uniform(3.0, 5.0), 1),
        "stock_status": local_random.choice(["in_stock", "low_stock", "out_of_stock"])
    }


def generate_session_id(user_id):
    """Generate realistic session identifier."""
    # This can remain non-deterministic or partially deterministic as it's session-based
    return f"{user_id}_{int(time.time())}_{random.randint(1000, 9999)}"



