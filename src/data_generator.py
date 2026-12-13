import random
import uuid
import json
from datetime import datetime, timezone


CUSTOMERS = [
    "Rahul",
    "Priya",
    "Nikitha",
    "Arjun",
    "Sneha",
    "Karthik",
    "Ananya",
    "Vikram",
    "Divya",
    "Rohit"
]

PRODUCTS = {
    "Electronics": ["Laptop", "Mobile", "Headphones", "Tablet"],
    "Clothing": ["Shirt", "Jeans", "Jacket", "Shoes"],
    "Grocery": ["Rice", "Milk", "Fruits", "Vegetables"],
    "Furniture": ["Chair", "Table", "Sofa", "Bed"]
}

PAYMENT_METHODS = [
    "UPI",
    "Credit Card",
    "Debit Card",
    "Net Banking"
]

CITIES = [
    "Hyderabad",
    "Bangalore",
    "Chennai",
    "Mumbai",
    "Delhi"
]


def generate_customer_event():

    category = random.choice(list(PRODUCTS.keys()))

    event = {
        "event_id": str(uuid.uuid4()),
        "customer_id": random.randint(1001, 9999),
        "customer_name": random.choice(CUSTOMERS),
        "product_category": category,
        "product_name": random.choice(PRODUCTS[category]),
        "purchase_amount": round(random.uniform(100, 50000), 2),
        "payment_method": random.choice(PAYMENT_METHODS),
        "city": random.choice(CITIES),
        "event_type": "purchase",
        "event_timestamp": datetime.now(timezone.utc).isoformat()
    }

    return event


if __name__ == "__main__":

    print("Generating Customer Events...\n")

    for i in range(5):

        customer_event = generate_customer_event()

        print(f"Customer Event {i + 1}:")
        print(json.dumps(customer_event, indent=4))
        print("-" * 50)