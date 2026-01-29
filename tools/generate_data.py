import random
from datetime import datetime, timedelta
import csv
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = BASE_DIR / "data" / "raw"
RAW_DIR.mkdir(parents=True, exist_ok=True)

NUM_CUSTOMERS = 1000
NUM_PRODUCTS = 200
NUM_ORDERS = 3000

cities = ["Delhi", "Mumbai", "Bangalore", "Lucknow", None]
states = ["DL", "MH", "KA", "UP", None]
categories = ["Electronics", "Clothing", "Books", "Sports"]

def generate_customers():
    rows = []
    for i in range(1, NUM_CUSTOMERS + 1):
        rows.append({
            "customer_id": i,
            "name": f"Customer_{i}",
            "email": None if i % 10 == 0 else f"user{i}@gmail.com",
            "city": random.choice(cities),
            "state": random.choice(states),
            "created_at": (datetime.now() - timedelta(days=random.randint(1, 365))).strftime("%Y-%m-%d")
        })
    # introduce duplicates
    rows.append(rows[5])
    return rows

def generate_products():
    rows = []
    for i in range(1, NUM_PRODUCTS + 1):
        price = random.randint(100, 5000)
        if i % 29 == 0:
            price = -price  # bad price
        rows.append({
            "product_id": i,
            "product_name": f"Product_{i}",
            "category": random.choice(categories),
            "price": price
        })
    return rows

def generate_orders():
    rows = []
    for i in range(1, NUM_ORDERS + 1):
        rows.append({
            "order_id": i,
            "customer_id": random.randint(1, NUM_CUSTOMERS),
            "product_id": random.randint(1, NUM_PRODUCTS),
            "quantity": random.randint(1, 5),
            "order_timestamp": (
                datetime.now() - timedelta(days=random.randint(1, 90))
            ).strftime("%Y-%m-%d %H:%M:%S")
        })
    return rows

def write_csv(filename, data):
    with open(RAW_DIR / filename, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)

if __name__ == "__main__":
    write_csv("customers.csv", generate_customers())
    write_csv("products.csv", generate_products())
    write_csv("orders.csv", generate_orders())
    print("✅ Raw data generated in ./data/raw/")
