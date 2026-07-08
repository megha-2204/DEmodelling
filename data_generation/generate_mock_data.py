"""
generate_mock_data.py

Generates synthetic source-system data for the e-commerce DE platform:
customers, products, orders, order_items, and clickstream events.
Simulates what would normally come from an OLTP DB + app SDK, and writes
CSVs into ./data/ so the Spark jobs in etl/spark_jobs/ have something to
process end-to-end.

Usage:
    python data_generation/generate_mock_data.py --customers 5000 --products 800 --orders 20000
"""

import argparse
import csv
import os
import random
import uuid
from datetime import datetime, timedelta

CATEGORIES = {
    "Makeup": ["Lipstick", "Foundation", "Kajal", "Compact"],
    "Skincare": ["Serum", "Moisturizer", "Sunscreen", "Face Wash"],
    "Haircare": ["Shampoo", "Conditioner", "Hair Oil"],
    "Apparel": ["Kurta", "Dress", "T-Shirt", "Jeans"],
    "Footwear": ["Sneakers", "Heels", "Sandals"],
}
BRANDS = ["Lakme", "Nykaa Cosmetics", "Maybelline", "MyGlamm", "Sugar", "H&M", "Roadster", "Biba"]
CITIES = [("Mumbai", "Maharashtra"), ("Bangalore", "Karnataka"), ("Chennai", "Tamil Nadu"),
          ("Delhi", "Delhi"), ("Hyderabad", "Telangana"), ("Pune", "Maharashtra")]
CHANNELS = [("App", "iOS"), ("App", "Android"), ("Web", "Desktop"), ("Mobile-Web", "Android")]
PAYMENT_METHODS = [("UPI", "Razorpay"), ("Card", "Razorpay"), ("COD", None), ("Wallet", "Paytm")]
EVENT_TYPES = ["page_view", "search", "add_to_cart", "wishlist_add", "checkout_step", "product_view"]


def rand_date(days_back=180):
    return datetime.now() - timedelta(days=random.randint(0, days_back),
                                       seconds=random.randint(0, 86400))


def gen_customers(n):
    rows = []
    for i in range(n):
        city, state = random.choice(CITIES)
        rows.append({
            "customer_id": f"CUST{i:07d}",
            "full_name": f"Customer {i}",
            "email": f"customer{i}@example.com",
            "phone": f"9{random.randint(100000000, 999999999)}",
            "gender": random.choice(["F", "M", "Other"]),
            "city": city,
            "state": state,
            "tier": random.choices(["Silver", "Gold", "Platinum"], weights=[0.6, 0.3, 0.1])[0],
            "signup_channel": random.choice(["App", "Web", "Referral"]),
            "signup_date": rand_date(365).date().isoformat(),
        })
    return rows


def gen_products(n):
    rows = []
    for i in range(n):
        category = random.choice(list(CATEGORIES.keys()))
        sub_category = random.choice(CATEGORIES[category])
        rows.append({
            "sku": f"SKU{i:07d}",
            "product_name": f"{random.choice(BRANDS)} {sub_category} {i}",
            "category": category,
            "sub_category": sub_category,
            "brand": random.choice(BRANDS),
            "mrp": round(random.uniform(199, 4999), 2),
            "is_active": True,
        })
    return rows


def gen_orders_and_items(n_orders, customers, products):
    orders, items = [], []
    for i in range(n_orders):
        customer = random.choice(customers)
        order_date = rand_date(180)
        channel = random.choice(CHANNELS)
        payment = random.choice(PAYMENT_METHODS)
        order_id = f"ORD{i:08d}"
        n_items = random.randint(1, 5)
        order_total = 0.0
        for _ in range(n_items):
            product = random.choice(products)
            qty = random.randint(1, 3)
            unit_price = product["mrp"]
            discount = round(unit_price * random.choice([0, 0, 0.1, 0.2]), 2)
            line_total = round((unit_price * qty) - discount, 2)
            order_total += line_total
            items.append({
                "order_item_id": str(uuid.uuid4()),
                "order_id": order_id,
                "sku": product["sku"],
                "quantity": qty,
                "unit_price": unit_price,
                "discount": discount,
                "line_total": line_total,
            })
        shipping_fee = 0 if order_total > 499 else 49
        orders.append({
            "order_id": order_id,
            "customer_id": customer["customer_id"],
            "order_date": order_date.isoformat(),
            "channel_name": channel[0],
            "platform": channel[1],
            "payment_method": payment[0],
            "payment_provider": payment[1],
            "order_total": round(order_total + shipping_fee, 2),
            "discount_total": round(sum(it["discount"] for it in items[-n_items:]), 2),
            "shipping_fee": shipping_fee,
            "order_status": random.choices(
                ["Delivered", "Shipped", "Placed", "Cancelled"],
                weights=[0.7, 0.15, 0.1, 0.05])[0],
        })
    return orders, items


def gen_clickstream(n_events, customers, products):
    rows = []
    for i in range(n_events):
        event_type = random.choice(EVENT_TYPES)
        customer = random.choice(customers) if random.random() > 0.2 else None  # 20% anonymous
        product = random.choice(products) if event_type in ("product_view", "add_to_cart", "wishlist_add") else None
        rows.append({
            "event_id": str(uuid.uuid4()),
            "customer_id": customer["customer_id"] if customer else None,
            "sku": product["sku"] if product else None,
            "session_id": str(uuid.uuid4())[:8],
            "event_type": event_type,
            "event_ts": rand_date(30).isoformat(),
            "search_term": random.choice(["lipstick", "sneakers", "kurta", "sunscreen", None]) if event_type == "search" else None,
        })
    return rows


def write_csv(path, rows):
    if not rows:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows -> {path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--customers", type=int, default=5000)
    parser.add_argument("--products", type=int, default=800)
    parser.add_argument("--orders", type=int, default=20000)
    parser.add_argument("--events", type=int, default=100000)
    parser.add_argument("--outdir", default="data")
    args = parser.parse_args()

    random.seed(42)
    customers = gen_customers(args.customers)
    products = gen_products(args.products)
    orders, items = gen_orders_and_items(args.orders, customers, products)
    events = gen_clickstream(args.events, customers, products)

    write_csv(f"{args.outdir}/customers.csv", customers)
    write_csv(f"{args.outdir}/products.csv", products)
    write_csv(f"{args.outdir}/orders.csv", orders)
    write_csv(f"{args.outdir}/order_items.csv", items)
    write_csv(f"{args.outdir}/clickstream_events.csv", events)


if __name__ == "__main__":
    main()
