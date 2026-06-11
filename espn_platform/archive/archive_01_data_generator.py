# Databricks notebook source
# MAGIC %pip install faker psycopg2-binary
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# ============================================
# POC Configuration — all settings in one place
# ============================================
import datetime

CONFIG = {
    # S3 buckets
    "raw_bucket":       "s3://ecom-poc-raw",
    "lakehouse_bucket": "s3://ecom-poc-lakehouse",

    # Data volumes (10K events/day split across entities)
    "num_customers":    200,
    "num_products":     100,
    "num_orders":       500,
    "num_order_items":  800,
    "num_clicks":       8000,
    "num_payments":     500,
    "num_shipments":    400,

    # Snapshot date (today)
    "snapshot_date": datetime.date.today().isoformat()
}

print("✅ Config loaded")
print(f"   Snapshot date : {CONFIG['snapshot_date']}")
print(f"   Customers     : {CONFIG['num_customers']}")
print(f"   Products      : {CONFIG['num_products']}")
print(f"   Orders        : {CONFIG['num_orders']}")
print(f"   Click events  : {CONFIG['num_clicks']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##  Generate customers and orders (goes to Postgres + S3)

# COMMAND ----------

from faker import Faker
import random
import uuid
import json
from datetime import datetime, timedelta

fake = Faker()
random.seed(42)  # makes data reproducible

# ── Customers ───────────────────────────────
customers = []
for _ in range(CONFIG["num_customers"]):
    customers.append({
        "customer_id":  str(uuid.uuid4()),
        "email":        fake.email(),
        "full_name":    fake.name(),
        "tier":         random.choice(["bronze", "silver", "gold"]),
        "city":         fake.city(),
        "country":      fake.country_code(),
        "created_at":   fake.date_time_between(
                            start_date="-2y", end_date="-1m"
                        ).isoformat(),
        "updated_at":   datetime.now().isoformat()
    })

# ── Products ────────────────────────────────
categories = ["Electronics", "Clothing", "Books", "Home", "Sports"]
products = []
for _ in range(CONFIG["num_products"]):
    products.append({
        "product_id":  str(uuid.uuid4()),
        "sku":         fake.bothify("SKU-####-???").upper(),
        "name":        fake.catch_phrase(),
        "category":    random.choice(categories),
        "price":       round(random.uniform(5.99, 499.99), 2),
        "stock_qty":   random.randint(0, 500),
        "updated_at":  datetime.now().isoformat()
    })

# ── Orders ──────────────────────────────────
statuses = ["pending", "confirmed", "shipped", "delivered", "cancelled"]
orders = []
for _ in range(CONFIG["num_orders"]):
    placed = fake.date_time_between(start_date="-3m", end_date="now")
    orders.append({
        "order_id":      str(uuid.uuid4()),
        "customer_id":   random.choice(customers)["customer_id"],
        "status":        random.choice(statuses),
        "total_amount":  round(random.uniform(10.0, 800.0), 2),
        "currency":      "USD",
        "placed_at":     placed.isoformat(),
        "updated_at":    datetime.now().isoformat()
    })

# ── Order Items ─────────────────────────────
order_items = []
for _ in range(CONFIG["num_order_items"]):
    prod = random.choice(products)
    qty  = random.randint(1, 5)
    order_items.append({
        "item_id":     str(uuid.uuid4()),
        "order_id":    random.choice(orders)["order_id"],
        "product_id":  prod["product_id"],
        "quantity":    qty,
        "unit_price":  prod["price"]
    })

print(f"✅ Generated {len(customers)} customers")
print(f"✅ Generated {len(products)} products")
print(f"✅ Generated {len(orders)} orders")
print(f"✅ Generated {len(order_items)} order items")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate clickstream event

# COMMAND ----------

# ── Clickstream events ──────────────────────
event_types = ["page_view", "product_view", "add_to_cart",
               "remove_from_cart", "checkout", "search"]
devices     = ["mobile", "desktop", "tablet"]

clicks = []
for _ in range(CONFIG["num_clicks"]):
    ts = fake.date_time_between(start_date="-7d", end_date="now")
    clicks.append({
        "event_id":    str(uuid.uuid4()),
        "customer_id": random.choice(customers)["customer_id"],
        "product_id":  random.choice(products)["product_id"],
        "event_type":  random.choice(event_types),
        "session_id":  str(uuid.uuid4()),
        "device_type": random.choice(devices),
        "event_ts":    ts.isoformat()
    })

# ── Payments ────────────────────────────────
pay_statuses = ["success", "failed", "refunded", "pending"]
gateways     = ["stripe", "paypal", "razorpay"]
payments = []
for order in orders:
    payments.append({
        "payment_id":    str(uuid.uuid4()),
        "order_id":      order["order_id"],
        "gateway":       random.choice(gateways),
        "status":        random.choice(pay_statuses),
        "amount":        order["total_amount"],
        "processed_at":  datetime.now().isoformat()
    })

# ── Shipments ───────────────────────────────
carriers        = ["fedex", "ups", "dhl", "usps"]
ship_statuses   = ["label_created", "in_transit", "out_for_delivery", "delivered"]
shipments = []
for order in random.sample(orders, CONFIG["num_shipments"]):
    shipments.append({
        "shipment_id":  str(uuid.uuid4()),
        "order_id":     order["order_id"],
        "carrier":      random.choice(carriers),
        "tracking_no":  fake.bothify("1Z###????????").upper(),
        "status":       random.choice(ship_statuses),
        "updated_at":   datetime.now().isoformat()
    })

# ── Inventory Snapshots ──────────────────────
inventory_snapshots = []
warehouses = ["WH-EAST-01", "WH-WEST-01", "WH-CENTRAL-01"]
for prod in products:
    for wh in warehouses:
        qty = random.randint(0, 200)
        inventory_snapshots.append({
            "snapshot_id":   str(uuid.uuid4()),
            "product_id":    prod["product_id"],
            "qty_on_hand":   qty,
            "qty_reserved":  random.randint(0, qty),
            "warehouse_id":  wh,
            "snapshot_date": CONFIG["snapshot_date"]
        })

print(f"✅ Generated {len(clicks)} click events")
print(f"✅ Generated {len(payments)} payments")
print(f"✅ Generated {len(shipments)} shipments")
print(f"✅ Generated {len(inventory_snapshots)} inventory snapshots")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Write everything to S3 as Delta tables (Bronze layer)

# COMMAND ----------

from pyspark.sql import Row

def save_delta(data, path, label):
    df = spark.createDataFrame([Row(**r) for r in data])
    df.write.format("delta").mode("overwrite").save(path)
    print(f"✅ {label:30s} → {df.count()} rows → {path}")

base = CONFIG["lakehouse_bucket"] + "/bronze"
date = CONFIG["snapshot_date"]

save_delta(customers,           f"{base}/customers/",               "customers")
save_delta(products,            f"{base}/products/",                "products")
save_delta(orders,              f"{base}/orders/",                  "orders")
save_delta(order_items,         f"{base}/order_items/",             "order_items")
save_delta(clicks,              f"{base}/clickstream_events/",      "clickstream_events")
save_delta(payments,            f"{base}/payments/",                "payments")
save_delta(shipments,           f"{base}/shipments/",               "shipments")
save_delta(inventory_snapshots, f"{base}/inventory_snapshots/",     "inventory_snapshots")

print("\n🎉 All Bronze tables written to S3 successfully!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify everything landed

# COMMAND ----------

print("=" * 55)
print("BRONZE LAYER VERIFICATION")
print("=" * 55)

tables = [
    "customers", "products", "orders", "order_items",
    "clickstream_events", "payments", "shipments",
    "inventory_snapshots"
]

base = CONFIG["lakehouse_bucket"] + "/bronze"
total = 0
for t in tables:
    df  = spark.read.format("delta").load(f"{base}/{t}/")
    cnt = df.count()
    total += cnt
    print(f"  {t:30s} {cnt:>6} rows")

print("=" * 55)
print(f"  {'TOTAL':30s} {total:>6} rows")
print("=" * 55)
print("\n✅ Bronze layer ready. Data generator complete.")
