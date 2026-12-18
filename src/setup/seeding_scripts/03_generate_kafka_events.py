# Databricks notebook source
# MAGIC %pip install confluent-kafka pymongo
# MAGIC

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------


# COMMAND ----------

import json
import os
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

def _add_setup_utils_to_path():
    roots = [Path(os.getcwd()).resolve()]
    try:
        nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        ws_dir = Path(f"/Workspace{nb_path}").parent
        if ws_dir.exists() and ws_dir not in roots:
            roots.append(ws_dir)
    except Exception:
        pass

    rel_dirs = ["", "seeding_scripts", "setup", "setup/seeding_scripts", "src/setup", "src/setup/seeding_scripts"]
    for root in roots:
        for base in [root, *root.parents]:
            for rel in rel_dirs:
                candidate = (base / rel).resolve()
                if (candidate / "utils" / "connections.py").exists():
                    if str(candidate) not in sys.path:
                        sys.path.insert(0, str(candidate))
                    return

_add_setup_utils_to_path()
from utils.connections import get_mongo_client, get_kafka_producer

# ============================================================================
# 1. Widgets, Mode Detection & Configuration
# ============================================================================
dbutils.widgets.dropdown("catalog",        "maven_dev",           ["maven_dev", "maven_test", "maven_prod"])
dbutils.widgets.text("secret_scope",       "kv-pysparksurvivors3")
dbutils.widgets.text("mongo_db",           "maven_market")
dbutils.widgets.text("topic_orders",       "online-orders")
dbutils.widgets.text("topic_inventory",    "inventory-events")
dbutils.widgets.text("duration_sec",       "15")
dbutils.widgets.text("unrecoverable_rate", "0.05")
dbutils.widgets.text("recoverable_rate",   "0.05")

CATALOG            = dbutils.widgets.get("catalog").strip()
SECRET_SCOPE       = dbutils.widgets.get("secret_scope").strip()
MONGO_DB_NAME      = dbutils.widgets.get("mongo_db").strip()
TOPIC_ORDERS       = dbutils.widgets.get("topic_orders").strip()
TOPIC_INVENTORY    = dbutils.widgets.get("topic_inventory").strip()
DURATION_SEC       = int(dbutils.widgets.get("duration_sec").strip())
UNRECOVERABLE_RATE = float(dbutils.widgets.get("unrecoverable_rate").strip())
RECOVERABLE_RATE   = float(dbutils.widgets.get("recoverable_rate").strip())

try:
    tags = dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson()
    IS_JOB_RUN = '"jobId"' in tags
except Exception:
    IS_JOB_RUN = False

if IS_JOB_RUN and DURATION_SEC <= 0:
    raise ValueError("Job-mode guard: duration_sec must be greater than 0 in a Job run.")

# ============================================================================
# 2. Load Valid Customers (Address) & Products (pricing.retail_price) from Mongo
# ============================================================================
client = get_mongo_client(dbutils, SECRET_SCOPE)
try:
    db = client[MONGO_DB_NAME]

    valid_customers = []
    for doc in db["customers"].find({"customer_id": {"$ne": None}}, {"customer_id": 1, "address": 1, "_id": 0}):
        cid  = doc.get("customer_id")
        addr = doc.get("address") or {}
        if cid is not None:
            valid_customers.append({
                "customer_id": str(int(cid)),
                "city":        str(addr.get("city") or "Seattle").strip(),
                "state":       str(addr.get("state") or "WA").strip(),
                "postal_code": str(addr.get("postal_code") or "98101").strip(),
                "country":     str(addr.get("country") or "USA").strip(),
            })

    valid_products = []
    for doc in db["products"].find({"product_id": {"$ne": None}}, {"product_id": 1, "pricing": 1, "_id": 0}):
        pid     = doc.get("product_id")
        pricing = doc.get("pricing") or {}
        price   = pricing.get("retail_price")
        if pid is not None and price is not None and float(price) > 0:
            valid_products.append({
                "product_id": int(pid),
                "unit_price": round(float(price), 2),
            })
finally:
    client.close()

if not valid_customers or not valid_products:
    raise ValueError(f"MongoDB '{MONGO_DB_NAME}' has no valid records. Run 02_seed_and_extract_mongo first.")

print(
    f"[OK] Synced {len(valid_customers):,} valid customers & {len(valid_products):,} valid products | "
    f"Mode: {'JOB' if IS_JOB_RUN else 'INTERACTIVE'} | "
    f"Duration: {'continuous' if DURATION_SEC == 0 else f'{DURATION_SEC}s'} | "
    f"Unrecoverable: {UNRECOVERABLE_RATE:.0%} | Recoverable: {RECOVERABLE_RATE:.0%}"
)

# COMMAND ----------

# ============================================================================
# 3. Event Builders (Exact Match to Silver KAFKA_ORDER_DDL & INV_JSON_SCHEMA)
# ============================================================================
CHANNELS     = ["web", "mobile_app"]
PAYMENTS     = ["CARD", "UPI", "WALLET", "NETBANKING"]
SHIP_METHODS = ["STANDARD", "EXPRESS", "SAME_DAY"]
PROMOS       = ["WELCOME10", "FESTIVE", "LOYALTY", "GOLDVIP", "APPONLY", None]
STORES       = list(range(1, 25))
INV_TYPES    = ["STOCK_REPLENISHED", "ORDER_RESERVED", "ORDER_CANCELLED", "CYCLE_COUNT_ADJUSTMENT"]

recent_replays = []
active_orders  = []

def build_order_event(seq: int):
    if recent_replays and random.random() < 0.02:
        return random.choice(recent_replays)

    cust     = random.choice(valid_customers)
    store_id = random.choice(STORES)
    ev_id    = f"EVT-ORD-{int(time.time() * 1000)}-{seq}"
    order_id = f"ORD-{int(time.time())}-{seq}"
    roll     = random.random()

    if roll < UNRECOVERABLE_RATE:
        defect = random.choice(["malformed_json", "empty_items", "neg_qty", "missing_order_id"])
        if defect == "malformed_json":
            return order_id, f'{{"event_id": "{ev_id}", "order_id": "{order_id}", "BROKEN_JSON": ', None

        sampled = random.sample(valid_products, k=min(len(valid_products), random.randint(1, 2)))
        items = [
            {"product_id": str(p["product_id"]), "qty": random.randint(1, 3), "unit_price": p["unit_price"]}
            for p in sampled
        ]
        if defect == "empty_items":
            items = []
        elif defect == "neg_qty":
            items[0]["qty"] = -2
        elif defect == "missing_order_id":
            order_id = ""

        bad_ev = {
            "event_id":    ev_id,
            "event_type":  "order_created",
            "order_id":    order_id,
            "customer_id": cust["customer_id"],
            "store_id":    store_id,
            "channel":     random.choice(CHANNELS),
            "payment":     {"method": random.choice(PAYMENTS)},
            "shipping":    {
                "method":      random.choice(SHIP_METHODS),
                "city":        cust["city"],
                "state":       cust["state"],
                "postal_code": cust["postal_code"],
                "country":     cust["country"],
            },
            "promo_code":  None,
            "items":       items,
            "event_time":  datetime.now(timezone.utc).isoformat(),
        }
        return (order_id or ev_id), json.dumps(bad_ev), None

    is_recoverable = roll < (UNRECOVERABLE_RATE + RECOVERABLE_RATE)

    if not is_recoverable and active_orders and random.random() < 0.15:
        prev = random.choice(active_orders)
        order_id = prev["order_id"]
        cust     = prev["cust"]
        store_id = prev["store_id"]
        ev_type  = random.choice(["order_amended", "order_cancelled"])
    else:
        ev_type = "order_placed" if is_recoverable else "order_created"

    sampled = random.sample(valid_products, k=min(len(valid_products), random.randint(1, 3)))
    items = [
        {"product_id": str(p["product_id"]), "qty": random.randint(1, 4), "unit_price": p["unit_price"]}
        for p in sampled
    ]

    channel    = f"  {random.choice(CHANNELS)}  " if is_recoverable else random.choice(CHANNELS)
    pay_method = f" {random.choice(PAYMENTS).lower()} " if is_recoverable else random.choice(PAYMENTS)

    clean_ev = {
        "event_id":    ev_id,
        "event_type":  ev_type,
        "order_id":    order_id,
        "customer_id": cust["customer_id"],
        "store_id":    store_id,
        "channel":     channel,
        "payment":     {"method": pay_method},
        "shipping":    {
            "method":      random.choice(SHIP_METHODS),
            "city":        cust["city"],
            "state":       cust["state"],
            "postal_code": cust["postal_code"],
            "country":     cust["country"],
        },
        "promo_code":  random.choice(PROMOS),
        "items":       items,
        "event_time":  datetime.now(timezone.utc).isoformat(),
    }
    serialized = json.dumps(clean_ev)

    if len(recent_replays) < 25:
        recent_replays.append((order_id, serialized, items))
    if ev_type in ("order_created", "order_placed") and len(active_orders) < 40:
        active_orders.append({"order_id": order_id, "cust": cust, "store_id": store_id})

    return order_id, serialized, items

def build_inventory_event(seq: int, idx: int, product_id: int):
    ev_id   = f"EVT-INV-{int(time.time() * 1000)}-{seq}-{idx}"
    ev_type = random.choice(INV_TYPES)
    store   = random.choice(STORES)
    roll    = random.random()

    if roll < UNRECOVERABLE_RATE:
        if random.random() < 0.5:
            return str(product_id), f'{{"event_id": "{ev_id}", "BROKEN_INV_JSON": '
        bad_inv = {
            "event_id":   ev_id,
            "event_type": "",
            "product_id": int(product_id),
            "store_id":   store,
            "qty_delta":  0,
            "event_time": "INVALID_TIMESTAMP",
        }
        return str(product_id), json.dumps(bad_inv)

    delta = random.randint(5, 50) if ev_type == "STOCK_REPLENISHED" else -random.randint(1, 5)
    if roll < (UNRECOVERABLE_RATE + RECOVERABLE_RATE):
        ev_type = f"  {ev_type.lower()}  "

    inv_ev = {
        "event_id":   ev_id,
        "event_type": ev_type,
        "product_id": int(product_id),
        "store_id":   store,
        "qty_delta":  delta,
        "event_time": datetime.now(timezone.utc).isoformat(),
    }
    return str(product_id), json.dumps(inv_ev)

# COMMAND ----------

# ============================================================================
# 4. Bounded Kafka Producer Loop
# ============================================================================
producer = get_kafka_producer(dbutils, SECRET_SCOPE)
stats    = {"orders": 0, "inventory": 0, "errors": 0}

def _on_delivery(err, msg, kind):
    if err is not None:
        stats["errors"] += 1
    else:
        stats[kind] += 1

seq        = 0
start_time = time.time()

try:
    while True:
        seq += 1
        o_key, o_val, order_items = build_order_event(seq)
        producer.produce(
            topic=TOPIC_ORDERS,
            key=str(o_key).encode("utf-8"),
            value=o_val.encode("utf-8"),
            callback=lambda err, msg: _on_delivery(err, msg, "orders"),
        )

        if seq % 2 == 0 and order_items:
            for idx, item in enumerate(order_items, start=1):
                i_key, i_val = build_inventory_event(seq, idx, int(item["product_id"]))
                producer.produce(
                    topic=TOPIC_INVENTORY,
                    key=i_key.encode("utf-8"),
                    value=i_val.encode("utf-8"),
                    callback=lambda err, msg: _on_delivery(err, msg, "inventory"),
                )

        producer.poll(0)
        time.sleep(0.25)

        if DURATION_SEC > 0 and (time.time() - start_time) >= DURATION_SEC:
            break
except KeyboardInterrupt:
    print("[INFO] Interactive stream interrupted by user; flushing pending messages...")
finally:
    producer.flush(15)

if stats["errors"] > 0:
    raise RuntimeError(f"Kafka delivery failed for {stats['errors']} message(s).")

print(
    f"[COMPLETE] Delivered {stats['orders']:,} '{TOPIC_ORDERS}' & "
    f"{stats['inventory']:,} '{TOPIC_INVENTORY}' events to Confluent Kafka."
)

# COMMAND ----------


# # COMMAND ----------

# import json
# import random
# import threading
# import time
# from datetime import datetime, timezone
# from utils.connections import get_mongo_db, get_kafka_producer

# # =========================================================
# # 1. Widgets & Parameterized Configuration
# # =========================================================
# dbutils.widgets.text("secret_scope",    "kv-pysparksurvivors")
# dbutils.widgets.text("mongo_db",        "maven_market")
# dbutils.widgets.text("topic_orders",    "online-orders")
# dbutils.widgets.text("topic_inventory", "inventory-events")
# dbutils.widgets.text("delay_sec",       "1.0")
# dbutils.widgets.text("defect_rate",     "0.04")

# SECRET_SCOPE    = dbutils.widgets.get("secret_scope")
# MONGO_DB_NAME   = dbutils.widgets.get("mongo_db")
# TOPIC_ORDERS    = dbutils.widgets.get("topic_orders")
# TOPIC_INVENTORY = dbutils.widgets.get("topic_inventory")
# DELAY_SEC       = float(dbutils.widgets.get("delay_sec"))
# DEFECT_RATE     = float(dbutils.widgets.get("defect_rate"))

# # =========================================================
# # 2. Load Valid Customers & Products from MongoDB
# # =========================================================
# mongo_db = get_mongo_db(dbutils, SECRET_SCOPE, MONGO_DB_NAME)

# valid_customers = [
#     int(doc["customer_id"])
#     for doc in mongo_db["customers"].find({}, {"customer_id": 1, "_id": 0})
#     if doc.get("customer_id") is not None
# ]

# valid_products = []
# for doc in mongo_db["products"].find({}, {"product_id": 1, "pricing": 1, "_id": 0}):
#     pid = doc.get("product_id")
#     pricing = doc.get("pricing", {}) or {}
#     price = pricing.get("retail_price", 10.0)
#     if pid is not None and price is not None and float(price) > 0:
#         valid_products.append({
#             "product_id": int(pid),
#             "unit_price": round(float(price), 2),
#         })

# if not valid_customers or not valid_products:
#     raise ValueError(f"MongoDB '{MONGO_DB_NAME}' is empty. Run 02_seed_and_extract_mongo first.")

# print(f"[OK] Synced {len(valid_customers):,} customers and {len(valid_products):,} products from MongoDB '{MONGO_DB_NAME}'")

# # =========================================================
# # 3. Event Generators & Background Stream Controller
# # =========================================================
# CHANNELS  = ["web", "mobile_app"]
# PAYMENTS  = ["CARD", "UPI", "WALLET", "NETBANKING"]
# PROMOS    = ["WELCOME10", "FESTIVE", "LOYALTY", "GOLDVIP", "APPONLY", None]
# STORES    = list(range(1, 25))
# INV_TYPES = ["STOCK_REPLENISHED", "ORDER_RESERVED", "ORDER_CANCELLED", "CYCLE_COUNT_ADJUSTMENT"]

# def build_order_event(seq: int, inject_defect: bool = False):
#     chosen_customer = random.choice(valid_customers)
#     chosen_items = []
#     for p in random.sample(valid_products, k=random.randint(1, 3)):
#         qty = random.randint(1, 4)
#         if inject_defect and random.random() < 0.5:
#             qty = -1
#         chosen_items.append({
#             "product_id": p["product_id"],
#             "qty":        qty,
#             "unit_price": p["unit_price"],
#         })

#     order_id = (
#         ""
#         if (inject_defect and chosen_items and chosen_items[0]["qty"] > 0)
#         else f"ORD-{int(time.time())}-{seq}"
#     )

#     return {
#         "event_id":    f"EVT-ORD-{int(time.time() * 1000)}-{seq}",
#         "event_type":  "order_placed",
#         "order_id":    order_id,
#         "customer_id": chosen_customer,
#         "store_id":    random.choice(STORES),
#         "channel":     random.choice(CHANNELS),
#         "payment":     {"method": random.choice(PAYMENTS)},
#         "promo_code":  random.choice(PROMOS),
#         "items":       chosen_items,
#         "event_time":  datetime.now(timezone.utc).isoformat(),
#     }

# def build_inventory_event(seq: int, product_id: int):
#     ev_type = random.choice(INV_TYPES)
#     delta = random.randint(5, 50) if ev_type == "STOCK_REPLENISHED" else -random.randint(1, 5)
#     return {
#         "event_id":   f"EVT-INV-{int(time.time() * 1000)}-{seq}",
#         "event_type": ev_type,
#         "product_id": product_id,
#         "store_id":   random.choice(STORES),
#         "qty_delta":  delta,
#         "event_time": datetime.now(timezone.utc).isoformat(),
#     }

# STOP_EVENT = threading.Event()
# STREAM_STATS = {"orders": 0, "inventory": 0, "errors": 0}
# STREAM_THREAD = None

# def _stream_worker(delay_sec: float, defect_rate: float):
#     producer = get_kafka_producer(dbutils, SECRET_SCOPE)
#     seq = 0

#     def on_delivery(err, msg, kind):
#         if err is not None:
#             STREAM_STATS["errors"] += 1
#         else:
#             STREAM_STATS[kind] += 1

#     try:
#         while not STOP_EVENT.is_set():
#             seq += 1
#             order_ev = build_order_event(seq, inject_defect=(random.random() < defect_rate))
#             producer.produce(
#                 topic=TOPIC_ORDERS,
#                 key=str(order_ev["customer_id"]).encode("utf-8"),
#                 value=json.dumps(order_ev).encode("utf-8"),
#                 callback=lambda err, msg: on_delivery(err, msg, "orders"),
#             )

#             if seq % 2 == 0:
#                 for item in order_ev["items"]:
#                     inv_ev = build_inventory_event(seq, item["product_id"])
#                     producer.produce(
#                         topic=TOPIC_INVENTORY,
#                         key=str(inv_ev["product_id"]).encode("utf-8"),
#                         value=json.dumps(inv_ev).encode("utf-8"),
#                         callback=lambda err, msg: on_delivery(err, msg, "inventory"),
#                     )

#             producer.poll(0)
#             STOP_EVENT.wait(delay_sec)
#     finally:
#         producer.flush()

# def start_stream(delay_sec: float = DELAY_SEC, defect_rate: float = DEFECT_RATE):
#     global STREAM_THREAD
#     if STREAM_THREAD is not None and STREAM_THREAD.is_alive():
#         print("[INFO] Stream is already running.")
#         return

#     STOP_EVENT.clear()
#     STREAM_STATS["orders"] = 0
#     STREAM_STATS["inventory"] = 0
#     STREAM_STATS["errors"] = 0

#     STREAM_THREAD = threading.Thread(
#         target=_stream_worker,
#         args=(delay_sec, defect_rate),
#         daemon=True,
#     )
#     STREAM_THREAD.start()
#     print(f"[STREAMING] Producer started -> '{TOPIC_ORDERS}', '{TOPIC_INVENTORY}' ({delay_sec}s interval).")

# # COMMAND ----------

# # Start streaming continuously to Confluent Kafka
# start_stream()

# # COMMAND ----------


# # COMMAND ----------



# COMMAND ----------


# # Check live stream status
# print(f"Alive: {STREAM_THREAD.is_alive() if STREAM_THREAD else False} | Stats: {STREAM_STATS}")

# COMMAND ----------

# # Stop streaming cleanly
# if STREAM_THREAD is not None and STREAM_THREAD.is_alive():
#     STOP_EVENT.set()
#     STREAM_THREAD.join(timeout=10)
#     print(
#         f"[STOPPED] Producer flushed and stopped cleanly.\n"
#         f"  Orders delivered:    {STREAM_STATS['orders']:,}\n"
#         f"  Inventory delivered: {STREAM_STATS['inventory']:,}\n"
#         f"  Delivery errors:     {STREAM_STATS['errors']:,}"
#     )
# else:
#     print("[INFO] No active stream is currently running.")