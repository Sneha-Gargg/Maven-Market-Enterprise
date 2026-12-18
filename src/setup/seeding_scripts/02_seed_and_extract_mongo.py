# Databricks notebook source
# Databricks notebook source
# Jobs installs pymongo==4.11.3 through task libraries.
# For interactive use, install pymongo in the notebook environment first.


# COMMAND ----------

# No restart is needed after job-scoped dependency installation.

# COMMAND ----------


# COMMAND ----------

import json
import os
import random
import sys
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd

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
from utils.connections import get_mongo_client, clean_str, clean_int, clean_float

# ============================================================================
# 1. Widgets & Configuration (Supports Separated Seeding vs. Extraction)
# ============================================================================
dbutils.widgets.dropdown("catalog",               "maven_dev",           ["maven_dev", "maven_test", "maven_prod"])
dbutils.widgets.text("secret_scope",              "kv-pysparksurvivors3")
dbutils.widgets.text("mongo_db",                  "maven_market")
dbutils.widgets.dropdown("run_mode",              "seed_and_extract",    ["seed_and_extract", "seed_only", "extract_only"])
dbutils.widgets.dropdown("overwrite_collections", "all",                 ["all", "customers", "products", "none"])
dbutils.widgets.dropdown("append_collections",    "none",                ["none", "all", "customers", "products"])
dbutils.widgets.text("unrecoverable_rate",        "0.03")
dbutils.widgets.text("recoverable_rate",          "0.03")
dbutils.widgets.dropdown("force_full_extract",    "NO",                  ["NO", "YES"])

CATALOG               = dbutils.widgets.get("catalog").strip()
SECRET_SCOPE          = dbutils.widgets.get("secret_scope").strip()
MONGO_DB              = dbutils.widgets.get("mongo_db").strip()
RUN_MODE              = dbutils.widgets.get("run_mode").strip()
OVERWRITE_COLLECTIONS = dbutils.widgets.get("overwrite_collections").strip()
APPEND_COLLECTIONS    = dbutils.widgets.get("append_collections").strip()
UNRECOVERABLE_RATE    = float(dbutils.widgets.get("unrecoverable_rate").strip())
RECOVERABLE_RATE      = float(dbutils.widgets.get("recoverable_rate").strip())
FORCE_FULL            = dbutils.widgets.get("force_full_extract") == "YES"

ALL_COLLECTIONS = ["customers", "products"]

def _resolve_targets(selection: str):
    if selection == "all":
        return list(ALL_COLLECTIONS)
    if selection == "none":
        return []
    return [selection]

OVERWRITE_TARGETS = _resolve_targets(OVERWRITE_COLLECTIONS)
APPEND_TARGETS    = _resolve_targets(APPEND_COLLECTIONS)

overlap = set(OVERWRITE_TARGETS) & set(APPEND_TARGETS)
if overlap:
    raise ValueError(f"Collections cannot be in both overwrite and append: {sorted(overlap)}")

if OVERWRITE_TARGETS == ALL_COLLECTIONS and not APPEND_TARGETS:
    random.seed(42)

RAW_ROOT = f"/Volumes/{CATALOG}/landing/raw_files"
if not os.path.exists(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv") and os.path.exists(
    "/Volumes/maven_dev/landing/raw_files/customers/MavenMarket_Customers.csv"
):
    RAW_ROOT = "/Volumes/maven_dev/landing/raw_files"

LANDING_BASE  = Path(f"/Volumes/{CATALOG}/landing/synthetic_files")
WATERMARK_DIR = Path(f"/Volumes/{CATALOG}/landing/_checkpoints/mongo_watermarks")
WATERMARK_DIR.mkdir(parents=True, exist_ok=True)

RUN_TS   = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
NOW_ISO  = datetime.now(timezone.utc).isoformat()
BASE_ISO = "2025-01-01T00:00:00+00:00"
TIE_ISO  = "2025-01-01T00:00:01+00:00"
MID_ISO  = "2026-06-01T00:00:00+00:00"

client = get_mongo_client(dbutils, SECRET_SCOPE)
client.admin.command("ping")
db = client[MONGO_DB]

print(
    f"[OK] Catalog: '{CATALOG}' | MongoDB: '{MONGO_DB}' | Mode: {RUN_MODE} | "
    f"Overwrite: {OVERWRITE_TARGETS} | Append: {APPEND_TARGETS}"
)

# COMMAND ----------

# ============================================================================
# 2. Nested Document Builders (Exact Silver CUSTOMER_JSON_SCHEMA & PRODUCT_JSON_SCHEMA)
# ============================================================================
CARD_TIERS = ["Normal", "Bronze", "Silver", "Golden"]

def build_customer_doc(row: dict, cid: int, ts_iso: str) -> dict:
    roll   = random.random()
    is_rec = roll < RECOVERABLE_RATE

    email = "" if is_rec else f"customer{cid}@mavenmarket.com"
    phone = f"+1-555-{(cid % 900) + 100:03d}-{(cid * 7 % 9000) + 1000:04d}"
    tier  = clean_str(row.get("member_card"), random.choice(CARD_TIERS))
    city  = clean_str(row.get("customer_city"), "Unknown")

    if is_rec:
        city = f"  {city}  "
        tier = tier.lower()

    return {
        "customer_id":    cid,
        "first_name":     clean_str(row.get("first_name"), f"First{cid}"),
        "last_name":      clean_str(row.get("last_name"), f"Last{cid}"),
        "email":          email,
        "phone":          phone,
        "birthdate":      clean_str(row.get("birthdate"), None),
        "acct_open_date": clean_str(row.get("acct_open_date"), None),
        "loyalty": {
            "tier":   tier,
            "points": random.randint(0, 5000),
        },
        "address": {
            "street":      clean_str(row.get("customer_address"), "Unknown"),
            "city":        city,
            "state":       clean_str(row.get("customer_state_province"), "Unknown"),
            "postal_code": clean_str(row.get("customer_postal_code"), "00000"),
            "country":     clean_str(row.get("customer_country"), "USA"),
        },
        "demographics": {
            "gender":         clean_str(row.get("gender"), "Unknown"),
            "marital_status": clean_str(row.get("marital_status"), "Unknown"),
            "yearly_income":  clean_str(row.get("yearly_income"), "Unknown"),
            "education":      clean_str(row.get("education"), "Unknown"),
            "occupation":     clean_str(row.get("occupation"), "Unknown"),
            "homeowner":      clean_str(row.get("homeowner"), "N").upper() == "Y",
            "total_children": clean_int(row.get("total_children"), 0),
        },
        "updated_at": ts_iso,
    }

def build_corrupt_customer_docs(ts_iso: str) -> list:
    return [
        {
            "customer_id": None,
            "first_name":  f"SyntheticBad{i}",
            "last_name":   "QuarantineTest",
            "email":       f"redact_me_{i}@example.com",
            "phone":       f"+1-555-000-000{i}",
            "birthdate":   "1985-04-12",
            "loyalty":     {"tier": "Bronze", "points": 100},
            "address":     {"street": "999 Secret Ln", "city": "Seattle", "state": "WA", "postal_code": "98101", "country": "USA"},
            "updated_at":  ts_iso,
        }
        for i in range(1, 4)
    ]

def build_product_doc(row: dict, pid: int, ts_iso: str) -> dict:
    roll      = random.random()
    is_unrec  = roll < UNRECOVERABLE_RATE
    is_rec    = not is_unrec and (roll < UNRECOVERABLE_RATE + RECOVERABLE_RATE)

    raw_price = clean_float(row.get("product_retail_price"), 9.99)
    raw_cost  = clean_float(row.get("product_cost"), round(raw_price * 0.6, 2))
    price     = -5.0 if is_unrec else raw_price
    brand     = clean_str(row.get("product_brand"), "Unknown")

    if is_rec:
        brand = f"  {brand}  "

    return {
        "product_id":    pid,
        "product_brand": brand,
        "product_name":  clean_str(row.get("product_name"), f"Product {pid}"),
        "sku":           clean_str(row.get("product_sku"), f"SKU-{pid:05d}"),
        "status":        "DISCONTINUED" if random.random() < 0.02 else "ACTIVE",
        "supplier_id":   f"SUP-{(pid % 25) + 1:03d}",
        "pricing": {
            "retail_price": price,
            "cost":         raw_cost,
            "currency":     "USD",
        },
        "attributes": {
            "recyclable":     clean_int(row.get("recyclable"), 0) == 1,
            "low_fat":        clean_int(row.get("low_fat"), 0) == 1,
            "product_weight": clean_float(row.get("product_weight"), 1.0),
            "units_per_case": random.choice([6, 12, 24]),
        },
        "updated_at": ts_iso,
    }

def _next_id(col, id_field: str) -> int:
    top = col.find_one({id_field: {"$ne": None}}, sort=[(id_field, -1)], projection={id_field: 1})
    return (int(top[id_field]) + 1) if top and top.get(id_field) is not None else 1

def _clear_dir(dir_path: Path):
    if dir_path.exists():
        for p in dir_path.iterdir():
            if p.is_file():
                p.unlink()

# COMMAND ----------

# ============================================================================
# 3. Replay-Safe Watermark Helpers (Separate per Collection, Post-Write Save)
# ============================================================================
def read_watermark(collection_name: str):
    wm_file = WATERMARK_DIR / f"{collection_name}_watermark.json"
    if FORCE_FULL or not wm_file.exists():
        return None
    with open(wm_file, "r", encoding="utf-8") as f:
        return json.load(f).get("last_updated_at")

def save_watermark(collection_name: str, max_updated_at: str, record_count: int):
    wm_file = WATERMARK_DIR / f"{collection_name}_watermark.json"
    payload = {
        "collection":           collection_name,
        "last_updated_at":      max_updated_at,
        "last_run_ts":          RUN_TS,
        "last_extracted_count": record_count,
    }
    with open(wm_file, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

# COMMAND ----------

# ============================================================================
# 4. Seed MongoDB & Extract Incrementally ($gte Safe)
# ============================================================================
try:
    if RUN_MODE in ("seed_and_extract", "seed_only"):
        customers_csv = None
        products_csv  = None

        if "customers" in OVERWRITE_TARGETS or "customers" in APPEND_TARGETS:
            customers_csv = pd.read_csv(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv")
        if "products" in OVERWRITE_TARGETS or "products" in APPEND_TARGETS:
            products_csv = pd.read_csv(f"{RAW_ROOT}/products/MavenMarket_Products.csv")

        for col_name in OVERWRITE_TARGETS:
            col = db[col_name]
            col.drop()

            if col_name == "customers":
                total_c = len(customers_csv)
                docs = [
                    build_customer_doc(
                        row.to_dict(),
                        int(row["customer_id"]),
                        TIE_ISO if idx >= total_c - 6 else BASE_ISO,
                    )
                    for idx, (_, row) in enumerate(customers_csv.iterrows())
                ]
                docs.extend(build_corrupt_customer_docs(TIE_ISO))
            else:
                total_p = len(products_csv)
                docs = [
                    build_product_doc(
                        row.to_dict(),
                        int(row["product_id"]),
                        TIE_ISO if idx >= total_p - 5 else BASE_ISO,
                    )
                    for idx, (_, row) in enumerate(products_csv.iterrows())
                ]

            col.insert_many(docs)
            _clear_dir(LANDING_BASE / f"mongo_{col_name}")
            wm_file = WATERMARK_DIR / f"{col_name}_watermark.json"
            if wm_file.exists():
                wm_file.unlink()

            print(f"[SEED OVERWRITE] {MONGO_DB}.{col_name} -> inserted {len(docs):,} nested document(s)")

        for col_name in APPEND_TARGETS:
            col     = db[col_name]
            curr_wm = read_watermark(col_name)
            upd_ts  = MID_ISO if (curr_wm is not None and curr_wm < MID_ISO) else NOW_ISO

            if col_name == "customers":
                start_id = _next_id(col, "customer_id")
                template_rows = customers_csv.head(5).to_dict("records")
                new_docs = [
                    build_customer_doc(
                        {**tpl, "first_name": f"NewCust{start_id + idx}", "last_name": f"Incr{RUN_TS[-4:]}"},
                        start_id + idx,
                        upd_ts,
                    )
                    for idx, tpl in enumerate(template_rows)
                ]
                col.insert_many(new_docs)

                c101  = list(col.find({"customer_id": 101}, {"customer_id": 1, "loyalty": 1, "address": 1}))
                peers = list(col.find({"customer_id": {"$nin": [None, 101]}}, {"customer_id": 1, "loyalty": 1, "address": 1}).limit(14))
                targets = c101 + peers

                for rec in targets:
                    curr_tier = (rec.get("loyalty") or {}).get("tier", "Normal")
                    next_tier = "Golden" if str(curr_tier).title() != "Golden" else "Silver"
                    curr_city = (rec.get("address") or {}).get("city", "Salem")
                    next_city = "Portland" if curr_city != "Portland" else "Seattle"
                    col.update_one(
                        {"_id": rec["_id"]},
                        {"$set": {
                            "loyalty.tier":   next_tier,
                            "loyalty.points": random.randint(1500, 9000),
                            "address.city":   next_city,
                            "updated_at":     upd_ts,
                        }},
                    )
                print(f"[SEED APPEND] {MONGO_DB}.customers -> +{len(new_docs)} new, {len(targets)} SCD2 updates at {upd_ts}")

            else:
                start_id = _next_id(col, "product_id")
                template_rows = products_csv.head(3).to_dict("records")
                new_docs = [
                    build_product_doc(
                        {
                            **tpl,
                            "product_name": f"{tpl.get('product_name', 'Item')} Incr {start_id + idx}",
                            "product_sku":  f"SKU-INCR-{start_id + idx}",
                        },
                        start_id + idx,
                        upd_ts,
                    )
                    for idx, tpl in enumerate(template_rows)
                ]
                col.insert_many(new_docs)

                existing = list(col.find({"pricing.retail_price": {"$gt": 0}}, {"pricing": 1}).limit(10))
                for rec in existing:
                    old_price = float((rec.get("pricing") or {}).get("retail_price", 10.0))
                    new_price = round(old_price * 1.05, 2)
                    col.update_one(
                        {"_id": rec["_id"]},
                        {"$set": {"pricing.retail_price": new_price, "updated_at": upd_ts}},
                    )
                print(f"[SEED APPEND] {MONGO_DB}.products -> +{len(new_docs)} new, {len(existing)} price updates at {upd_ts}")

    if RUN_MODE in ("seed_and_extract", "extract_only"):
        for col_name in ALL_COLLECTIONS:
            last_wm = read_watermark(col_name)
            if last_wm is None:
                query     = {}
                load_type = "full"
            else:
                query     = {"updated_at": {"$gte": last_wm}}
                load_type = "incr"

            docs = list(db[col_name].find(query).sort([("updated_at", 1), ("_id", 1)]))
            print(f"[EXTRACT] {col_name}: mode={load_type} | watermark={last_wm} | matched={len(docs):,}")

            if not docs:
                continue

            out_dir = LANDING_BASE / f"mongo_{col_name}"
            out_dir.mkdir(parents=True, exist_ok=True)
            out_file = out_dir / f"{col_name}_{load_type}_{RUN_TS}.jsonl"

            max_ts = last_wm
            with open(out_file, "w", encoding="utf-8") as f:
                for doc in docs:
                    doc["_id"] = str(doc["_id"])
                    ts_val = str(doc.get("updated_at") or "")
                    if len(ts_val) >= 10 and ts_val[:4].isdigit() and (max_ts is None or ts_val > max_ts):
                        max_ts = ts_val
                    f.write(json.dumps(doc, default=str) + "\n")

            if max_ts:
                save_watermark(col_name, max_ts, len(docs))

            print(f"[OK] Wrote {len(docs):,} record(s) -> {out_file} | New watermark: {max_ts}")
finally:
    client.close()

# COMMAND ----------


# # COMMAND ----------

# import json
# import os
# import random
# from datetime import datetime, timezone
# import pandas as pd
# from utils.connections import get_mongo_client, clean_str, clean_int, clean_float

# random.seed(42)

# # =========================================================
# # 1. Widgets & MongoDB Connection
# # =========================================================
# dbutils.widgets.text("catalog",      "maven_dev")
# dbutils.widgets.text("secret_scope", "kv-pysparksurvivors")
# dbutils.widgets.text("mongo_db",     "maven_market")

# CATALOG      = dbutils.widgets.get("catalog")
# SECRET_SCOPE = dbutils.widgets.get("secret_scope")
# DB_NAME      = dbutils.widgets.get("mongo_db")

# RAW_ROOT = f"/Volumes/{CATALOG}/landing/raw_files"
# SYN_ROOT = f"/Volumes/{CATALOG}/landing/synthetic_files"

# client = get_mongo_client(dbutils, SECRET_SCOPE)
# client.admin.command("ping")
# db = client[DB_NAME]
# print(f"[OK] Connected to MongoDB Atlas database '{DB_NAME}'")

# # COMMAND ----------

# # =========================================================
# # 2. Build Enriched Nested Customer & Product Documents
# # =========================================================
# customers_df = pd.read_csv(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv")
# products_df  = pd.read_csv(f"{RAW_ROOT}/products/MavenMarket_Products.csv")
# now_iso      = datetime.now(timezone.utc).isoformat()

# customer_docs = []
# for _, row in customers_df.iterrows():
#     cid   = int(row["customer_id"])
#     email = None if random.random() < 0.03 else f"customer{cid}@mavenmarket.com"
#     phone = f"+1-555-{(cid % 900) + 100:03d}-{(cid * 7 % 9000) + 1000:04d}"

#     customer_docs.append({
#         "customer_id":    cid,
#         "first_name":     clean_str(row.get("first_name"), f"First{cid}"),
#         "last_name":      clean_str(row.get("last_name"), f"Last{cid}"),
#         "email":          email,
#         "phone":          phone,
#         "birthdate":      clean_str(row.get("birthdate"), None),
#         "acct_open_date": clean_str(row.get("acct_open_date"), None),
#         "loyalty": {
#             "tier":   clean_str(row.get("member_card"), random.choice(["Normal", "Bronze", "Silver", "Golden"])),
#             "points": random.randint(0, 5000),
#         },
#         "address": {
#             "street":      clean_str(row.get("customer_address"), "Unknown"),
#             "city":        clean_str(row.get("customer_city"), "Unknown"),
#             "state":       clean_str(row.get("customer_state_province"), "Unknown"),
#             "postal_code": clean_str(row.get("customer_postal_code"), "00000"),
#             "country":     clean_str(row.get("customer_country"), "USA"),
#         },
#         "demographics": {
#             "gender":         clean_str(row.get("gender"), "Unknown"),
#             "marital_status": clean_str(row.get("marital_status"), "Unknown"),
#             "yearly_income":  clean_str(row.get("yearly_income"), "Unknown"),
#             "education":      clean_str(row.get("education"), "Unknown"),
#             "occupation":     clean_str(row.get("occupation"), "Unknown"),
#             "homeowner":      clean_str(row.get("homeowner"), "N").upper() == "Y",
#             "total_children": clean_int(row.get("total_children"), 0),
#         },
#         "updated_at": now_iso,
#     })

# product_docs = []
# for _, row in products_df.iterrows():
#     pid       = int(row["product_id"])
#     raw_price = clean_float(row.get("product_retail_price"), 9.99)
#     raw_cost  = clean_float(row.get("product_cost"), round(raw_price * 0.6, 2))
#     price     = -5.0 if random.random() < 0.03 else raw_price

#     product_docs.append({
#         "product_id":    pid,
#         "product_brand": clean_str(row.get("product_brand"), "Unknown"),
#         "product_name":  clean_str(row.get("product_name"), f"Product {pid}"),
#         "sku":           clean_str(row.get("product_sku"), f"SKU-{pid:05d}"),
#         "status":        "DISCONTINUED" if random.random() < 0.02 else "ACTIVE",
#         "supplier_id":   f"SUP-{(pid % 25) + 1:03d}",
#         "pricing": {
#             "retail_price": price,
#             "cost":         raw_cost,
#             "currency":     "USD",
#         },
#         "attributes": {
#             "recyclable":     clean_int(row.get("recyclable"), 0) == 1,
#             "low_fat":        clean_int(row.get("low_fat"), 0) == 1,
#             "product_weight": clean_float(row.get("product_weight"), 1.0),
#             "units_per_case": random.choice([6, 12, 24]),
#         },
#         "updated_at": now_iso,
#     })

# print(f"[OK] Built {len(customer_docs):,} customer docs and {len(product_docs):,} product docs")

# # COMMAND ----------

# # =========================================================
# # 3. Seed MongoDB Atlas & Extract to ADLS (.jsonl)
# # =========================================================
# db["customers"].drop()
# db["products"].drop()
# db["customers"].insert_many(customer_docs)
# db["products"].insert_many(product_docs)

# print(f"[OK] Seeded MongoDB -> customers: {db['customers'].count_documents({}):,}, products: {db['products'].count_documents({}):,}")

# run_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
# collection_targets = {
#     "customers": f"{SYN_ROOT}/mongo_customers",
#     "products":  f"{SYN_ROOT}/mongo_products",
# }

# for coll_name, out_dir in collection_targets.items():
#     os.makedirs(out_dir, exist_ok=True)
#     docs = list(db[coll_name].find({}))

#     out_path = f"{out_dir}/{coll_name}_{run_ts}.jsonl"
#     with open(out_path, "w", encoding="utf-8") as f:
#         for doc in docs:
#             doc["_id"] = str(doc["_id"])
#             f.write(json.dumps(doc) + "\n")

#     print(f"[OK] Extracted {len(docs):,} records -> {out_path}")

# COMMAND ----------



# import json
# import os
# import random
# from datetime import datetime, timezone
# from urllib.parse import quote_plus
# import pandas as pd
# from pymongo import MongoClient

# # Fixed seed for reproducible synthetic defects
# random.seed(42)

# # =========================================================
# # 1. Configuration (Parameterized by Catalog)
# # =========================================================
# dbutils.widgets.text("catalog", "maven_dev")
# CATALOG      = dbutils.widgets.get("catalog")
# RAW_ROOT     = f"/Volumes/{CATALOG}/landing/raw_files"
# SYN_ROOT     = f"/Volumes/{CATALOG}/landing/synthetic_files"
# SECRET_SCOPE = "kv-pysparksurvivors"
# SECRET_KEY   = "mongodb-connectionstring"
# DB_NAME      = "maven_market"

# # =========================================================
# # 2. MongoDB Atlas Connection Helper (RFC 3986 URL-Encoded)
# # =========================================================
# def get_mongo_client():
#     raw_uri = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)
#     prefix, rest       = raw_uri.split("://", 1)
#     creds, host_part   = rest.rsplit("@", 1)
#     username, password = creds.split(":", 1)
#     encoded_uri = f"{prefix}://{quote_plus(username)}:{quote_plus(password)}@{host_part}"
#     return MongoClient(encoded_uri)

# client = get_mongo_client()
# client.admin.command("ping")
# print("[OK] Connected to MongoDB Atlas successfully!")

# db = client[DB_NAME]

# # =========================================================
# # 3. Read Original Seed CSVs from raw_files
# # =========================================================
# customers_df = pd.read_csv(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv")
# products_df  = pd.read_csv(f"{RAW_ROOT}/products/MavenMarket_Products.csv")
# now_iso      = datetime.now(timezone.utc).isoformat()

# # =========================================================
# # 4. Build Nested Customer Documents (~3% DQ Defects)
# # =========================================================
# customer_docs = []
# for _, row in customers_df.iterrows():
#     cid   = int(row["customer_id"])
#     # Inject ~3% null emails for Silver DQ quarantine testing
#     email = None if random.random() < 0.03 else f"customer{cid}@mavenmarket.com"

#     customer_docs.append({
#         "customer_id": cid,
#         "first_name":  str(row.get("first_name", f"First{cid}")),
#         "last_name":   str(row.get("last_name", f"Last{cid}")),
#         "email":       email,
#         "loyalty": {
#             "tier":   str(row.get("member_card", random.choice(["Normal", "Bronze", "Silver", "Golden"]))),
#             "points": random.randint(0, 5000),
#         },
#         "address": {
#             "city":    str(row.get("customer_city", "Unknown")),
#             "state":   str(row.get("customer_state_province", "Unknown")),
#             "country": str(row.get("customer_country", "USA")),
#         },
#         "updated_at": now_iso,
#     })

# # =========================================================
# # 5. Build Nested Product Documents (~3% DQ Defects)
# # =========================================================
# product_docs = []
# for _, row in products_df.iterrows():
#     pid       = int(row["product_id"])
#     raw_price = float(row["product_retail_price"]) if pd.notna(row.get("product_retail_price")) else 9.99
#     raw_cost  = float(row["product_cost"]) if pd.notna(row.get("product_cost")) else round(raw_price * 0.6, 2)
#     # Inject ~3% negative retail prices for Silver DQ quarantine testing
#     price     = -5.0 if random.random() < 0.03 else round(raw_price, 2)

#     product_docs.append({
#         "product_id":    pid,
#         "product_brand": str(row.get("product_brand", "Unknown")),
#         "product_name":  str(row.get("product_name", f"Product {pid}")),
#         "sku":           str(row.get("product_sku", f"SKU-{pid:05d}")),
#         "pricing": {
#             "retail_price": price,
#             "cost":         round(raw_cost, 2),
#             "currency":     "USD",
#         },
#         "attributes": {
#             "recyclable": bool(row.get("recyclable", 0) == 1),
#             "low_fat":    bool(row.get("low_fat", 0) == 1),
#         },
#         "updated_at": now_iso,
#     })

# # =========================================================
# # 6. Seed Collections into MongoDB Atlas
# # =========================================================
# db["customers"].drop()
# db["products"].drop()
# db["customers"].insert_many(customer_docs)
# db["products"].insert_many(product_docs)

# print(f"[OK] Seeded MongoDB -> customers: {db['customers'].count_documents({}):,}, products: {db['products'].count_documents({}):,}")

# # =========================================================
# # 7. Extract Collections to ADLS synthetic_files (.jsonl)
# # =========================================================
# run_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

# collection_targets = {
#     "customers": f"{SYN_ROOT}/mongo_customers",
#     "products":  f"{SYN_ROOT}/mongo_products",
# }

# for coll_name, out_dir in collection_targets.items():
#     os.makedirs(out_dir, exist_ok=True)
#     docs = list(db[coll_name].find({}))

#     out_path = f"{out_dir}/{coll_name}_{run_ts}.jsonl"
#     with open(out_path, "w", encoding="utf-8") as f:
#         for doc in docs:
#             doc["_id"] = str(doc["_id"])
#             f.write(json.dumps(doc) + "\n")

#     print(f"[OK] Extracted {len(docs):,} records -> {out_path}")

# COMMAND ----------

# import json
# import os
# import random
# from datetime import datetime, timezone
# from urllib.parse import quote_plus
# import pandas as pd
# from pymongo import MongoClient

# # Fixed seed for reproducible synthetic defects
# random.seed(42)

# # =========================================================
# # 1. Configuration (Synced to your new Volumes)
# # =========================================================
# RAW_ROOT     = "/Volumes/maven_dev/landing/raw_files"
# SYN_ROOT     = "/Volumes/maven_dev/landing/synthetic_files"
# SECRET_SCOPE = "kv-pysparksurvivors"
# SECRET_KEY   = "mongodb-connectionstring"
# DB_NAME      = "maven_market"

# # =========================================================
# # 2. MongoDB Atlas Connection Helper (RFC 3986 URL-Encoded)
# # =========================================================
# def get_mongo_client():
#     raw_uri = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)
#     prefix, rest       = raw_uri.split("://", 1)
#     creds, host_part   = rest.rsplit("@", 1)
#     username, password = creds.split(":", 1)
#     encoded_uri = f"{prefix}://{quote_plus(username)}:{quote_plus(password)}@{host_part}"
#     return MongoClient(encoded_uri)

# client = get_mongo_client()
# client.admin.command("ping")
# print("[OK] Connected to MongoDB Atlas successfully!")

# db = client[DB_NAME]

# # =========================================================
# # 3. Read Original Seed CSVs from raw_files
# # =========================================================
# customers_df = pd.read_csv(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv")
# products_df  = pd.read_csv(f"{RAW_ROOT}/products/MavenMarket_Products.csv")
# now_iso      = datetime.now(timezone.utc).isoformat()

# # =========================================================
# # 4. Build Nested Customer Documents (~3% DQ Defects)
# # =========================================================
# customer_docs = []
# for _, row in customers_df.iterrows():
#     cid   = int(row["customer_id"])
#     # Inject ~3% null emails for Silver DQ quarantine testing
#     email = None if random.random() < 0.03 else f"customer{cid}@mavenmarket.com"

#     customer_docs.append({
#         "customer_id": cid,
#         "first_name":  str(row.get("first_name", f"First{cid}")),
#         "last_name":   str(row.get("last_name", f"Last{cid}")),
#         "email":       email,
#         "loyalty": {
#             "tier":   str(row.get("member_card", random.choice(["Normal", "Bronze", "Silver", "Golden"]))),
#             "points": random.randint(0, 5000),
#         },
#         "address": {
#             "city":    str(row.get("customer_city", "Unknown")),
#             "state":   str(row.get("customer_state_province", "Unknown")),
#             "country": str(row.get("customer_country", "USA")),
#         },
#         "updated_at": now_iso,
#     })

# # =========================================================
# # 5. Build Nested Product Documents (~3% DQ Defects)
# # =========================================================
# product_docs = []
# for _, row in products_df.iterrows():
#     pid       = int(row["product_id"])
#     raw_price = float(row["product_retail_price"]) if pd.notna(row.get("product_retail_price")) else 9.99
#     raw_cost  = float(row["product_cost"]) if pd.notna(row.get("product_cost")) else round(raw_price * 0.6, 2)
#     # Inject ~3% negative retail prices for Silver DQ quarantine testing
#     price     = -5.0 if random.random() < 0.03 else round(raw_price, 2)

#     product_docs.append({
#         "product_id":    pid,
#         "product_brand": str(row.get("product_brand", "Unknown")),
#         "product_name":  str(row.get("product_name", f"Product {pid}")),
#         "sku":           str(row.get("product_sku", f"SKU-{pid:05d}")),
#         "pricing": {
#             "retail_price": price,
#             "cost":         round(raw_cost, 2),
#             "currency":     "USD",
#         },
#         "attributes": {
#             "recyclable": bool(row.get("recyclable", 0) == 1),
#             "low_fat":    bool(row.get("low_fat", 0) == 1),
#         },
#         "updated_at": now_iso,
#     })

# # =========================================================
# # 6. Seed Collections into MongoDB Atlas
# # =========================================================
# db["customers"].drop()
# db["products"].drop()
# db["customers"].insert_many(customer_docs)
# db["products"].insert_many(product_docs)

# print(f"[OK] Seeded MongoDB -> customers: {db['customers'].count_documents({}):,}, products: {db['products'].count_documents({}):,}")

# # =========================================================
# # 7. Extract Collections to ADLS synthetic_files (.jsonl)
# # =========================================================
# run_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

# collection_targets = {
#     "customers": f"{SYN_ROOT}/mongo_customers",
#     "products":  f"{SYN_ROOT}/mongo_products",
# }

# for coll_name, out_dir in collection_targets.items():
#     os.makedirs(out_dir, exist_ok=True)
#     docs = list(db[coll_name].find({}))

#     out_path = f"{out_dir}/{coll_name}_{run_ts}.jsonl"
#     with open(out_path, "w", encoding="utf-8") as f:
#         for doc in docs:
#             doc["_id"] = str(doc["_id"])
#             f.write(json.dumps(doc) + "\n")

#     print(f"[OK] Extracted {len(docs):,} records -> {out_path}")