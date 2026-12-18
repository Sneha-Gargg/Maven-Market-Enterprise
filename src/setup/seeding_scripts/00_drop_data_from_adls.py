# Databricks notebook source
# MAGIC %pip install -q pymongo confluent-kafka

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------


# COMMAND ----------

import os
import re
import sys
from pathlib import Path
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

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
from utils.connections import get_mongo_client, get_kafka_jaas_config

# ============================================================================
# 1. Widgets & Production Safety Guard
# ============================================================================
dbutils.widgets.dropdown("catalog",           "maven_dev",                     ["maven_dev", "maven_test", "maven_prod"])
dbutils.widgets.dropdown("confirm_delete",    "NO",                            ["NO", "YES"])
dbutils.widgets.dropdown("clean_adls",        "YES",                           ["YES", "NO"])
dbutils.widgets.dropdown("clean_mongo",       "YES",                           ["YES", "NO"])
dbutils.widgets.dropdown("clean_kafka",       "YES",                           ["YES", "NO"])
dbutils.widgets.text("secret_scope",          "kv-pysparksurvivors")
dbutils.widgets.text("mongo_db",              "maven_market")
dbutils.widgets.text("mongo_collections",     "customers,products")
dbutils.widgets.text("kafka_topics",          "online-orders,inventory-events")

CATALOG           = dbutils.widgets.get("catalog").strip()
CONFIRM_DELETE    = dbutils.widgets.get("confirm_delete").strip()
CLEAN_ADLS        = dbutils.widgets.get("clean_adls") == "YES"
CLEAN_MONGO       = dbutils.widgets.get("clean_mongo") == "YES"
CLEAN_KAFKA       = dbutils.widgets.get("clean_kafka") == "YES"
SECRET_SCOPE      = dbutils.widgets.get("secret_scope").strip()
MONGO_DB          = dbutils.widgets.get("mongo_db").strip()
MONGO_COLLECTIONS = [c.strip() for c in dbutils.widgets.get("mongo_collections").split(",") if c.strip()]
KAFKA_TOPICS      = [t.strip() for t in dbutils.widgets.get("kafka_topics").split(",") if t.strip()]

if CATALOG == "maven_prod" or "prod" in MONGO_DB.lower() or any("prod" in t.lower() for t in KAFKA_TOPICS):
    raise PermissionError("Production cleanup is prohibited.")

if CONFIRM_DELETE != "YES":
    raise ValueError("Cleanup aborted: set confirm_delete='YES' to proceed.")

SYNTHETIC_PATH  = f"/Volumes/{CATALOG}/landing/synthetic_files"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/landing/_checkpoints"

print(
    f"[WARN] Cleanup target -> Catalog: {CATALOG} | "
    f"ADLS: {CLEAN_ADLS} | MongoDB: {CLEAN_MONGO} ({MONGO_DB}) | Kafka: {CLEAN_KAFKA} ({KAFKA_TOPICS})"
)

# COMMAND ----------

# ============================================================================
# 2. Safe Recursive Cleanup — ADLS Volumes (raw_files is never touched)
# ============================================================================
if CLEAN_ADLS:
    for target_path in [SYNTHETIC_PATH, CHECKPOINT_PATH]:
        try:
            items = dbutils.fs.ls(target_path)
            for item in items:
                dbutils.fs.rm(item.path, recurse=True)
                print(f"[DELETED ADLS] {item.path}")
        except Exception as e:
            print(f"[SKIP ADLS] {target_path}: {e}")
else:
    print("[SKIP] ADLS cleanup disabled.")

# COMMAND ----------

# ============================================================================
# 3. Safe Cleanup — MongoDB Collections
# ============================================================================
if CLEAN_MONGO:
    client = get_mongo_client(dbutils, SECRET_SCOPE)
    try:
        db = client[MONGO_DB]
        for col_name in MONGO_COLLECTIONS:
            res = db[col_name].delete_many({})
            print(f"[DELETED MONGO] {MONGO_DB}.{col_name} -> {res.deleted_count:,} document(s) removed")
    finally:
        client.close()
else:
    print("[SKIP] MongoDB cleanup disabled.")

# COMMAND ----------

# ============================================================================
# 4. Safe Cleanup — Confluent Kafka Topics (Purge Records up to High Watermark)
# ============================================================================
if CLEAN_KAFKA:
    bootstrap_servers, jaas_config = get_kafka_jaas_config(dbutils, SECRET_SCOPE)
    user_match = re.search(r'username="([^"]+)"', jaas_config)
    pass_match = re.search(r'password="([^"]+)"', jaas_config)
    if not user_match or not pass_match:
        raise ValueError("Could not parse Kafka API key/secret from JAAS config.")

    kafka_conf = {
        "bootstrap.servers": bootstrap_servers,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms":   "PLAIN",
        "sasl.username":     user_match.group(1),
        "sasl.password":     pass_match.group(1),
    }

    admin    = AdminClient(kafka_conf)
    consumer = Consumer({**kafka_conf, "group.id": f"cleanup-{CATALOG}"})

    try:
        metadata = consumer.list_topics(timeout=15)
        for topic in KAFKA_TOPICS:
            if topic not in metadata.topics:
                print(f"[SKIP KAFKA] Topic '{topic}' not found.")
                continue

            partitions = metadata.topics[topic].partitions.keys()
            records_to_delete = []
            for p in partitions:
                tp = TopicPartition(topic, p)
                low, high = consumer.get_watermark_offsets(tp, timeout=10)
                if high > low:
                    records_to_delete.append(TopicPartition(topic, p, high))

            if not records_to_delete:
                print(f"[OK KAFKA] Topic '{topic}' is already empty.")
                continue

            futures = admin.delete_records(records_to_delete)
            for tp, fut in futures.items():
                try:
                    res = fut.result()
                    print(f"[DELETED KAFKA] {tp.topic}[p={tp.partition}] purged up to offset {res.low_watermark}")
                except Exception as e:
                    print(f"[ERROR KAFKA] {tp.topic}[p={tp.partition}]: {e}")
    finally:
        consumer.close()
else:
    print("[SKIP] Kafka cleanup disabled.")

print(f"\n[OK] Full cleanup completed for '{CATALOG}'.")

# COMMAND ----------


# # COMMAND ----------

# import os
# import re
# import sys
# from pathlib import Path
# from confluent_kafka import Consumer, TopicPartition
# from confluent_kafka.admin import AdminClient

# SCRIPT_DIR = Path(os.getcwd())
# if str(SCRIPT_DIR) not in sys.path:
#     sys.path.insert(0, str(SCRIPT_DIR))

# from utils.connections import get_mongo_client, get_kafka_jaas_config

# # ============================================================================
# # 1. Widgets & Production Safety Guard
# # ============================================================================
# dbutils.widgets.dropdown("catalog",         "maven_dev",           ["maven_dev", "maven_test", "maven_prod"])
# dbutils.widgets.dropdown("confirm_delete",  "NO",                  ["NO", "YES"])
# dbutils.widgets.dropdown("clean_adls",      "YES",                 ["YES", "NO"])
# dbutils.widgets.dropdown("clean_mongo",     "YES",                 ["YES", "NO"])
# dbutils.widgets.dropdown("clean_kafka",     "YES",                 ["YES", "NO"])
# dbutils.widgets.text("secret_scope",        "kv-pysparksurvivors")
# dbutils.widgets.text("mongo_db",            "maven_market")
# dbutils.widgets.text("mongo_collections",   "customers,products")
# dbutils.widgets.text("kafka_topics",        "online-orders,inventory-events")

# CATALOG           = dbutils.widgets.get("catalog").strip()
# CONFIRM_DELETE    = dbutils.widgets.get("confirm_delete").strip()
# CLEAN_ADLS        = dbutils.widgets.get("clean_adls") == "YES"
# CLEAN_MONGO       = dbutils.widgets.get("clean_mongo") == "YES"
# CLEAN_KAFKA       = dbutils.widgets.get("clean_kafka") == "YES"
# SECRET_SCOPE      = dbutils.widgets.get("secret_scope").strip()
# MONGO_DB          = dbutils.widgets.get("mongo_db").strip()
# MONGO_COLLECTIONS = [c.strip() for c in dbutils.widgets.get("mongo_collections").split(",") if c.strip()]
# KAFKA_TOPICS      = [t.strip() for t in dbutils.widgets.get("kafka_topics").split(",") if t.strip()]

# # Mandatory production safeguards
# if CATALOG == "maven_prod" or "prod" in MONGO_DB.lower() or any("prod" in t.lower() for t in KAFKA_TOPICS):
#     raise PermissionError("Production cleanup is prohibited.")

# if CONFIRM_DELETE != "YES":
#     raise ValueError("Cleanup aborted: set confirm_delete='YES' to proceed.")

# SYNTHETIC_PATH  = f"/Volumes/{CATALOG}/landing/synthetic_files"
# CHECKPOINT_PATH = f"/Volumes/{CATALOG}/landing/_checkpoints"

# print(
#     f"[WARN] Cleanup target -> Catalog: {CATALOG} | "
#     f"ADLS: {CLEAN_ADLS} | MongoDB: {CLEAN_MONGO} ({MONGO_DB}) | Kafka: {CLEAN_KAFKA} ({KAFKA_TOPICS})"
# )

# # COMMAND ----------

# # ============================================================================
# # 2. Safe Recursive Cleanup — ADLS Volumes (Dev / Test Only)
# # ============================================================================
# if CLEAN_ADLS:
#     for target_path in [SYNTHETIC_PATH, CHECKPOINT_PATH]:
#         try:
#             items = dbutils.fs.ls(target_path)
#             for item in items:
#                 dbutils.fs.rm(item.path, recurse=True)
#                 print(f"[DELETED ADLS] {item.path}")
#         except Exception as e:
#             print(f"[SKIP ADLS] {target_path}: {e}")
# else:
#     print("[SKIP] ADLS cleanup disabled.")

# # COMMAND ----------

# # ============================================================================
# # 3. Safe Cleanup — MongoDB Collections
# # ============================================================================
# if CLEAN_MONGO:
#     client = get_mongo_client(dbutils, SECRET_SCOPE)
#     try:
#         db = client[MONGO_DB]
#         for col_name in MONGO_COLLECTIONS:
#             res = db[col_name].delete_many({})
#             print(f"[DELETED MONGO] {MONGO_DB}.{col_name} -> {res.deleted_count} document(s) removed")
#     finally:
#         client.close()
# else:
#     print("[SKIP] MongoDB cleanup disabled.")

# # COMMAND ----------

# # ============================================================================
# # 4. Safe Cleanup — Confluent Kafka Topics (Purge Records up to High Watermark)
# # ============================================================================
# if CLEAN_KAFKA:
#     bootstrap_servers, jaas_config = get_kafka_jaas_config(dbutils, SECRET_SCOPE)
#     user_match = re.search(r'username="([^"]+)"', jaas_config)
#     pass_match = re.search(r'password="([^"]+)"', jaas_config)
#     if not user_match or not pass_match:
#         raise ValueError("Could not parse Kafka API key/secret from JAAS config.")

#     kafka_conf = {
#         "bootstrap.servers": bootstrap_servers,
#         "security.protocol": "SASL_SSL",
#         "sasl.mechanisms":   "PLAIN",
#         "sasl.username":     user_match.group(1),
#         "sasl.password":     pass_match.group(1),
#     }

#     admin    = AdminClient(kafka_conf)
#     consumer = Consumer({**kafka_conf, "group.id": f"cleanup-{CATALOG}"})

#     try:
#         metadata = consumer.list_topics(timeout=15)
#         for topic in KAFKA_TOPICS:
#             if topic not in metadata.topics:
#                 print(f"[SKIP KAFKA] Topic '{topic}' not found.")
#                 continue

#             partitions = metadata.topics[topic].partitions.keys()
#             records_to_delete = []
#             for p in partitions:
#                 tp = TopicPartition(topic, p)
#                 low, high = consumer.get_watermark_offsets(tp, timeout=10)
#                 if high > low:
#                     records_to_delete.append(TopicPartition(topic, p, high))

#             if not records_to_delete:
#                 print(f"[OK KAFKA] Topic '{topic}' is already empty.")
#                 continue

#             futures = admin.delete_records(records_to_delete)
#             for tp, fut in futures.items():
#                 try:
#                     res = fut.result()
#                     print(f"[DELETED KAFKA] {tp.topic}[p={tp.partition}] purged up to offset {res.low_watermark}")
#                 except Exception as e:
#                     print(f"[ERROR KAFKA] {tp.topic}[p={tp.partition}]: {e}")
#     finally:
#         consumer.close()
# else:
#     print("[SKIP] Kafka cleanup disabled.")

# print(f"\n[OK] Full cleanup completed for '{CATALOG}'.")

# COMMAND ----------

# # Databricks notebook source
# # =========================================================
# # 1. Widgets & Configuration
# # =========================================================
# dbutils.widgets.dropdown("catalog","maven_dev", ["maven_dev", "maven_test", "maven_prod"])
# dbutils.widgets.dropdown("confirm_delete", "NO",["NO", "YES"])

# CATALOG        = dbutils.widgets.get("catalog")
# CONFIRM_DELETE = dbutils.widgets.get("confirm_delete") == "YES"
# LANDING_BASE   = f"/Volumes/{CATALOG}/landing"

# # Only generated data and checkpoints (raw_files is never touched)
# target_paths = [
#     f"{LANDING_BASE}/synthetic_files",
#     f"{LANDING_BASE}/_checkpoints",
# ]

# print(f"Target Catalog: {CATALOG}")
# print(f"Confirm Delete: {CONFIRM_DELETE}")

# # COMMAND ----------

# # =========================================================
# # 2. Execute Cleanup (or Dry Run)
# # =========================================================
# if not CONFIRM_DELETE:
#     print("[DRY RUN] No files were deleted. Set 'confirm_delete' widget to YES to wipe:")
#     for path in target_paths:
#         print(f"  - {path}")
# else:
#     for path in target_paths:
#         try:
#             dbutils.fs.rm(path, recurse=True)
#             print(f"[DELETED] {path}")
#         except Exception as e:
#             print(f"[SKIP] {path} ({e})")

#     dbutils.fs.mkdirs(f"{LANDING_BASE}/synthetic_files")
#     dbutils.fs.mkdirs(f"{LANDING_BASE}/_checkpoints")
#     print(f"\n[OK] Reset complete for '{CATALOG}'. raw_files was not touched.")