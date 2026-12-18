# Databricks notebook source
# Databricks notebook source
import os
import sys
from pathlib import Path
from pyspark.sql import functions as F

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
from utils.connections import get_kafka_jaas_config

# ============================================================================
# 1. Widgets, Mode Detection & Environment Isolation
# ============================================================================
dbutils.widgets.dropdown("catalog",          "maven_dev",           ["maven_dev", "maven_test", "maven_prod"])
dbutils.widgets.text("secret_scope",         "kv-pysparksurvivors3")
dbutils.widgets.text("topic_orders",         "online-orders")
dbutils.widgets.text("topic_inventory",      "inventory-events")
dbutils.widgets.dropdown("trigger_mode",     "available_now",       ["available_now", "continuous"])
dbutils.widgets.dropdown("starting_offsets", "earliest",            ["earliest", "latest"])
dbutils.widgets.text("trigger_interval",     "10 seconds")

CATALOG          = dbutils.widgets.get("catalog").strip()
SECRET_SCOPE     = dbutils.widgets.get("secret_scope").strip()
TOPIC_ORDERS     = dbutils.widgets.get("topic_orders").strip()
TOPIC_INVENTORY  = dbutils.widgets.get("topic_inventory").strip()
TRIGGER_MODE     = dbutils.widgets.get("trigger_mode").strip()
STARTING_OFFSETS = dbutils.widgets.get("starting_offsets").strip()
TRIGGER_INTERVAL = dbutils.widgets.get("trigger_interval").strip()

try:
    tags = dbutils.notebook.entry_point.getDbutils().notebook().getContext().safeToJson()
    IS_JOB = '"jobId"' in tags
except Exception:
    IS_JOB = False

if IS_JOB and TRIGGER_MODE != "available_now":
    raise ValueError(
        f"Job-mode guard: trigger_mode='{TRIGGER_MODE}' is not allowed in a Job. "
        "Set trigger_mode='available_now'."
    )

LANDING_BASE    = f"/Volumes/{CATALOG}/landing/synthetic_files"
CHECKPOINT_BASE = f"/Volumes/{CATALOG}/landing/_checkpoints/kafka_to_adls"

BOOTSTRAP_SERVERS, JAAS_CONFIG = get_kafka_jaas_config(dbutils, SECRET_SCOPE)

STREAMS = [
    {"topic": TOPIC_ORDERS,    "folder": "kafka_online_orders"},
    {"topic": TOPIC_INVENTORY, "folder": "kafka_inventory_events"},
]

print(
    f"[OK] Catalog: '{CATALOG}' | Mode: {'JOB' if IS_JOB else 'INTERACTIVE'} | "
    f"Trigger: {TRIGGER_MODE} | Starting offsets: {STARTING_OFFSETS}"
)

# COMMAND ----------

# ============================================================================
# 2. Start & Drain Kafka -> ADLS Streams (Full Metadata Preserved)
# ============================================================================
queries = []

for cfg in STREAMS:
    topic           = cfg["topic"]
    folder          = cfg["folder"]
    output_path     = f"{LANDING_BASE}/{folder}"
    checkpoint_path = f"{CHECKPOINT_BASE}/{folder}"

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", JAAS_CONFIG)
        .option("subscribe", topic)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("failOnDataLoss", "true")
        .load()
    )

    payload_df = raw_df.select(
        F.col("key").cast("string").alias("event_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )

    writer = (
        payload_df.writeStream
        .format("json")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .option("path", output_path)
    )

    if TRIGGER_MODE == "available_now":
        print(f"[DRAINING] '{topic}' -> {output_path} (availableNow=True)")
        q = writer.trigger(availableNow=True).start()
    else:
        print(f"[STREAMING] '{topic}' -> {output_path} (processingTime='{TRIGGER_INTERVAL}')")
        q = writer.trigger(processingTime=TRIGGER_INTERVAL).start()

    queries.append((cfg, q))

if TRIGGER_MODE == "available_now":
    errors = []
    for cfg, q in queries:
        try:
            q.awaitTermination()
            rows = sum((p.get("numInputRows") or 0) for p in (q.recentProgress or []))
            print(f"[COMPLETE] '{cfg['topic']}' -> {cfg['folder']} ({rows} row(s) drained)")
        except Exception as e:
            errors.append(f"{cfg['topic']}: {e}")

    if errors:
        raise RuntimeError("Kafka to ADLS stream failure(s): " + " | ".join(errors))

# COMMAND ----------






# # =========================================================
# # 1. Widgets & Parameterized Configuration
# # =========================================================
# dbutils.widgets.text("catalog",          "maven_dev")
# dbutils.widgets.text("secret_scope",     "kv-pysparksurvivors")
# dbutils.widgets.text("topic_orders",     "online-orders")
# dbutils.widgets.text("topic_inventory",  "inventory-events")
# dbutils.widgets.text("trigger_interval", "10 seconds")

# CATALOG          = dbutils.widgets.get("catalog")
# SECRET_SCOPE     = dbutils.widgets.get("secret_scope")
# TOPIC_ORDERS     = dbutils.widgets.get("topic_orders")
# TOPIC_INVENTORY  = dbutils.widgets.get("topic_inventory")
# TRIGGER_INTERVAL = dbutils.widgets.get("trigger_interval")

# LANDING_ROOT    = f"/Volumes/{CATALOG}/landing/synthetic_files"
# CHECKPOINT_ROOT = f"/Volumes/{CATALOG}/landing/_checkpoints/kafka_to_adls"

# BOOTSTRAP_SERVERS, JAAS_CONFIG = get_kafka_jaas_config(dbutils, SECRET_SCOPE)

# KAFKA_TOPICS = [
#     {"folder": "kafka_online_orders",    "topic": TOPIC_ORDERS},
#     {"folder": "kafka_inventory_events", "topic": TOPIC_INVENTORY},
# ]

# # COMMAND ----------

# # =========================================================
# # 2. Stream Raw Kafka Payloads As-Is to ADLS
# # =========================================================
# queries = []
# for cfg in KAFKA_TOPICS:
#     out_path = f"{LANDING_ROOT}/{cfg['folder']}"
#     chk_path = f"{CHECKPOINT_ROOT}/{cfg['folder']}"

#     raw_stream = (
#         spark.readStream
#         .format("kafka")
#         .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
#         .option("kafka.security.protocol", "SASL_SSL")
#         .option("kafka.sasl.mechanism", "PLAIN")
#         .option("kafka.sasl.jaas.config", JAAS_CONFIG)
#         .option("subscribe", cfg["topic"])
#         .option("startingOffsets", "earliest")
#         .option("failOnDataLoss", "false")
#         .load()
#         .select(F.col("value").cast("string").alias("value"))
#     )

#     q = (
#         raw_stream.writeStream
#         .format("text")
#         .option("checkpointLocation", chk_path)
#         .outputMode("append")
#         .trigger(processingTime=TRIGGER_INTERVAL)
#         .start(out_path)
#     )
#     queries.append(q)
#     print(f"[STREAMING] '{cfg['topic']}' -> {out_path} (every {TRIGGER_INTERVAL})")



# COMMAND ----------


# # =========================================================
# # 3. Stop Both Kafka -> ADLS Streams Cleanly
# # =========================================================
# for q in queries:
#     if q.isActive:
#         q.stop()
# print("[STOPPED] All Kafka -> ADLS streams stopped.")