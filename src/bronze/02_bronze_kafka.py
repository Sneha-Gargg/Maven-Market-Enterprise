# Databricks notebook source
# Databricks notebook source
import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    TimestampType,
)

CATALOG = (
    spark.conf.get("catalog", "")
    or spark.conf.get("pipelines.catalog", "")
    or "maven_dev"
).strip()

LANDING_BASE = (
    spark.conf.get("landing_path", "").strip()
    or f"/Volumes/{CATALOG}/landing/synthetic_files"
)

BATCH_ID_CONF = spark.conf.get("batch_id", "").strip()

# Explicit envelope schema written by 04_kafka_to_adls.py (includes _rescued_data for explicit-schema cloudFiles)
KAFKA_ENVELOPE_SCHEMA = StructType([
    StructField("event_key",       StringType(),    True),
    StructField("raw_payload",     StringType(),    True),
    StructField("kafka_topic",     StringType(),    True),
    StructField("kafka_partition", IntegerType(),   True),
    StructField("kafka_offset",    LongType(),      True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("_rescued_data",   StringType(),    True),
])

def _read_kafka_landing(folder_name: str, source_name: str):
    source_path = f"{LANDING_BASE}/{folder_name}"
    batch_expr = (
        F.lit(BATCH_ID_CONF)
        if BATCH_ID_CONF
        else F.concat(
            F.lit(f"{source_name}_{CATALOG}_"),
            F.date_format(F.current_timestamp(), "yyyyMMdd_HHmmss"),
        )
    )

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("rescuedDataColumn", "_rescued_data")
        # addNewColumns is not supported with an explicit schema; rescue mode sends unexpected fields to _rescued_data
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .schema(KAFKA_ENVELOPE_SCHEMA)
        .load(source_path)
        .withColumn("event_id",       F.get_json_object("raw_payload", "$.event_id"))
        .withColumn("_ingest_ts",     F.current_timestamp())
        .withColumn("_source_file",   F.col("_metadata.file_path"))
        .withColumn("_file_mod_ts",   F.col("_metadata.file_modification_time"))
        .withColumn("_source_system", F.lit(source_name))
        .withColumn("_batch_id",      batch_expr)
    )

@dlt.table(
    name="bronze.kafka_online_orders",
    comment="Raw Kafka online-orders events with full topic/partition/offset and batch lineage",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def bronze_kafka_online_orders():
    return _read_kafka_landing("kafka_online_orders", "confluent_kafka")

@dlt.table(
    name="bronze.kafka_inventory_events",
    comment="Raw Kafka inventory-events with full topic/partition/offset and batch lineage",
    table_properties={
        "quality": "bronze",
        "pipelines.autoOptimize.managed": "true",
    },
)
def bronze_kafka_inventory_events():
    return _read_kafka_landing("kafka_inventory_events", "confluent_kafka")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SELECT * FROM maven_dev.bronze.csv_calendar;
# MAGIC -- SELECT * FROM maven_dev.bronze.csv_product_family_map;
# MAGIC -- SELECT * FROM maven_dev.bronze.csv_promotions;
# MAGIC -- SELECT * FROM maven_dev.bronze.csv_regions;
# MAGIC -- SELECT * FROM maven_dev.bronze.csv_returns;
# MAGIC -- SELECT * FROM maven_dev.bronze.csv_stores;
# MAGIC -- SELECT * FROM maven_dev.bronze.csv_transactions;
# MAGIC -- SELECT * FROM maven_dev.bronze.json_order_amendments;
# MAGIC -- SELECT * FROM maven_dev.bronze.kafka_inventory_events;
# MAGIC -- SELECT * FROM maven_dev.bronze.kafka_online_orders;
# MAGIC -- SELECT * FROM maven_dev.bronze.mongo_customers;
# MAGIC -- SELECT * FROM maven_dev.bronze.mongo_products;