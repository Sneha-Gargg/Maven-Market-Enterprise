# Databricks notebook source
"""Bronze, Silver and dashboard-grain Gold for the dedicated live Kafka update."""
import sys
from pathlib import Path

import dlt
from pyspark.sql import Window, functions as F

sys.path.insert(0, str(Path(spark.conf.get("repo_root")) / "src/silver"))
from transforms import build_order_headers, repair_inventory_audit, repair_unified_orders

LANDING = spark.conf.get("landing_path")
ENVELOPE = """event_key STRING, raw_payload STRING, kafka_topic STRING,
            kafka_partition INT, kafka_offset BIGINT, kafka_timestamp TIMESTAMP, landed_at TIMESTAMP"""


def bronze(folder):
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("rescuedDataColumn", "_rescued_data")
            .schema(ENVELOPE).load(f"{LANDING}/{folder}")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingest_ts", F.col("landed_at"))
            .withColumn("_batch_id", F.col("landed_at").cast("string")))


@dlt.table(name="bronze.live_kafka_orders")
def live_raw_orders():
    return bronze("orders")


@dlt.table(name="bronze.live_kafka_inventory")
def live_raw_inventory():
    return bronze("inventory")


@dlt.view(name="v_live_order_checks")
def order_checks():
    raw = dlt.read("bronze.live_kafka_orders")
    return repair_unified_orders(raw, raw.limit(0))


@dlt.view(name="v_live_inventory_checks")
def inventory_checks():
    return repair_inventory_audit(dlt.read("bronze.live_kafka_inventory"))


def latest_per_key(df, key):
    order = Window.partitionBy(key).orderBy(
        F.desc("event_ts"), F.desc("kafka_timestamp"), F.desc("event_id"),
        F.desc("kafka_partition"), F.desc("kafka_offset"),
    )
    return df.withColumn("ordinal", F.row_number().over(order)).where("ordinal = 1").drop("ordinal")


@dlt.table(name="silver.live_kafka_orders")
def live_orders():
    valid = dlt.read("v_live_order_checks").where(F.size("_error_reasons") == 0)
    latest = latest_per_key(latest_per_key(valid, "event_id"), "order_id")
    latest = (latest.withColumn("is_late", F.col("_ingest_ts") > F.col("event_ts") + F.expr("INTERVAL 10 MINUTES"))
              .withColumn("_silver_processed_ts", F.current_timestamp()))
    return build_order_headers(latest).select("order_id", "event_ts", "event_type", "gross_order_value")


@dlt.table(name="silver.live_kafka_inventory")
def live_inventory():
    valid = dlt.read("v_live_inventory_checks").where(F.size("_error_reasons") == 0)
    return latest_per_key(valid, "event_id").select("event_id", "event_ts", "qty_delta")


@dlt.table(name="silver.live_kafka_quality")
def live_quality():
    def checked(view, feed):
        df = dlt.read(view)
        return df.select(
            F.lit(feed).alias("feed"), "kafka_topic", "kafka_partition", "kafka_offset",
            "kafka_timestamp", "event_ts", "_source_file", F.col("_batch_id").cast("timestamp").alias("landed_at"),
            (F.size("_error_reasons") == 0).alias("is_valid"),
            (F.col("kafka_topic").isNull() | F.col("kafka_partition").isNull()
             | F.col("kafka_offset").isNull() | F.col("kafka_timestamp").isNull()
             | F.col("_batch_id").isNull()).alias("critical_failure"),
            F.concat_ws("; ", "_error_reasons").alias("rejection_reason"),
        )
    return checked("v_live_order_checks", "Orders").unionByName(checked("v_live_inventory_checks", "Inventory"))


@dlt.table(name="gold.live_kafka_candidate")
def live_candidate():
    orders = dlt.read("silver.live_kafka_orders").where("event_type <> 'order_cancelled'")
    inventory = dlt.read("silver.live_kafka_inventory")
    order_totals = (
        orders.groupBy(F.date_trunc("minute", "event_ts").alias("minute_utc"))
        .agg(F.count("*").alias("record_count"), F.sum("gross_order_value").alias("gross_order_value"),
             F.max("event_ts").alias("latest_event_ts"))
        .select(F.lit("Orders").alias("feed"), "minute_utc", "record_count", "gross_order_value",
                F.lit(None).cast("bigint").alias("quantity_delta"), "latest_event_ts")
    )
    inventory_totals = (
        inventory.groupBy(F.date_trunc("minute", "event_ts").alias("minute_utc"))
        .agg(F.count("*").alias("record_count"), F.sum("qty_delta").alias("quantity_delta"),
             F.max("event_ts").alias("latest_event_ts"))
        .select(F.lit("Inventory").alias("feed"), "minute_utc", "record_count",
                F.lit(None).cast("decimal(28,2)").alias("gross_order_value"), "quantity_delta", "latest_event_ts")
    )
    return order_totals.unionByName(inventory_totals)
