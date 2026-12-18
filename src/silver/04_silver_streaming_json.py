# Databricks notebook source
# Databricks notebook source
import os
import sys
import dlt

_repo_root = spark.conf.get("repo_root", "").strip()
for _p in [
    os.getcwd(),
    os.path.join(os.getcwd(), "src", "silver"),
    os.path.join(_repo_root, "src", "silver") if _repo_root else "",
]:
    if _p and os.path.exists(_p) and _p not in sys.path:
        sys.path.insert(0, _p)

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from transforms import (
    INV_JSON_SCHEMA,
    repair_unified_orders,
    build_order_headers,
    build_order_lines,
    build_order_promos,
    repair_inventory_audit,
    to_quarantine,
)

# ==============================================================================
# 10 & 11. Unified Online Orders (kafka_online_orders + json_order_amendments)
# ==============================================================================
@dlt.view(name="v_silver_orders_repaired")
def v_silver_orders_repaired():
    return repair_unified_orders(
        dlt.read("bronze.kafka_online_orders"),
        dlt.read("bronze.json_order_amendments"),
    )

@dlt.table(
    name="silver.order_events",
    comment="Deduplicated unified online order & amendment events with full Kafka lineage",
    cluster_by=["order_id", "event_ts"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "has_event_id": "event_id IS NOT NULL AND trim(event_id) != ''",
    "has_event_type": "event_type IS NOT NULL AND trim(event_type) != ''",
    "has_order_id": "order_id IS NOT NULL",
    "valid_event_time": "event_ts IS NOT NULL",
    "non_empty_items": "event_type = 'order_cancelled' OR (items IS NOT NULL AND size(items) > 0)",
    "valid_item_fields": "event_type = 'order_cancelled' OR NOT exists(items, i -> i IS NULL OR i.product_id IS NULL OR trim(i.product_id) = '' OR i.qty IS NULL OR i.qty <= 0 OR i.unit_price IS NULL OR i.unit_price <= 0)"
})
def silver_order_events():
    w_evt = Window.partitionBy("event_id").orderBy(F.col("_ingest_ts").asc())
    return (
        dlt.read("v_silver_orders_repaired")
        .filter(F.size("_error_reasons") == 0)
        .withColumn("_rn", F.row_number().over(w_evt)).filter("_rn = 1")
        .drop(
            "_rn", "_corrupt", "has_missing_item_product", "has_invalid_item",
            "_error_reasons", "extracted_event_id", "extracted_event_type", "raw_payload"
        )
        .withColumn("is_late", F.col("_ingest_ts") > F.col("event_ts") + F.expr("INTERVAL 10 MINUTES"))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )

@dlt.view(name="v_silver_order_latest")
def v_silver_order_latest():
    w_latest = Window.partitionBy("order_id").orderBy(F.col("event_ts").desc(), F.col("_ingest_ts").desc())
    return dlt.read("silver.order_events").withColumn("_rn", F.row_number().over(w_latest)).filter("_rn = 1").drop("_rn")

@dlt.table(
    name="silver.order_headers",
    comment="Latest-state order headers (grain: order_id)",
    cluster_by=["order_id"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
def silver_order_headers():
    return build_order_headers(dlt.read("v_silver_order_latest"))

@dlt.table(
    name="silver.order_lines",
    comment="Exploded order lines via posexplode_outer (grain: order_id + line_no)",
    cluster_by=["order_id"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
def silver_order_lines():
    return build_order_lines(dlt.read("v_silver_order_latest"))

@dlt.table(
    name="silver.order_promos",
    comment="Flattened promotion bridge table (grain: order_id + promo_code — prevents revenue fan-out)",
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
def silver_order_promos():
    return build_order_promos(dlt.read("v_silver_order_latest"))

# ==============================================================================
# 12. silver.inventory_events (Native DLT Streaming Table + 10-min Watermark)
# ==============================================================================
@dlt.table(
    name="silver.inventory_events",
    comment="Streaming inventory events with 10-minute watermark, late-event tracking & Kafka lineage",
    cluster_by=["store_id", "event_ts"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "valid_inv_json": "_corrupt IS NULL",
    "has_event_id": "event_id IS NOT NULL AND trim(event_id) != ''",
    "has_event_type": "event_type IS NOT NULL AND trim(event_type) != ''",
    "has_product_and_store": "product_id IS NOT NULL AND store_id IS NOT NULL",
    "valid_qty_delta": "qty_delta IS NOT NULL AND qty_delta != 0",
    "valid_event_time": "event_ts IS NOT NULL"
})
def silver_inventory_events():
    return (
        dlt.read_stream("bronze.kafka_inventory_events")
        .withColumn("raw_clean", F.trim("raw_payload"))
        .withColumn("extracted_event_id", F.get_json_object("raw_clean", "$.event_id"))
        .withColumn("extracted_event_type", F.get_json_object("raw_clean", "$.event_type"))
        .withColumn("p", F.from_json("raw_clean", INV_JSON_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
        .select(
            F.coalesce("p.event_id", "extracted_event_id").alias("event_id"),
            F.upper(F.trim(F.coalesce("p.event_type", "extracted_event_type"))).alias("event_type"),
            F.col("p.product_id").alias("product_id"),
            F.col("p.store_id").alias("store_id"),
            F.col("p.qty_delta").alias("qty_delta"),
            F.expr("try_cast(p.event_time AS TIMESTAMP)").alias("event_ts"),
            F.col("p._corrupt").alias("_corrupt"),
            F.lit(False).alias("is_repaired"),
            "event_key", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
            "_source_file", "_ingest_ts", "_batch_id",
            F.current_timestamp().alias("_silver_processed_ts")
        )
        .withColumn("is_late", F.col("_ingest_ts") > F.col("event_ts") + F.expr("INTERVAL 10 MINUTES"))
        .withColumn("inventory_event_sk", F.xxhash64("event_id", "product_id", "store_id", "event_type", "event_ts"))
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicatesWithinWatermark(["inventory_event_sk"])
    )

# Batch audit view for quarantine of kafka_inventory_events
@dlt.view(name="v_silver_inventory_repaired")
def v_silver_inventory_repaired():
    return repair_inventory_audit(dlt.read("bronze.kafka_inventory_events"))

# ==============================================================================
# 13. Centralized silver.quarantine_bad_records (All 12 Bronze Sources)
# ==============================================================================
@dlt.table(
    name="silver.quarantine_bad_records",
    comment="Centralized PII-redacted quarantine table with Kafka & file traceability",
    cluster_by=["source_table", "quarantined_at"],
    table_properties={"quality": "silver_quarantine", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_or_fail("quarantine_has_required_metadata", "source_table IS NOT NULL AND error_reason IS NOT NULL")
def silver_quarantine_bad_records():
    q_dfs = [
        to_quarantine(dlt.read("v_silver_calendar_repaired"),     "bronze.csv_calendar",           "date"),
        to_quarantine(dlt.read("v_silver_pfm_repaired"),          "bronze.csv_product_family_map", "product_family"),
        to_quarantine(dlt.read("v_silver_regions_repaired"),      "bronze.csv_regions",            "region_id"),
        to_quarantine(dlt.read("v_silver_stores_repaired"),       "bronze.csv_stores",             "store_id"),
        to_quarantine(dlt.read("v_silver_promotions_repaired"),   "bronze.csv_promotions",         "promo_code"),
        to_quarantine(dlt.read("v_silver_customers_repaired"),    "bronze.mongo_customers",        "customer_id", raw_col="raw_payload"),
        to_quarantine(dlt.read("v_silver_products_repaired"),     "bronze.mongo_products",         "product_id",  raw_col="raw_payload"),
        to_quarantine(dlt.read("v_silver_transactions_repaired"), "bronze.csv_transactions",       "transaction_id"),
        to_quarantine(dlt.read("v_silver_returns_repaired"),      "bronze.csv_returns",            "transaction_id"),
        to_quarantine(dlt.read("v_silver_orders_repaired"),       "bronze.unified_order_events",   "event_id",    raw_col="raw_payload"),
        to_quarantine(dlt.read("v_silver_inventory_repaired"),    "bronze.kafka_inventory_events", "event_id",    raw_col="raw_payload"),
    ]
    res = q_dfs[0]
    for q in q_dfs[1:]:
        res = res.unionByName(q)
    return res