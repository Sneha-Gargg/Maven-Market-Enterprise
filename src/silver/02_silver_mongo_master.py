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

from transforms import (
    parse_customers_stream,
    repair_customers_audit,
    repair_products,
    build_clean_products,
)

# ==============================================================================
# 6. silver.customers_scd2 (Streaming AUTO CDC SCD Type 2)
# ==============================================================================
@dlt.view(name="v_silver_customers_stream")
@dlt.expect_all_or_drop({
    "valid_customer_json": "_corrupt IS NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_updated_at": "source_updated_at IS NOT NULL"
})
def v_silver_customers_stream():
    return parse_customers_stream(dlt.read_stream("bronze.mongo_customers"))

dlt.create_streaming_table(
    name="silver.customers_scd2",
    comment="SCD Type 2 customer master maintained declaratively via AUTO CDC",
    cluster_by=["customer_id"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)

dlt.apply_changes(
    target="silver.customers_scd2",
    source="v_silver_customers_stream",
    keys=["customer_id"],
    sequence_by="source_updated_at",
    except_column_list=["_corrupt", "_ingest_ts", "_batch_id", "_silver_processed_ts"],
    stored_as_scd_type=2
)

# Batch audit view for quarantine of mongo_customers
@dlt.view(name="v_silver_customers_repaired")
def v_silver_customers_repaired():
    return repair_customers_audit(dlt.read("bronze.mongo_customers"))

# ==============================================================================
# 7. silver.products (Quarantines negative-price products + deterministic dedup)
# ==============================================================================
@dlt.view(name="v_silver_products_repaired")
def v_silver_products_repaired():
    return repair_products(dlt.read("bronze.mongo_products"))

@dlt.table(
    name="silver.products",
    comment="Cleansed products master enriched with department (latest price via deterministic window)",
    cluster_by=["product_id"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "valid_product_id": "product_id IS NOT NULL",
    "valid_retail_price": "retail_price IS NOT NULL AND retail_price > 0",
    "valid_cost": "cost IS NOT NULL AND cost >= 0",
    "cost_below_retail": "cost < retail_price"
})
def silver_products():
    return build_clean_products(
        dlt.read("v_silver_products_repaired"),
        dlt.read("silver.product_family_map"),
    )
