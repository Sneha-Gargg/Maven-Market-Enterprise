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
    repair_calendar,
    repair_product_family_map,
    repair_regions,
    repair_stores,
    repair_promotions,
)


def _dedup_clean(df, key_col: str):
    w = Window.partitionBy(key_col).orderBy(F.col("_ingest_ts").desc())
    return (
        df.filter(F.size("_error_reasons") == 0)
        .withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .drop("_rn")
    )


# ==============================================================================
# 1. silver.calendar
# ==============================================================================
@dlt.view(name="v_silver_calendar_repaired")
def v_silver_calendar_repaired():
    return repair_calendar(dlt.read("bronze.csv_calendar"))

@dlt.table(
    name="silver.calendar",
    comment="Cleansed conformed calendar dimension (2024-2026)",
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_or_drop("valid_calendar_date", "calendar_date IS NOT NULL")
def silver_calendar():
    return (
        _dedup_clean(dlt.read("v_silver_calendar_repaired"), "calendar_date")
        .select(
            "date_key", "calendar_date",
            F.col("year_clean").alias("year"),
            F.col("quarter_clean").alias("quarter"),
            F.col("month_clean").alias("month"),
            F.col("month_name_clean").alias("month_name"),
            F.weekofyear("calendar_date").alias("week_of_year"),
            F.col("day_of_week_clean").alias("day_of_week"),
            F.col("is_weekend_clean").alias("is_weekend"),
            "is_repaired", "_ingest_ts", "_silver_processed_ts"
        )
    )

# ==============================================================================
# 2. silver.product_family_map
# ==============================================================================
@dlt.view(name="v_silver_pfm_repaired")
def v_silver_pfm_repaired():
    return repair_product_family_map(dlt.read("bronze.csv_product_family_map"))

@dlt.table(
    name="silver.product_family_map",
    comment="Product family to standardized department lookup",
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "valid_product_family": "product_family IS NOT NULL AND product_family != ''",
    "valid_department": "department IS NOT NULL AND department != ''"
})
def silver_product_family_map():
    pfm = dlt.read("v_silver_pfm_repaired").withColumn("product_family_key", F.lower("pf_clean"))
    return (
        _dedup_clean(pfm, "product_family_key")
        .select(
            "product_family_key",
            F.col("pf_clean").alias("product_family"),
            F.col("dept_clean").alias("department"),
            "is_repaired", "_ingest_ts", "_silver_processed_ts"
        )
    )

# ==============================================================================
# 3. silver.regions
# ==============================================================================
@dlt.view(name="v_silver_regions_repaired")
def v_silver_regions_repaired():
    return repair_regions(dlt.read("bronze.csv_regions"))

@dlt.table(
    name="silver.regions",
    comment="Cleansed regions dimension with RLS sales_region key",
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "valid_region_id": "region_id IS NOT NULL",
    "valid_sales_region": "sales_region IS NOT NULL AND sales_region != ''"
})
def silver_regions():
    return (
        _dedup_clean(dlt.read("v_silver_regions_repaired"), "region_id_int")
        .select(
            F.col("region_id_int").alias("region_id"),
            F.col("district_clean").alias("sales_district"),
            F.col("region_clean").alias("sales_region"),
            "is_repaired", "_ingest_ts", "_silver_processed_ts"
        )
    )

# ==============================================================================
# 4. silver.stores (enriched with sales_region from silver.regions)
# ==============================================================================
@dlt.view(name="v_silver_stores_repaired")
def v_silver_stores_repaired():
    return repair_stores(dlt.read("bronze.csv_stores"))

@dlt.table(
    name="silver.stores",
    comment="Cleansed stores enriched with sales_region & sales_district",
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "valid_store_id": "store_id IS NOT NULL",
    "valid_region_id": "region_id IS NOT NULL",
    "valid_sqft": "grocery_sqft <= total_sqft"
})
def silver_stores():
    s = _dedup_clean(dlt.read("v_silver_stores_repaired"), "store_id_int").alias("s")
    r = dlt.read("silver.regions").select("region_id", "sales_district", "sales_region").alias("r")
    return (
        s.join(r, F.col("s.region_id_int") == F.col("r.region_id"), "left")
        .select(
            F.col("s.store_id_int").alias("store_id"),
            F.col("s.region_id_int").alias("region_id"),
            F.col("r.sales_district"), F.col("r.sales_region"),
            F.trim("s.store_type").alias("store_type"),
            F.col("s.store_name_clean").alias("store_name"),
            F.trim("s.store_street_address").alias("store_street_address"),
            F.trim("s.store_city").alias("store_city"),
            F.trim("s.store_state").alias("store_state"),
            F.trim("s.store_country").alias("store_country"),
            F.trim("s.store_phone").alias("store_phone"),
            F.col("s.first_opened_dt").alias("first_opened_date"),
            F.col("s.last_remodel_dt").alias("last_remodel_date"),
            F.col("s.total_sqft_int").alias("total_sqft"),
            F.col("s.grocery_sqft_int").alias("grocery_sqft"),
            F.col("s.is_repaired"), F.col("s._ingest_ts"), F.col("s._silver_processed_ts")
        )
    )

# ==============================================================================
# 5. silver.promotions
# ==============================================================================
@dlt.view(name="v_silver_promotions_repaired")
def v_silver_promotions_repaired():
    return repair_promotions(dlt.read("bronze.csv_promotions"))

@dlt.table(
    name="silver.promotions",
    comment="Cleansed promotions master dimension",
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "valid_promo_code": "promo_code IS NOT NULL",
    "valid_discount_value": "discount_value IS NOT NULL AND discount_value >= 0",
    "valid_date_range": "start_date IS NOT NULL AND end_date IS NOT NULL AND end_date >= start_date"
})
def silver_promotions():
    return (
        _dedup_clean(dlt.read("v_silver_promotions_repaired"), "promo_code_clean")
        .select(
            F.col("promo_code_clean").alias("promo_code"),
            F.trim("promo_name").alias("promo_name"),
            F.col("discount_type_clean").alias("discount_type"),
            F.col("discount_val_dec").alias("discount_value"),
            F.col("start_dt").alias("start_date"),
            F.col("end_dt").alias("end_date"),
            "is_repaired", "_ingest_ts", "_silver_processed_ts"
        )
    )