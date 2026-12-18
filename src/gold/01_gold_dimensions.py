# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC Description :
# MAGIC
# MAGIC Builds all six conformed dimensions as Materialized Views in {catalog}.gold, including the customer_sk = -1 ("Unknown") row so no fact row is ever lost on a LEFT JOIN

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC Builds all six conformed dimensions as Materialized Views in `{catalog}.gold`, including `phone` for Unity Catalog column masking (M68/M149) and `-1` ("Unknown") sentinel members across dimensions so referential integrity and cross-dashboard totals never drop fact rows.

# COMMAND ----------

import datetime
from decimal import Decimal
import os
import sys
import dlt

_repo_root = spark.conf.get("repo_root", "").strip()
_candidate_bases = [os.getcwd(), _repo_root] + list(sys.path)
for _base in _candidate_bases:
    if not _base:
        continue
    for _cand in (
        _base,
        os.path.join(_base, "gold"),
        os.path.join(_base, "src", "gold"),
    ):
        if os.path.isfile(os.path.join(_cand, "gold_transforms.py")) and _cand not in sys.path:
            sys.path.insert(0, _cand)

from pyspark.sql import functions as F
from gold_transforms import anchor_initial_scd2_version


@dlt.table(
    name="gold.dim_date",
    comment="Conformed calendar dimension. Grain: one row per calendar day.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def dim_date():
    return dlt.read("silver.calendar").select(
        F.col("date_key"),
        F.col("calendar_date").alias("date"),
        F.col("day_of_week").alias("day_name"),
        F.col("week_of_year").alias("week"),
        F.col("month"),
        F.col("month_name"),
        F.date_format("calendar_date", "yyyy-MM").alias("year_month"),
        F.col("quarter"),
        F.col("year"),
        F.col("is_weekend"),
    )


@dlt.table(
    name="gold.dim_region",
    comment="Conformed region dimension. sales_region is the Unity Catalog Row-Level Security (RLS) key.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def dim_region():
    real_regions = dlt.read("silver.regions").select(
        F.xxhash64(F.col("region_id")).alias("region_sk"),
        F.col("region_id"),
        F.col("sales_district"),
        F.col("sales_region"),
    )
    unknown_row = spark.createDataFrame(
        [(-1, -1, "Unknown", "Unknown")],
        schema=real_regions.schema,
    )
    return real_regions.unionByName(unknown_row)


@dlt.table(
    name="gold.dim_store",
    comment="Conformed store dimension enriched with region_sk and sales_region for RLS. Includes store_sk = -1 Unknown/Online row.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def dim_store():
    s = dlt.read("silver.stores").alias("s")
    r = dlt.read("gold.dim_region").filter("region_sk != -1").alias("r")
    real_stores = s.join(r, F.col("s.region_id") == F.col("r.region_id"), "left").select(
        F.xxhash64(F.col("s.store_id")).alias("store_sk"),
        F.col("s.store_id"),
        F.col("s.store_type"),
        F.col("s.store_name"),
        F.col("s.store_street_address"),
        F.col("s.store_city"),
        F.col("s.store_state"),
        F.col("s.store_country"),
        F.col("s.store_phone"),
        F.col("s.total_sqft"),
        F.col("s.grocery_sqft"),
        F.col("s.first_opened_date"),
        F.col("s.last_remodel_date"),
        F.coalesce(F.col("r.region_sk"), F.lit(-1)).alias("region_sk"),
        F.coalesce(F.col("s.sales_region"), F.col("r.sales_region"), F.lit("Unknown")).alias("sales_region"),
    )
    unknown_row = spark.createDataFrame(
        [(
            -1, -1, "Unknown", "Unknown / Online", None, "Unknown", "Unknown", "Unknown",
            None, None, None, None, None, -1, "Unknown",
        )],
        schema=real_stores.schema,
    )
    return real_stores.unionByName(unknown_row)


@dlt.table(
    name="gold.dim_product",
    comment="SCD Type 1 product dimension with mapped department/product_category. cost is tagged FINANCIAL. Includes product_sk = -1 Unknown row.",
    cluster_by=["product_id"],
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def dim_product():
    real_products = dlt.read("silver.products").select(
        F.xxhash64(F.col("product_id")).alias("product_sk"),
        F.col("product_id"),
        F.col("product_brand").alias("brand"),
        F.col("product_name").alias("name"),
        F.col("sku"),
        F.col("retail_price"),
        F.col("cost"),
        F.col("currency"),
        F.col("product_family"),
        F.col("department"),
        F.col("department").alias("product_category"),
        F.col("is_recyclable").alias("recyclable"),
        F.col("is_low_fat").alias("low_fat"),
    )
    unknown_row = spark.createDataFrame(
        [(
            -1, -1, "Unknown", "Unknown Product", "UNKNOWN",
            Decimal("0.00"), Decimal("0.00"), "USD",
            "Unknown", "Unknown", "Unknown", False, False,
        )],
        schema=real_products.schema,
    )
    return real_products.unionByName(unknown_row)


@dlt.table(
    name="gold.dim_promotion",
    comment="Conformed promotion dimension for POS and online order discounts. Includes promotion_sk = -1 sentinel.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def dim_promotion():
    real_promos = dlt.read("silver.promotions").select(
        F.xxhash64(F.col("promo_code")).alias("promotion_sk"),
        F.col("promo_code"),
        F.col("promo_name"),
        F.col("discount_type"),
        F.col("discount_value"),
        F.col("start_date"),
        F.col("end_date"),
    )
    unknown_row = spark.createDataFrame(
        [(-1, "NO_PROMO", "No Promotion / Unknown", "NONE", Decimal("0.00"), None, None)],
        schema=real_promos.schema,
    )
    return real_promos.unionByName(unknown_row)


@dlt.table(
    name="gold.dim_customer",
    comment="SCD Type 2 customer dimension from AUTO CDC. Anchors first version to 1900-01-01. Includes phone for PII masking and customer_sk = -1 Unknown row.",
    cluster_by=["customer_id"],
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def dim_customer():
    real_customers = anchor_initial_scd2_version(dlt.read("silver.customers_scd2"))
    unknown_row = spark.createDataFrame(
        [(
            -1, -1, "Unknown", "Unknown", None, None, "Unknown", 0,
            "Unknown", "Unknown", "Unknown",
            datetime.datetime(1900, 1, 1, 0, 0, 0), None, True,
        )],
        schema=real_customers.schema,
    )
    return real_customers.unionByName(unknown_row)
