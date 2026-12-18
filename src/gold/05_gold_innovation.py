# Databricks notebook source
# MAGIC %md
# MAGIC Description:
# MAGIC
# MAGIC Builds the two additive Section 9A innovation tables on top of the verified Gold star schema. agg_product_affinity computes Market Basket Support, Confidence, and Lift for cross-sell bundling, while agg_customer_rfm_segments scores customers into Recency, Frequency, and Monetary retention segments without exposing PII.

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC Builds the two additive Section 9A innovation tables: `agg_product_affinity` (basket-level Market Basket Support, Confidence, Lift using `customer_id x store_sk x date_key`) and `agg_customer_rfm_segments` (PII-free RFM retention segments).

# COMMAND ----------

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
from gold_transforms import compute_customer_product_affinity, assign_rfm_segments


@dlt.table(
    name="gold.agg_product_affinity",
    comment="Section 9A Innovation: Basket-level product affinity (customer_id x store_sk x date_key; Support, Confidence, Lift) for cross-sell bundling.",
    table_properties={"quality": "gold", "feature": "innovation", "pipelines.autoOptimize.managed": "true"},
)
def agg_product_affinity():
    return compute_customer_product_affinity(
        sales_df=dlt.read("gold.fact_sales"),
        customers_df=dlt.read("gold.dim_customer"),
        products_df=dlt.read("gold.dim_product"),
        min_pair_baskets=2,
    )


@dlt.table(
    name="gold.agg_customer_rfm_segments",
    comment="Innovation (Section 9A): RFM Customer Segmentation anchored to dataset business date (no PII).",
    table_properties={"quality": "gold", "feature": "innovation", "pipelines.autoOptimize.managed": "true"},
)
def agg_customer_rfm_segments():
    fs = dlt.read("gold.fact_sales").filter("customer_sk != -1").alias("fs")
    dd = dlt.read("gold.dim_date").alias("dd")
    dc = dlt.read("gold.dim_customer").filter("customer_sk != -1").alias("dc")

    sales_dated = (
        fs.join(dd, F.col("fs.date_key") == F.col("dd.date_key"), "left")
        .join(dc, F.col("fs.customer_sk") == F.col("dc.customer_sk"), "inner")
        .withColumn(
            "_tx_date",
            F.coalesce(F.col("dd.date"), F.to_date(F.col("fs.date_key").cast("string"), "yyyyMMdd")),
        )
    )
    max_date_df = sales_dated.agg(F.max("_tx_date").alias("max_biz_date"))

    rfm_base = (
        sales_dated.groupBy("dc.customer_id")
        .agg(
            F.countDistinct(F.concat_ws("_", F.col("fs.store_sk"), F.col("fs.date_key"))).alias("frequency_baskets"),
            F.sum("fs.net_sales").cast("decimal(18,2)").alias("monetary_value"),
            F.max("_tx_date").alias("last_purchase_date"),
        )
        .crossJoin(max_date_df)
        .withColumn("recency_days", F.datediff(F.col("max_biz_date"), F.col("last_purchase_date")))
        .drop("max_biz_date")
    )

    rfm_scored = assign_rfm_segments(rfm_base)

    curr_cust = (
        dlt.read("gold.dim_customer")
        .filter("is_current = true AND customer_sk != -1")
        .select("customer_id", "loyalty_tier", "country", "city")
    )

    return rfm_scored.join(curr_cust, "customer_id", "left").select(
        "customer_id",
        "loyalty_tier",
        "country",
        "city",
        "last_purchase_date",
        "recency_days",
        "frequency_baskets",
        "monetary_value",
        "r_score",
        "f_score",
        "m_score",
        "rfm_score",
        "rfm_segment",
    )