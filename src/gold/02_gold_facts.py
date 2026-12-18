# Databricks notebook source
# MAGIC %md
# MAGIC Description:
# MAGIC
# MAGIC Builds all five fact tables plus bridge_order_promotions. fact_sales uses the mandatory point-in-time SCD Type 2 range join, and fact_online_orders / fact_online_order_lines / bridge_order_promotions preserve strict grain separation so promotions never multiply revenue.

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC Builds all five fact tables plus `bridge_order_promotions` with:
# MAGIC - Left joins + `-1` / `"Unknown"` fallbacks on `fact_sales` and `fact_returns` (prevents silent transaction loss)
# MAGIC - Eligible POS promotion discount calculation, `net_sales`, `gross_profit`, and `profit_margin_pct`
# MAGIC - Validated prefix stripping (`C101` -> `101`, `P10` -> `10`) on online orders & lines
# MAGIC - RLS-aware Liquid Clustering (`sales_region`, `date_key`, `store_sk`) and anti-fan-out grain separation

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
from gold_transforms import (
    calculate_capped_order_discount,
    calculate_pos_discount,
    parse_prefixed_id,
    safe_pct,
)


@dlt.table(
    name="gold.fact_sales",
    comment="POS sales fact. Grain: one deduplicated POS sale line. Left joins prevent silent row loss; point-in-time SCD2 customer join; eligible promo discounts applied. Secured by sales_region RLS.",
    cluster_by=["sales_region", "date_key", "store_sk"],
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def fact_sales():
    s = dlt.read("silver.sales_transactions").alias("s")
    p = dlt.read("gold.dim_product").filter("product_sk != -1").alias("p")
    st = dlt.read("gold.dim_store").filter("store_sk != -1").alias("st")
    d = dlt.read("gold.dim_date").alias("d")
    dp = dlt.read("gold.dim_promotion").filter("promotion_sk != -1").alias("dp")
    c = dlt.read("gold.dim_customer").filter("customer_sk != -1").alias("c")

    base = (
        s.join(p, F.col("s.product_id") == F.col("p.product_id"), "left")
        .join(st, F.col("s.store_id") == F.col("st.store_id"), "left")
        .join(d, F.col("s.transaction_date") == F.col("d.date"), "left")
        .join(
            dp,
            (F.upper(F.trim(F.col("s.promo_code"))) == F.col("dp.promo_code"))
            & (F.col("s.transaction_date") >= F.col("dp.start_date"))
            & (F.col("s.transaction_date") <= F.col("dp.end_date")),
            "left",
        )
        .join(
            c,
            (F.col("s.customer_id") == F.col("c.customer_id"))
            & (F.col("s.transaction_date").cast("timestamp") >= F.col("c.effective_from"))
            & (
                F.col("s.transaction_date").cast("timestamp")
                < F.coalesce(F.col("c.effective_to"), F.lit("9999-12-31").cast("timestamp"))
            ),
            "left",
        )
        .withColumn(
            "_gross_sales",
            (F.col("s.quantity") * F.coalesce(F.col("p.retail_price"), F.lit(0))).cast("decimal(18,2)"),
        )
        .withColumn(
            "_cost_amount",
            (F.col("s.quantity") * F.coalesce(F.col("p.cost"), F.lit(0))).cast("decimal(18,2)"),
        )
        .withColumn(
            "_discount_amount",
            calculate_pos_discount(
                F.col("_gross_sales"),
                F.col("dp.discount_type"),
                F.col("dp.discount_value"),
            ),
        )
        .withColumn(
            "_net_sales",
            (F.col("_gross_sales") - F.col("_discount_amount")).cast("decimal(18,2)"),
        )
        .withColumn(
            "_gross_profit",
            (F.col("_net_sales") - F.col("_cost_amount")).cast("decimal(18,2)"),
        )
    )

    return base.select(
        F.xxhash64(F.col("s.transaction_id")).alias("sale_line_id"),
        F.col("s.transaction_id"),
        F.coalesce(F.col("d.date_key"), F.date_format(F.col("s.transaction_date"), "yyyyMMdd").cast("int")).alias("date_key"),
        F.coalesce(F.col("st.store_sk"), F.lit(-1)).alias("store_sk"),
        F.coalesce(F.col("c.customer_sk"), F.lit(-1)).alias("customer_sk"),
        F.coalesce(F.col("p.product_sk"), F.lit(-1)).alias("product_sk"),
        F.coalesce(F.col("dp.promotion_sk"), F.lit(-1)).alias("promotion_sk"),
        F.coalesce(F.col("st.sales_region"), F.lit("Unknown")).alias("sales_region"),
        F.col("s.payment_method"),
        F.col("s.channel"),
        F.col("s.promo_code"),
        F.col("s.quantity"),
        F.col("_gross_sales").alias("gross_sales"),
        F.col("_discount_amount").alias("discount_amount"),
        F.col("_net_sales").alias("net_sales"),
        F.col("_cost_amount").alias("cost_amount"),
        F.col("_gross_profit").alias("gross_profit"),
        safe_pct("_gross_profit", "_net_sales", "profit_margin_pct"),
    )


@dlt.table(
    name="gold.fact_returns",
    comment="POS returns fact. Grain: transaction x product x store x day. Left joins prevent silent row loss. Secured by sales_region RLS.",
    cluster_by=["sales_region", "date_key", "store_sk"],
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def fact_returns():
    r = dlt.read("silver.returns").alias("r")
    p = dlt.read("gold.dim_product").filter("product_sk != -1").alias("p")
    st = dlt.read("gold.dim_store").filter("store_sk != -1").alias("st")
    d = dlt.read("gold.dim_date").alias("d")

    return (
        r.join(p, F.col("r.product_id") == F.col("p.product_id"), "left")
        .join(st, F.col("r.store_id") == F.col("st.store_id"), "left")
        .join(d, F.col("r.return_date") == F.col("d.date"), "left")
        .select(
            F.xxhash64(
                F.col("r.transaction_id"), F.col("r.product_id"), F.col("r.store_id"), F.col("r.return_date")
            ).alias("return_line_id"),
            F.col("r.transaction_id"),
            F.coalesce(F.col("d.date_key"), F.date_format(F.col("r.return_date"), "yyyyMMdd").cast("int")).alias("date_key"),
            F.coalesce(F.col("st.store_sk"), F.lit(-1)).alias("store_sk"),
            F.coalesce(F.col("p.product_sk"), F.lit(-1)).alias("product_sk"),
            F.coalesce(F.col("st.sales_region"), F.lit("Unknown")).alias("sales_region"),
            F.col("r.return_reason"),
            F.col("r.quantity").alias("returned_qty"),
            (F.col("r.quantity") * F.coalesce(F.col("p.retail_price"), F.lit(0))).cast("decimal(18,2)").alias("returned_value"),
            (F.col("r.quantity") * F.coalesce(F.col("p.cost"), F.lit(0))).cast("decimal(18,2)").alias("returned_cost"),
        )
    )


@dlt.table(
    name="gold.fact_online_orders",
    comment="Near-real-time online orders fact. Grain: one row per order_id (latest state). Strips alpha ID prefixes (C101 -> 101). Secured by sales_region RLS.",
    cluster_by=["date_key", "order_id"],
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def fact_online_orders():
    h = dlt.read("silver.order_headers").alias("h")
    c = dlt.read("gold.dim_customer").filter("is_current = true AND customer_sk != -1").alias("c")
    st = dlt.read("gold.dim_store").filter("store_sk != -1").alias("st")
    dp = dlt.read("gold.dim_promotion").filter("promotion_sk != -1").alias("dp")

    order_disc = (
        dlt.read("silver.order_promos").alias("op")
        .join(dp, F.col("op.promo_code") == F.col("dp.promo_code"), "left")
        .groupBy("op.order_id")
        .agg(
            F.sum(F.when(F.upper(F.col("dp.discount_type")) == "FLAT", F.col("dp.discount_value")).otherwise(0)).alias("flat_disc"),
            F.max(F.when(F.upper(F.col("dp.discount_type")) == "PERCENT", F.col("dp.discount_value")).otherwise(0)).alias("pct_disc"),
        )
        .alias("od")
    )

    joined = (
        h.join(c, parse_prefixed_id("h.customer_id") == F.col("c.customer_id"), "left")
        .join(st, F.col("h.store_id") == F.col("st.store_id"), "left")
        .join(order_disc, F.col("h.order_id") == F.col("od.order_id"), "left")
    )

    return calculate_capped_order_discount(joined).select(
        F.col("h.order_id"),
        F.date_format(F.col("h.event_ts"), "yyyyMMdd").cast("int").alias("date_key"),
        F.col("h.event_ts"),
        F.coalesce(F.col("c.customer_sk"), F.lit(-1)).alias("customer_sk"),
        F.coalesce(F.col("st.store_sk"), F.lit(-1)).alias("store_sk"),
        F.coalesce(F.col("h.customer_region"), F.col("st.sales_region"), F.lit("Unknown")).alias("sales_region"),
        F.col("h.channel"),
        F.col("h.event_type").alias("order_status"),
        F.col("h.payment_method"),
        F.col("h.shipping_method"),
        F.col("h.shipping_city"),
        F.col("h.shipping_state"),
        F.col("h.shipping_country"),
        F.col("h.total_qty"),
        F.col("_gross_order_value").alias("gross_order_value"),
        F.col("_discount_amount").alias("discount_amount"),
        (F.col("_gross_order_value") - F.col("_discount_amount")).cast("decimal(18,2)").alias("net_order_value"),
    )


@dlt.table(
    name="gold.fact_online_order_lines",
    comment="Near-real-time online order lines. Grain: order_id + line_no. Strips alpha ID prefixes (P10 -> 10). Reconciles to fact_online_orders.",
    cluster_by=["date_key", "order_id"],
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def fact_online_order_lines():
    ol = dlt.read("silver.order_lines").alias("ol")
    p = dlt.read("gold.dim_product").filter("product_sk != -1").alias("p")
    return ol.join(p, parse_prefixed_id("ol.product_id") == F.col("p.product_id"), "left").select(
        F.col("ol.order_id"),
        F.col("ol.line_no"),
        F.date_format(F.col("ol.event_ts"), "yyyyMMdd").cast("int").alias("date_key"),
        F.coalesce(F.col("p.product_sk"), F.lit(-1)).alias("product_sk"),
        F.col("ol.qty").alias("quantity"),
        F.col("ol.unit_price"),
        F.col("ol.line_gross"),
    )


@dlt.table(
    name="gold.bridge_order_promotions",
    comment="Bridge table linking online orders to applied promotion codes. Grain: order_id + promo_code.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def bridge_order_promotions():
    op = dlt.read("silver.order_promos").alias("op")
    dp_tbl = dlt.read("gold.dim_promotion").filter("promotion_sk != -1").alias("dp")
    return op.join(dp_tbl, F.col("op.promo_code") == F.col("dp.promo_code"), "left").select(
        F.col("op.order_id"),
        F.col("op.promo_code"),
        F.coalesce(F.col("dp.promotion_sk"), F.lit(-1)).alias("promotion_sk"),
    )


@dlt.table(
    name="gold.fact_inventory_events",
    comment="Store inventory and restock events from Kafka. Grain: one row per inventory event.",
    cluster_by=["store_sk", "event_ts"],
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def fact_inventory_events():
    inv = dlt.read("silver.inventory_events").alias("i")
    st = dlt.read("gold.dim_store").filter("store_sk != -1").alias("st")
    p = dlt.read("gold.dim_product").filter("product_sk != -1").alias("p")
    return (
        inv.join(st, F.col("i.store_id") == F.col("st.store_id"), "left")
        .join(p, F.col("i.product_id") == F.col("p.product_id"), "left")
        .select(
            F.col("i.event_id"),
            F.date_format(F.col("i.event_ts"), "yyyyMMdd").cast("int").alias("date_key"),
            F.col("i.event_ts"),
            F.coalesce(F.col("st.store_sk"), F.lit(-1)).alias("store_sk"),
            F.coalesce(F.col("p.product_sk"), F.lit(-1)).alias("product_sk"),
            F.coalesce(F.col("st.sales_region"), F.lit("Unknown")).alias("sales_region"),
            F.col("i.event_type"),
            F.col("i.qty_delta").alias("quantity_delta"),
        )
    )