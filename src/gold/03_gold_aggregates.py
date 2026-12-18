# Databricks notebook source
# MAGIC %md
# MAGIC Description:
# MAGIC
# MAGIC Builds all seven pre-aggregated summary Materialized Views required for Req 56 and Section 13.1 (Sales & Profit, Customer Analytics, Returns Analysis, Regional Manager, and Real-Time Orders dashboards).

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC Builds all seven pre-aggregated summary Materialized Views for Sales & Profit (with MoM revenue growth %), Customer Analytics (with repeat customer indicator), Returns Analysis, Regional Manager, and Real-Time Orders dashboards.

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
from pyspark.sql.window import Window
from gold_transforms import safe_pct


@dlt.table(
    name="gold.agg_revenue_region_month",
    comment="Monthly revenue, cost, profit, margin, and MoM growth % by sales_region.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def agg_revenue_region_month():
    fs = dlt.read("gold.fact_sales").alias("fs")
    dd = dlt.read("gold.dim_date").alias("dd")
    w_mom = Window.partitionBy("sales_region").orderBy("year", "month")

    monthly = (
        fs.join(dd, F.col("fs.date_key") == F.col("dd.date_key"), "left")
        .select(
            F.col("fs.sales_region"),
            F.coalesce(F.col("dd.year"), (F.col("fs.date_key") / 10000).cast("int")).alias("year"),
            F.coalesce(F.col("dd.month"), ((F.col("fs.date_key") % 10000) / 100).cast("int")).alias("month"),
            F.coalesce(
                F.col("dd.year_month"),
                F.date_format(F.to_date(F.col("fs.date_key").cast("string"), "yyyyMMdd"), "yyyy-MM"),
            ).alias("year_month"),
            F.col("fs.quantity"),
            F.col("fs.gross_sales"),
            F.col("fs.discount_amount"),
            F.col("fs.net_sales"),
            F.col("fs.cost_amount"),
            F.col("fs.gross_profit"),
        )
        .groupBy("sales_region", "year", "month", "year_month")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.sum("gross_sales").cast("decimal(18,2)").alias("gross_sales"),
            F.sum("discount_amount").cast("decimal(18,2)").alias("discount_amount"),
            F.sum("net_sales").cast("decimal(18,2)").alias("net_sales"),
            F.sum("cost_amount").cast("decimal(18,2)").alias("cost_amount"),
            F.sum("gross_profit").cast("decimal(18,2)").alias("gross_profit"),
        )
        .withColumn("margin_pct", safe_pct("gross_profit", "net_sales", "margin_pct"))
        .withColumn("prev_month_net_sales", F.lag("net_sales", 1).over(w_mom))
        .withColumn("_net_sales_delta", (F.col("net_sales") - F.col("prev_month_net_sales")).cast("decimal(18,2)"))
        .withColumn("revenue_growth_pct", safe_pct("_net_sales_delta", "prev_month_net_sales", "revenue_growth_pct"))
        .drop("_net_sales_delta")
    )
    return monthly


@dlt.table(
    name="gold.agg_profit_department_month",
    comment="Monthly sales, cost, profit, and margin by Category/Department.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def agg_profit_department_month():
    fs = dlt.read("gold.fact_sales").alias("fs")
    dp_tbl = dlt.read("gold.dim_product").alias("dp")
    dd = dlt.read("gold.dim_date").alias("dd")
    return (
        fs.join(dp_tbl, F.col("fs.product_sk") == F.col("dp.product_sk"), "left")
        .join(dd, F.col("fs.date_key") == F.col("dd.date_key"), "left")
        .select(
            F.coalesce(F.col("dp.department"), F.lit("Unknown")).alias("department"),
            F.coalesce(F.col("dp.product_category"), F.lit("Unknown")).alias("product_category"),
            F.coalesce(F.col("dd.year"), (F.col("fs.date_key") / 10000).cast("int")).alias("year"),
            F.coalesce(F.col("dd.month"), ((F.col("fs.date_key") % 10000) / 100).cast("int")).alias("month"),
            F.coalesce(
                F.col("dd.year_month"),
                F.date_format(F.to_date(F.col("fs.date_key").cast("string"), "yyyyMMdd"), "yyyy-MM"),
            ).alias("year_month"),
            F.col("fs.quantity"),
            F.col("fs.gross_sales"),
            F.col("fs.discount_amount"),
            F.col("fs.net_sales"),
            F.col("fs.cost_amount"),
            F.col("fs.gross_profit"),
        )
        .groupBy("department", "product_category", "year", "month", "year_month")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.sum("gross_sales").cast("decimal(18,2)").alias("gross_sales"),
            F.sum("discount_amount").cast("decimal(18,2)").alias("discount_amount"),
            F.sum("net_sales").cast("decimal(18,2)").alias("net_sales"),
            F.sum("cost_amount").cast("decimal(18,2)").alias("cost_amount"),
            F.sum("gross_profit").cast("decimal(18,2)").alias("gross_profit"),
        )
        .withColumn("margin_pct", safe_pct("gross_profit", "net_sales", "margin_pct"))
    )


@dlt.table(
    name="gold.agg_returns_rate_month",
    comment="Monthly Return Rate % and Returned Value by department and region.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def agg_returns_rate_month():
    dd = dlt.read("gold.dim_date").alias("dd")
    dp_tbl = dlt.read("gold.dim_product").alias("dp")

    sales_m = (
        dlt.read("gold.fact_sales").alias("fs")
        .join(dd, F.col("fs.date_key") == F.col("dd.date_key"), "left")
        .join(dp_tbl, F.col("fs.product_sk") == F.col("dp.product_sk"), "left")
        .select(
            F.col("fs.sales_region"),
            F.coalesce(F.col("dp.department"), F.lit("Unknown")).alias("department"),
            F.coalesce(F.col("dd.year"), (F.col("fs.date_key") / 10000).cast("int")).alias("year"),
            F.coalesce(F.col("dd.month"), ((F.col("fs.date_key") % 10000) / 100).cast("int")).alias("month"),
            F.coalesce(
                F.col("dd.year_month"),
                F.date_format(F.to_date(F.col("fs.date_key").cast("string"), "yyyyMMdd"), "yyyy-MM"),
            ).alias("year_month"),
            F.col("fs.quantity"),
            F.col("fs.net_sales"),
        )
        .groupBy("sales_region", "department", "year", "month", "year_month")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.sum("net_sales").cast("decimal(18,2)").alias("net_sales"),
        )
    )

    ret_m = (
        dlt.read("gold.fact_returns").alias("fr")
        .join(dd, F.col("fr.date_key") == F.col("dd.date_key"), "left")
        .join(dp_tbl, F.col("fr.product_sk") == F.col("dp.product_sk"), "left")
        .select(
            F.col("fr.sales_region"),
            F.coalesce(F.col("dp.department"), F.lit("Unknown")).alias("department"),
            F.coalesce(F.col("dd.year"), (F.col("fr.date_key") / 10000).cast("int")).alias("year"),
            F.coalesce(F.col("dd.month"), ((F.col("fr.date_key") % 10000) / 100).cast("int")).alias("month"),
            F.coalesce(
                F.col("dd.year_month"),
                F.date_format(F.to_date(F.col("fr.date_key").cast("string"), "yyyyMMdd"), "yyyy-MM"),
            ).alias("year_month"),
            F.col("fr.returned_qty"),
            F.col("fr.returned_value"),
        )
        .groupBy("sales_region", "department", "year", "month", "year_month")
        .agg(
            F.sum("returned_qty").alias("returned_qty"),
            F.sum("returned_value").cast("decimal(18,2)").alias("returned_value"),
        )
    )

    return (
        sales_m.join(ret_m, ["sales_region", "department", "year", "month", "year_month"], "full_outer")
        .fillna({"units_sold": 0, "net_sales": 0, "returned_qty": 0, "returned_value": 0})
        .withColumn("unit_return_rate_pct", safe_pct("returned_qty", "units_sold", "unit_return_rate_pct"))
        .withColumn("value_return_rate_pct", safe_pct("returned_value", "net_sales", "value_return_rate_pct"))
    )


@dlt.table(
    name="gold.agg_top_stores",
    comment="Store-level sales, profit, and margin leaderboard (excludes Unknown sentinel).",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def agg_top_stores():
    fs = dlt.read("gold.fact_sales").filter("store_sk != -1").alias("fs")
    st = dlt.read("gold.dim_store").filter("store_sk != -1").alias("st")
    return (
        fs.join(st, F.col("fs.store_sk") == F.col("st.store_sk"), "inner")
        .groupBy("st.store_id", "st.store_name", "st.store_type", "st.store_city", "st.sales_region")
        .agg(
            F.sum("fs.quantity").alias("units_sold"),
            F.sum("fs.net_sales").cast("decimal(18,2)").alias("net_sales"),
            F.sum("fs.gross_profit").cast("decimal(18,2)").alias("gross_profit"),
        )
        .withColumn("margin_pct", safe_pct("gross_profit", "net_sales", "margin_pct"))
    )


@dlt.table(
    name="gold.agg_top_products",
    comment="Product-level sales, profit, and margin leaderboard (excludes Unknown sentinel).",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def agg_top_products():
    fs = dlt.read("gold.fact_sales").filter("product_sk != -1").alias("fs")
    p = dlt.read("gold.dim_product").filter("product_sk != -1").alias("p")
    return (
        fs.join(p, F.col("fs.product_sk") == F.col("p.product_sk"), "inner")
        .groupBy("p.product_id", "p.brand", "p.name", "p.department", "p.product_family")
        .agg(
            F.sum("fs.quantity").alias("units_sold"),
            F.sum("fs.net_sales").cast("decimal(18,2)").alias("net_sales"),
            F.sum("fs.gross_profit").cast("decimal(18,2)").alias("gross_profit"),
        )
        .withColumn("margin_pct", safe_pct("gross_profit", "net_sales", "margin_pct"))
    )


@dlt.table(
    name="gold.agg_customer_loyalty",
    comment="Customer loyalty, basket proxy (distinct customer x store x date), repeat behavior, and LTV summary across all SCD2 versions.",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def agg_customer_loyalty():
    fs = dlt.read("gold.fact_sales").filter("customer_sk != -1").alias("fs")
    c_hist = (
        dlt.read("gold.dim_customer")
        .filter("customer_sk != -1")
        .select("customer_sk", "customer_id")
        .alias("ch")
    )
    c_curr = (
        dlt.read("gold.dim_customer")
        .filter("is_current = true AND customer_sk != -1")
        .select("customer_id", "loyalty_tier", "country")
        .alias("cc")
    )
    return (
        fs.join(c_hist, F.col("fs.customer_sk") == F.col("ch.customer_sk"), "inner")
        .groupBy("ch.customer_id")
        .agg(
            F.countDistinct(F.concat_ws("_", F.col("fs.store_sk"), F.col("fs.date_key"))).alias("baskets"),
            F.sum("fs.quantity").alias("total_units"),
            F.sum("fs.net_sales").cast("decimal(18,2)").alias("customer_ltv"),
        )
        .join(c_curr, "customer_id", "left")
        .select(
            "customer_id",
            "loyalty_tier",
            "country",
            "baskets",
            (F.col("baskets") > 1).alias("is_repeat_customer"),
            "total_units",
            "customer_ltv",
            F.when(F.col("baskets") == 0, F.lit(None))
            .otherwise((F.col("customer_ltv") / F.col("baskets")).cast("decimal(12,2)"))
            .alias("avg_basket_value"),
        )
    )


@dlt.table(
    name="gold.agg_orders_per_minute",
    comment="Near-real-time online orders per minute bucketed by event_time (active orders only).",
    table_properties={"quality": "gold", "pipelines.autoOptimize.managed": "true"},
)
def agg_orders_per_minute():
    return (
        dlt.read("gold.fact_online_orders")
        .filter(F.coalesce(F.col("order_status"), F.lit("")) != "order_cancelled")
        .groupBy(F.window("event_ts", "1 minute").alias("event_window"), "payment_method", "sales_region")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.countDistinct(F.when(F.col("customer_sk") != -1, F.col("customer_sk"))).alias("active_customers"),
            F.sum("net_order_value").cast("decimal(18,2)").alias("revenue_per_minute"),
            F.max("event_ts").alias("latest_event_ts"),
        )
        .select(
            F.col("event_window.start").alias("minute_start"),
            F.col("event_window.end").alias("minute_end"),
            "payment_method",
            "sales_region",
            "order_count",
            "active_customers",
            "revenue_per_minute",
            "latest_event_ts",
        )
    )