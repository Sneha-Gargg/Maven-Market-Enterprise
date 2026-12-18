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
from transforms import repair_transactions, repair_returns

# ==============================================================================
# 8. silver.sales_transactions
# ==============================================================================
@dlt.view(name="v_silver_transactions_repaired")
def v_silver_transactions_repaired():
    return repair_transactions(dlt.read("bronze.csv_transactions"))

@dlt.table(
    name="silver.sales_transactions",
    comment="Cleansed POS transactions (bad rows quarantined)",
    cluster_by=["transaction_date", "store_id"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect("stock_not_after_txn", "stock_date <= transaction_date")
@dlt.expect_all_or_drop({
    "has_transaction_id": "transaction_id IS NOT NULL",
    "valid_transaction_date": "transaction_date IS NOT NULL",
    "has_customer_id": "customer_id IS NOT NULL",
    "has_product_id": "product_id IS NOT NULL",
    "has_store_id": "store_id IS NOT NULL",
    "valid_quantity": "quantity IS NOT NULL AND quantity > 0"
})
def silver_sales_transactions():
    w_tx = Window.partitionBy("txn_id_clean").orderBy(F.col("_ingest_ts").desc())
    return (
        dlt.read("v_silver_transactions_repaired")
        .filter(F.size("_error_reasons") == 0)
        .withColumn("_rn", F.row_number().over(w_tx)).filter("_rn = 1").drop("_rn")
        .select(
            F.col("txn_id_clean").alias("transaction_id"),
            F.col("txn_dt").alias("transaction_date"),
            F.col("stock_dt").alias("stock_date"),
            F.col("product_id_int").alias("product_id"),
            F.col("customer_id_int").alias("customer_id"),
            F.col("store_id_int").alias("store_id"),
            F.col("quantity_int").alias("quantity"),
            F.col("payment_method_clean").alias("payment_method"),
            F.col("channel_clean").alias("channel"),
            F.col("promo_code_clean").alias("promo_code"),
            "is_repaired", "_ingest_ts", "_source_file", "_silver_processed_ts"
        )
    )

# ==============================================================================
# 9. silver.returns
# ==============================================================================
@dlt.view(name="v_silver_returns_repaired")
def v_silver_returns_repaired():
    return repair_returns(dlt.read("bronze.csv_returns"))

@dlt.table(
    name="silver.returns",
    comment="Cleansed POS returns linked via transaction_id",
    cluster_by=["return_date", "store_id"],
    table_properties={"quality": "silver", "pipelines.autoOptimize.managed": "true"}
)
@dlt.expect_all_or_drop({
    "has_transaction_id": "transaction_id IS NOT NULL",
    "valid_return_date": "return_date IS NOT NULL",
    "has_product_id": "product_id IS NOT NULL",
    "has_store_id": "store_id IS NOT NULL",
    "valid_return_qty": "quantity IS NOT NULL AND quantity > 0"
})
def silver_returns():
    w_ret = Window.partitionBy(
        "txn_id_clean", "product_id_int", "store_id_int", "return_dt"
    ).orderBy(F.col("_ingest_ts").desc())
    return (
        dlt.read("v_silver_returns_repaired")
        .filter(F.size("_error_reasons") == 0)
        .withColumn("_rn", F.row_number().over(w_ret)).filter("_rn = 1").drop("_rn")
        .select(
            F.col("txn_id_clean").alias("transaction_id"),
            F.col("return_dt").alias("return_date"),
            F.col("product_id_int").alias("product_id"),
            F.col("store_id_int").alias("store_id"),
            F.col("quantity_int").alias("quantity"),
            F.col("reason_clean").alias("return_reason"),
            "is_repaired", "_ingest_ts", "_silver_processed_ts"
        )
    )