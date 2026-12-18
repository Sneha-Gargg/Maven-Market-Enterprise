# Databricks notebook source
# Databricks notebook source
# MAGIC # Medallion Layer Row-Count Verification (`maven_dev` / `maven_test` / `maven_prod`)
# MAGIC Select `ALL` to compare row counts side-by-side across all three environments, or pick a single catalog.

# COMMAND ----------

dbutils.widgets.dropdown("catalog", "ALL", ["ALL", "maven_dev", "maven_test", "maven_prod"], "Catalog")
selected_catalog = dbutils.widgets.get("catalog")

target_catalogs = (
    ["maven_dev", "maven_test", "maven_prod"]
    if selected_catalog == "ALL"
    else [selected_catalog]
)

# COMMAND ----------

from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

layers = ["bronze", "silver", "gold"]
checked_at = datetime.now(timezone.utc)
results = []

for cat in target_catalogs:
    for layer in layers:
        try:
            tables = (
                spark.sql(f"SHOW TABLES IN `{cat}`.`{layer}`")
                .filter("isTemporary = false")
                .select("tableName")
                .collect()
            )
        except Exception as e:
            results.append((cat, layer, "<SCHEMA_ERROR>", -1, str(e)[:120], checked_at))
            continue

        for row in tables:
            tbl_name = row["tableName"]
            full_name = f"`{cat}`.`{layer}`.`{tbl_name}`"
            try:
                cnt = spark.table(full_name).count()
                results.append((cat, layer, tbl_name, int(cnt), "OK", checked_at))
            except Exception as e:
                results.append((cat, layer, tbl_name, -1, str(e)[:120], checked_at))

schema = StructType([
    StructField("catalog", StringType(), False),
    StructField("layer", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("row_count", LongType(), False),
    StructField("status", StringType(), False),
    StructField("checked_at_utc", TimestampType(), False),
])

layer_order = F.when(F.col("layer") == "bronze", 1).when(F.col("layer") == "silver", 2).otherwise(3)

df_counts = (
    spark.createDataFrame(results, schema=schema)
    .orderBy("catalog", layer_order, "table_name")
)

display(df_counts)


# Side-by-side comparison across maven_dev, maven_test, and maven_prod
if selected_catalog == "ALL":
    df_pivot = (
        df_counts
        .filter(F.col("status") == "OK")
        .groupBy("layer", "table_name")
        .pivot("catalog", ["maven_dev", "maven_test", "maven_prod"])
        .agg(F.first("row_count"))
        .orderBy(layer_order, "table_name")
    )
    display(df_pivot)


# Summary totals per catalog and layer
display(
    df_counts
    .filter(F.col("status") == "OK")
    .groupBy("catalog", "layer")
    .agg(
        F.count("*").alias("table_count"),
        F.sum("row_count").alias("total_rows"),
        F.max("checked_at_utc").alias("checked_at_utc")
    )
    .orderBy("catalog", layer_order)
)