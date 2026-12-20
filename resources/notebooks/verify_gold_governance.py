# Databricks notebook source
"""Check the catalog administrator's Gold policies after a refresh."""
import sys
from pathlib import Path

for parameter in ("catalog", "repo_root"):
    dbutils.widgets.text(parameter, "")
catalog = dbutils.widgets.get("catalog")
assert catalog in ("maven_dev", "maven_test", "maven_prod"), "Unknown catalog"
if catalog == "maven_dev":
    dbutils.notebook.exit("Gold policy verification applies to TEST and PROD.")

root = Path(dbutils.widgets.get("repo_root"))
sys.path.insert(0, str(root / "resources"))
from gold_governance import COLUMN_MASKS, REGIONAL_TABLES

filters = spark.sql(f"""
    SELECT table_name
    FROM {catalog}.information_schema.row_filters
    WHERE schema_name = 'gold' AND filter_catalog = '{catalog}' AND filter_schema = 'governance'
      AND filter_name = 'rls_sales_region' AND filter_col_usage = 'sales_region'
""").collect()
masks = spark.sql(f"""
    SELECT table_name, column_name, mask_name
    FROM {catalog}.information_schema.column_masks
    WHERE schema_name = 'gold' AND mask_catalog = '{catalog}' AND mask_schema = 'governance'
""").collect()
missing_filters = set(REGIONAL_TABLES) - {row.table_name for row in filters}
missing_masks = set(COLUMN_MASKS) - {tuple(row) for row in masks}
assert not missing_filters and not missing_masks, f"Missing filters {sorted(missing_filters)} or masks {sorted(missing_masks)}"

assert spark.sql(f"SELECT COUNT(*) FROM {catalog}.gold.fact_sales").first()[0] > 0
assert spark.sql(f"""SELECT COUNT(*) FROM {catalog}.gold.dim_customer
                     WHERE first_name IS NOT NULL AND first_name <> 'MASKED'""").first()[0] > 0
print(f"PASS Gold governance attachment and runtime reads in {catalog}")
