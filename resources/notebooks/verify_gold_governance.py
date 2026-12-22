# Databricks notebook source
"""Check the catalog administrator's Gold policies after a refresh."""
import sys
from pathlib import Path

for parameter in ("catalog", "repo_root"):
    dbutils.widgets.text(parameter, "")
catalog = dbutils.widgets.get("catalog")
assert catalog in ("maven_dev", "maven_test", "maven_prod"), "Unknown catalog"
if catalog == "maven_dev":
    # Check effective reads under the job identity. An attached policy can
    # silently produce an empty join even when Unity Catalog SELECT succeeds.
    scope = spark.sql(f"""
        SELECT
          (SELECT COUNT(*) FROM {catalog}.silver.stores) AS stores,
          (SELECT COUNT(*) FROM {catalog}.gold.dim_store) AS visible_stores,
          (SELECT COUNT(cost) FROM {catalog}.silver.products) AS priced,
          (SELECT COUNT(cost) FROM {catalog}.gold.dim_product) AS visible_prices,
          (SELECT COUNT(*) FROM {catalog}.gold.fact_sales) AS sales,
          (SELECT COUNT(gross_profit) FROM {catalog}.gold.fact_sales) AS profits,
          (SELECT COUNT(*) FROM {catalog}.silver.order_headers) AS headers,
          (SELECT COUNT(*) FROM {catalog}.gold.fact_online_orders) AS visible_headers
    """).first()
    assert scope.stores == scope.visible_stores > 0 and scope.headers == scope.visible_headers > 0, (
        f"DEV region coverage incomplete. Check rls_sales_region for the job identity: {scope}"
    )
    assert scope.priced == scope.visible_prices > 0 and scope.sales > 0 and scope.profits > 0, (
        f"DEV sales or cost data missing. Check Gold refresh and mask_fin_12 / mask_fin: {scope}"
    )
    dbutils.notebook.exit(f"PASS DEV Gold coverage: {scope}")

root = Path(dbutils.widgets.get("repo_root"))
sys.path.insert(0, str(root / "resources"))
from gold_governance import COLUMN_MASKS, REGIONAL_TABLES

filters = spark.sql(f"""
    SELECT table_name
    FROM {catalog}.information_schema.row_filters
    WHERE table_schema = 'gold'
      AND filter_name = '{catalog}.governance.rls_sales_region' AND target_columns = 'sales_region'
""").collect()
masks = spark.sql(f"""
    SELECT table_name, column_name, mask_name
    FROM {catalog}.information_schema.column_masks
    WHERE table_schema = 'gold'
""").collect()
missing_filters = set(REGIONAL_TABLES) - {row.table_name for row in filters}
expected_masks = {(table, column, f"{catalog}.governance.{name}")
                  for table, column, name in COLUMN_MASKS}
missing_masks = expected_masks - {tuple(row) for row in masks}
assert not missing_filters and not missing_masks, f"Missing filters {sorted(missing_filters)} or masks {sorted(missing_masks)}"

assert spark.sql(f"SELECT COUNT(*) FROM {catalog}.gold.fact_sales").first()[0] > 0
assert spark.sql(f"""SELECT COUNT(*) FROM {catalog}.gold.dim_customer
                     WHERE first_name IS NOT NULL AND first_name <> 'MASKED'""").first()[0] > 0
print(f"PASS Gold governance attachment and runtime reads in {catalog}")
