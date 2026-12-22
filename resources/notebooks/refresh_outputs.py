# Databricks notebook source
"""Prepare operations tables and the supplied semantic sales view after refresh."""
import sys
from pathlib import Path

dbutils.widgets.text("catalog", "maven_dev")
dbutils.widgets.text("local_tz", "Asia/Kolkata")
dbutils.widgets.text("repo_root", "")
dbutils.widgets.text("runtime_sp", "")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog in ("maven_dev", "maven_test", "maven_prod")
root = Path(dbutils.widgets.get("repo_root"))
dbutils.notebook.run(str(root / "src/ops/01_ops_bootstrap"), 900,
                    {"catalog": catalog, "local_tz": dbutils.widgets.get("local_tz")})
if catalog == "maven_dev":
    sys.path.insert(0, str(root / "resources"))
    from gold_governance import gold_policy_statements

    if not spark.catalog.databaseExists(f"{catalog}.governance"):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.governance").collect()
    functions = {row.routine_name for row in spark.sql(
        f"SELECT routine_name FROM {catalog}.information_schema.routines WHERE routine_schema = 'governance'"
    ).collect()}
    row_filters = {row.table_name for row in spark.sql(
        f"SELECT table_name FROM {catalog}.information_schema.row_filters WHERE table_schema = 'gold'"
    ).collect()}
    column_masks = {(row.table_name, row.column_name) for row in spark.sql(
        f"SELECT table_name, column_name FROM {catalog}.information_schema.column_masks WHERE table_schema = 'gold'"
    ).collect()}
    for statement in gold_policy_statements(catalog, dbutils.widgets.get("runtime_sp"),
                                            existing_functions=functions,
                                            existing_row_filters=row_filters, existing_column_masks=column_masks):
        spark.sql(statement).collect()

query = (root / "resources/sql/semantic_sales_view.sql").read_text(encoding="utf-8")
spark.sql(query.replace("__CATALOG__", catalog)).collect()
print(f"Prepared {catalog}.ops and the supplied semantic sales view")
