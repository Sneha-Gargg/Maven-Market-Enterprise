# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
dbutils.widgets.text("catalog", "maven_dev")
catalog = dbutils.widgets.get("catalog").strip()

required_schemas = {"landing", "bronze", "silver", "gold", "ops", "governance"}
existing_schemas = {
    r["databaseName"] for r in spark.sql(f"SHOW SCHEMAS IN {catalog}").collect()
}
missing = required_schemas - existing_schemas
assert not missing, f"[FAIL] Missing schemas in {catalog}: {missing}"

gold_tables = {r["tableName"] for r in spark.sql(f"SHOW TABLES IN {catalog}.gold").collect()}
if "fact_sales" in gold_tables:
    cnt = spark.table(f"{catalog}.gold.fact_sales").count()
    assert cnt > 0, f"[FAIL] {catalog}.gold.fact_sales is empty!"

print(f"[PASS] Post-deployment smoke test succeeded on '{catalog}' (schemas={sorted(existing_schemas)})")
