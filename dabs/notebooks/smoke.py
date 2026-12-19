# Databricks notebook source
"""Read-only medallion contract and optional deterministic integration checks."""
import json
from pathlib import Path

dbutils.widgets.text("catalog", "maven_dev")
dbutils.widgets.text("repo_root", "")
dbutils.widgets.text("integration", "NO")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog in ("maven_dev", "maven_test", "maven_prod")
root = Path(dbutils.widgets.get("repo_root"))
contract = json.loads((root / "dabs/table_contract.json").read_text())
missing = [name for name in contract["tables"] if not spark.catalog.tableExists(f"{catalog}.{name}")]
assert not missing, f"Missing medallion objects: {missing}"
for name in ("bronze.csv_transactions", "silver.sales_transactions", "gold.fact_sales", "gold.dim_customer"):
    assert spark.table(f"{catalog}.{name}").limit(1).count() == 1, f"Empty required table: {name}"

if dbutils.widgets.get("integration") == "YES":
    assert catalog == "maven_test", "Integration gate requires TEST"
    for schema, header, lines, promos in (
        ("silver", "order_headers", "order_lines", "order_promos"),
        ("gold", "fact_online_orders", "fact_online_order_lines", "bridge_order_promotions"),
    ):
        row = spark.sql(f"""
            SELECT
              (SELECT count(*) FROM {catalog}.{schema}.{header} WHERE order_id='O1001') AS headers,
              (SELECT count(*) FROM {catalog}.{schema}.{lines} WHERE order_id='O1001') AS lines,
              (SELECT count(*) FROM {catalog}.{schema}.{promos} WHERE order_id='O1001') AS promos,
              (SELECT CAST(gross_order_value AS DOUBLE) FROM {catalog}.{schema}.{header} WHERE order_id='O1001') AS gross
        """).first()
        assert (row.headers, row.lines, row.promos) == (1, 2, 3), f"{schema}: bad O1001 grains: {row}"
        assert abs(row.gross - 320.0) < 0.01, f"{schema}: bad O1001 gross: {row}"
    qty = spark.sql(f"SELECT total_qty FROM {catalog}.silver.order_headers WHERE order_id='O1001'").first()
    assert qty.total_qty == 3
    assert spark.table(f"{catalog}.silver.quarantine_bad_records").limit(1).count() == 1, "Expected intentional bad-data fixture to reach quarantine"
print(f"PASS: {catalog}: {len(contract['tables'])} medallion objects; integration={dbutils.widgets.get('integration')}")
