# Databricks notebook source
dbutils.widgets.text("catalog", "maven_test")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog == "maven_test", "Fixture integration tests run only against isolated TEST data"

# Read-only replacement for the export's verifier that rewrites shared ops schemas.
for schema, header, lines, promotions, gross in (
    ("silver", "order_headers", "order_lines", "order_promos", "gross_order_value"),
    ("gold", "fact_online_orders", "fact_online_order_lines", "bridge_order_promotions", "gross_order_value"),
):
    row = spark.sql(f"""
    SELECT
      (SELECT COUNT(*) FROM {catalog}.{schema}.{header} WHERE order_id='O1001') AS headers,
      (SELECT COUNT(*) FROM {catalog}.{schema}.{lines} WHERE order_id='O1001') AS lines,
      (SELECT COUNT(*) FROM {catalog}.{schema}.{promotions} WHERE order_id='O1001') AS promos,
      (SELECT SUM(total_qty) FROM {catalog}.{schema}.{header} WHERE order_id='O1001') AS quantity,
      (SELECT SUM({gross}) FROM {catalog}.{schema}.{header} WHERE order_id='O1001') AS gross
    """).first()
    assert (row["headers"], row["lines"], row["promos"], row["quantity"]) == (1, 2, 3, 3), str(row)
    assert row["gross"] is not None and abs(float(row["gross"]) - 320.0) < 0.01, str(row)
assert spark.sql(f"SELECT COUNT(*) AS n FROM {catalog}.silver.quarantine_bad_records").first()["n"] > 0
print("[PASS] TEST fixtures reconcile to 1 header, 2 lines, 3 promotions, quantity 3 and gross 320.")
