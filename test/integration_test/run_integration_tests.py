# Databricks notebook source
"""Cross-layer reconciliation, JSON grains, deduplication and quarantine checks."""
import json
from datetime import datetime, timezone
from pathlib import Path

dbutils.widgets.text("catalog", "maven_dev")
dbutils.widgets.text("repo_root", "")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog in ("maven_dev", "maven_test", "maven_prod")
root = Path(dbutils.widgets.get("repo_root"))
run_ts = datetime.now(timezone.utc).isoformat()

# These are the supplied normal Bronze/Silver contracts. Optional schema/restore
# demonstrations are excluded from this small unit/integration/smoke workflow.
dbutils.notebook.run(str(root / "src/bronze/03_bronze_dq_verification"), 900,
                    {"catalog": catalog, "check_schema_evolution": "NO", "check_rescued_data": "NO"})
dbutils.notebook.run(str(root / "src/silver/05_silver_dq_verification"), 900,
                    {"catalog": catalog, "sync_ops_tables": "NO"})
queries = json.loads((root / "test/integration_test/reconciliation_queries.json").read_text(encoding="utf-8"))["queries"]
assert len(queries) == 4
for query in queries:
    spark.sql(query.replace("__CATALOG__", catalog).replace("__RUN_TS__", run_ts)).collect()
recon = spark.sql(f"SELECT metric,status,unexplained FROM {catalog}.ops.reconciliation_results WHERE run_ts=to_timestamp('{run_ts}')").collect()
assert len(recon) == 4 and all(r.status == "PASS" for r in recon), f"Financial reconciliation failed: {recon}"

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
    assert (row.headers, row.lines, row.promos) == (1, 2, 3), f"{schema}: O1001 grains failed: {row}"
    assert row.gross is not None and abs(row.gross - 320.0) < 0.01, f"{schema}: O1001 revenue failed: {row}"
assert spark.sql(f"SELECT total_qty FROM {catalog}.silver.order_headers WHERE order_id='O1001'").first().total_qty == 3
assert spark.table(f"{catalog}.silver.quarantine_bad_records").limit(1).count() == 1, "Intentional invalid fixture did not reach quarantine"
if catalog == "maven_test":
    rejected = spark.sql(f"SELECT COUNT(*) AS n FROM {catalog}.silver.quarantine_bad_records WHERE raw_payload LIKE '%DAB-TEST-%'").first().n
    assert rejected >= 6, f"Expected six TEST invalid-input cases in quarantine, got {rejected}"
    duplicates = spark.sql(f"SELECT event_id FROM {catalog}.bronze.json_order_amendments WHERE get_json_object(raw_payload,'$.order_id')='O1001' GROUP BY event_id HAVING COUNT(*)>1").collect()
    assert duplicates, "Duplicate TEST event was not ingested"
    assert spark.sql(f"SELECT COUNT(*) AS n FROM {catalog}.bronze.json_order_amendments WHERE raw_payload LIKE '%dabs_optional_field%'").first().n > 0
dbutils.notebook.exit(json.dumps({"result": "PASS", "test_type": "integration", "catalog": catalog,
                  "financial_reconciliations": len(recon), "o1001_grains": [1, 2, 3], "o1001_gross": 320.0}))
