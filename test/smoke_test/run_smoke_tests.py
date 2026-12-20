# Databricks notebook source
"""Post-deployment smoke: expected objects, readable/nonempty core tables."""
import json
import sys
from pathlib import Path

dbutils.widgets.text("catalog", "maven_dev")
dbutils.widgets.text("repo_root", "")
for key in ("workspace_id", "job_id", "job_run_id"):
    dbutils.widgets.text(key, "")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog in ("maven_dev", "maven_test", "maven_prod")
root = Path(dbutils.widgets.get("repo_root"))
tables = json.loads((root / "resources/table_contract.json").read_text(encoding="utf-8"))["tables"]
missing = [name for name in tables if not spark.catalog.tableExists(f"{catalog}.{name}")]
assert not missing, f"Missing objects: {missing}"
for name in ("bronze.csv_transactions", "silver.sales_transactions", "gold.fact_sales", "gold.dim_customer"):
    assert spark.table(f"{catalog}.{name}").limit(1).count() == 1, f"Empty core table: {name}"
print(f"PASS smoke: {catalog}; {len(tables)} expected objects and four nonempty core tables")

# System testing shares this final task/compute; it has no separate Databricks Job.
sys.path.insert(0, str(root / "test/system_test"))
from system_checks import run_system_checks
system_result = run_system_checks(spark, catalog, root, *(dbutils.widgets.get(key) for key in ("workspace_id", "job_id", "job_run_id")))
dbutils.notebook.exit(json.dumps({"catalog": catalog, "smoke": "PASS", "system": system_result,
                                 "expected_objects": len(tables), "nonempty_core_tables": 4}))
