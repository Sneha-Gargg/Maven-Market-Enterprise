# Databricks notebook source
import re

dbutils.widgets.text("catalog", "maven_dev")
dbutils.widgets.text("target_env", "dev")
dbutils.widgets.text("secret_scope", "kv-pysparksurvivors3")
dbutils.widgets.text("allow_shared_secret_scope", "NO")
dbutils.widgets.text("mongo_db", "maven_market")
dbutils.widgets.text("topic_orders", "online-orders")
dbutils.widgets.text("topic_inventory", "inventory-events")
dbutils.widgets.text("workspace_id", "7405611654917779")
dbutils.widgets.text("refresh_mode", "daily")

catalog = dbutils.widgets.get("catalog").strip()
env = dbutils.widgets.get("target_env").strip()
assert env in ("dev", "test", "prod"), "Unknown environment"
assert catalog == f"maven_{env}", "Catalog must match the selected bundle target"
assert dbutils.widgets.get("workspace_id") == "7405611654917779", "Unexpected workspace"
assert dbutils.widgets.get("refresh_mode") in ("daily", "stream"), "Unknown refresh mode"
scope = dbutils.widgets.get("secret_scope").strip()
sources = {k: dbutils.widgets.get(k).strip() for k in ("mongo_db", "topic_orders", "topic_inventory")}
assert all(re.fullmatch(r"[A-Za-z0-9_.-]+", v) for v in sources.values()), "Invalid source name"
assert sources["topic_orders"] != sources["topic_inventory"], "Topics must be distinct"
if env != "dev":
    shared_scope = dbutils.widgets.get("allow_shared_secret_scope").strip()
    assert shared_scope in ("NO", "YES"), "Invalid shared-scope setting"
    assert scope != "kv-pysparksurvivors3" or (env == "test" and shared_scope == "YES"), (
        "Shared connection credentials require the explicit TEST opt-in"
    )
    assert sources["mongo_db"] != "maven_market", "TEST/PROD must use a separate Mongo database"
    assert sources["topic_orders"] != "online-orders", "TEST/PROD must use a separate order topic"
    assert sources["topic_inventory"] != "inventory-events", "TEST/PROD must use a separate inventory topic"

# Inspect key names only. Never display or store credential values.
keys = {key.key for key in dbutils.secrets.list(scope)}
required = {"mongodb-connectionstring", "kafka-bootstrap", "kafka-api-key", "kafka-api-secret"}
assert required <= keys, f"Missing secret keys: {sorted(required - keys)}"
for schema in ("landing", "bronze", "silver", "gold", "ops"):
    spark.sql(f"DESCRIBE SCHEMA {catalog}.{schema}").collect()
# Detect incompatible legacy verifier schemas without dropping any objects.
contracts = {
    "dq_rule_results": {"run_id", "update_id", "dataset", "checked_count", "passed_count", "failed_count", "severity"},
    "dq_quarantine": {"quarantine_id", "payload_redacted", "first_seen_ts", "last_seen_ts"},
    "stream_health": {"measured_at", "stream_name", "lag_seconds", "slo_status"},
    "reconciliation_results": {"run_ts", "metric", "unexplained", "status"},
}
for table, columns in contracts.items():
    name = f"{catalog}.ops.{table}"
    if spark.catalog.tableExists(name):
        assert columns <= set(spark.table(name).columns), (
            f"Incompatible existing schema for {name}; review an administrator-managed migration. "
            "The bundle does not drop or replace existing ops tables."
        )
base = f"/Volumes/{catalog}/landing"
dbutils.fs.ls(f"{base}/synthetic_files")
dbutils.fs.ls(f"{base}/_checkpoints")
for folder in ("transactions", "returns", "calendar", "stores", "regions", "promotions",
               "product_family_map", "order_amendments"):
    assert dbutils.fs.ls(f"{base}/synthetic_files/{folder}"), f"No source files in {folder}"
print(f"[PASS] {env} prerequisites checked. External connectivity is verified by ingestion tasks.")
