# Databricks notebook source
"""Read-only checks before an explicitly enabled workflow; never seeds or deletes."""
from pathlib import Path

for key, default in {
    "catalog": "maven_dev", "target_env": "dev", "purpose": "refresh",
    "workspace_id": "7405611654917779", "secret_scope": "kv-pysparksurvivors3",
    "mongo_db": "maven_market", "topic_orders": "online-orders",
    "topic_inventory": "inventory-events", "confirm_source_writes": "NO",
}.items():
    dbutils.widgets.text(key, default)
p = {key: dbutils.widgets.get(key).strip() for key in (
    "catalog", "target_env", "purpose", "workspace_id", "secret_scope", "mongo_db",
    "topic_orders", "topic_inventory", "confirm_source_writes",
)}
assert p["target_env"] in ("dev", "test", "prod")
assert p["catalog"] == f"maven_{p['target_env']}"
assert p["purpose"] in ("refresh", "ingest", "seed", "quality")
actual_workspace = str(dbutils.notebook.entry_point.getDbutils().notebook().getContext().workspaceId().get())
assert actual_workspace == p["workspace_id"], "Wrong workspace"
if p["target_env"] != "dev":
    suffix = p["target_env"]
    assert p["mongo_db"] == f"maven_market_{suffix}", "Environment MongoDB isolation is required"
    assert p["topic_orders"] == f"online-orders-{suffix}"
    assert p["topic_inventory"] == f"inventory-events-{suffix}"

# Validate the new code's date-function dependency without modifying its expressions.
assert spark.sql("SELECT try_to_date('12/01/2026', 'MM/dd/yyyy') AS d").first()["d"] is not None
catalog = p["catalog"]
for volume in ("raw_files", "synthetic_files", "_checkpoints"):
    spark.sql(f"DESCRIBE VOLUME {catalog}.landing.{volume}").collect()

if p["purpose"] in ("seed", "ingest"):
    assert p["confirm_source_writes"] == "YES", "Source writes require explicit confirm_source_writes=YES"
    keys = {item.key for item in dbutils.secrets.list(p["secret_scope"])}
    assert {"mongodb-connectionstring", "kafka-bootstrap", "kafka-api-key", "kafka-api-secret"} <= keys
    # The supplied generators can fall back to DEV raw files. Require this env's
    # raw references so that their fallback cannot silently cross environments.
    raw = Path(f"/Volumes/{catalog}/landing/raw_files")
    for name in ("stores/MavenMarket_Stores.csv", "products/MavenMarket_Products.csv", "customers/MavenMarket_Customers.csv"):
        assert (raw / name).is_file(), f"Provide this environment's raw reference file first: {name}"

if p["purpose"] == "refresh":
    landing = f"/Volumes/{catalog}/landing/synthetic_files"
    folders = (
        "transactions", "returns", "calendar", "stores", "regions", "promotions",
        "product_family_map", "order_amendments", "mongo_customers", "mongo_products",
        "kafka_online_orders", "kafka_inventory_events",
    )
    for folder in folders:
        assert any(not f.isDir() for f in dbutils.fs.ls(f"{landing}/{folder}/")), f"Missing landed input: {folder}"

print(f"Preflight passed: {p['target_env']} / {p['purpose']} / workspace {actual_workspace}")
