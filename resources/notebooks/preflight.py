# Databricks notebook source
"""Validate the selected environment and the actual landed inputs used by this job."""
for key, default in {"catalog": "maven_dev", "target_env": "dev", "workspace_id": "7405611654917779", "landing_path": ""}.items():
    dbutils.widgets.text(key, default)
catalog = dbutils.widgets.get("catalog").strip()
env = dbutils.widgets.get("target_env").strip()
assert env in ("dev", "test", "prod") and catalog == f"maven_{env}"
landing_path = dbutils.widgets.get("landing_path").strip().rstrip("/")
landing_path = landing_path or f"/Volumes/{catalog}/landing/synthetic_files"
assert landing_path.startswith(f"/Volumes/{catalog}/landing/"), "Landing path must belong to the run catalog"
volume_name = landing_path.split("/")[4].replace("`", "``")
actual = str(dbutils.notebook.entry_point.getDbutils().notebook().getContext().workspaceId().get())
assert actual == dbutils.widgets.get("workspace_id"), "Wrong workspace"
assert spark.sql("SELECT try_to_date('12/01/2026','MM/dd/yyyy') AS d").first().d is not None
spark.sql(f"DESCRIBE VOLUME {catalog}.landing.`{volume_name}`").collect()
folders = ["transactions", "returns", "calendar", "stores", "regions", "promotions",
           "product_family_map", "order_amendments"]
for name in ("live_sources", "secret_scope", "mongo_db", "topic_orders", "topic_inventory"):
    dbutils.widgets.text(name, "")
if dbutils.widgets.get("live_sources") == "true":
    scope, database, orders, inventory = (dbutils.widgets.get(k).strip() for k in
                                         ("secret_scope", "mongo_db", "topic_orders", "topic_inventory"))
    assert scope and database and orders and inventory and orders != inventory, "Incomplete live source settings"
    if env != "dev":
        assert database != "maven_market" and {orders, inventory}.isdisjoint({"online-orders", "inventory-events"})
    spark.sql(f"DESCRIBE VOLUME {catalog}.landing._checkpoints").collect()
else:
    folders += ["mongo_customers", "mongo_products", "kafka_online_orders", "kafka_inventory_events"]
for folder in folders:
    source = f"{landing_path}/{folder}/"
    assert any(not item.isDir() for item in dbutils.fs.ls(source)), f"Missing landed input: {source}"
print(f"PASS preflight: {env}; correct workspace/catalog; {len(folders)} input folders available")
