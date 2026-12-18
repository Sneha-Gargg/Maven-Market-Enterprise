# Databricks notebook source
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

dbutils.widgets.text("catalog", "maven_test")
dbutils.widgets.text("secret_scope", "kv-pysparksurvivors3")
dbutils.widgets.text("mongo_db", "maven_market_test")
dbutils.widgets.text("topic_orders", "online-orders-test")
dbutils.widgets.text("topic_inventory", "inventory-events-test")
dbutils.widgets.text("repo_root", "")

catalog = dbutils.widgets.get("catalog").strip()
database = dbutils.widgets.get("mongo_db").strip()
orders = dbutils.widgets.get("topic_orders").strip()
inventory = dbutils.widgets.get("topic_inventory").strip()
scope = dbutils.widgets.get("secret_scope").strip()
repo_root = Path(dbutils.widgets.get("repo_root").strip())
assert str(repo_root).startswith("/Workspace/"), "Expected deployed bundle source path"
sys.path.insert(0, str(repo_root / "ops"))
sys.path.insert(0, str(repo_root / "src/setup/seeding_scripts"))
from _test_fixture_rules import validate_test_destination, load_snapshot_documents, build_fixture_events
from utils.connections import get_mongo_client
from pymongo import ReplaceOne
from confluent_kafka import Producer, KafkaException, KafkaError
from confluent_kafka.admin import AdminClient, NewTopic

validate_test_destination(catalog, database, orders, inventory)
checkpoint_root = Path(f"/Volumes/{catalog}/landing/_checkpoints/test_fixtures")
checkpoint_root.mkdir(parents=True, exist_ok=True)
marker = checkpoint_root / "ready_v1.json"
if marker.exists():
    ready = json.loads(marker.read_text(encoding="utf-8"))
    validate_test_destination(ready["catalog"], ready["database"], ready["orders"], ready["inventory"])
    print("[PASS] Owned TEST fixtures were already initialized; no new fixture messages published.")
    dbutils.notebook.exit("TEST fixtures already prepared")

landing = Path(f"/Volumes/{catalog}/landing/synthetic_files")
snapshots = {name: load_snapshot_documents(landing / ("mongo_" + name)) for name in ("customers", "products")}
client = get_mongo_client(dbutils, scope)
try:
    client.admin.command("ping")
    test_db = client[database]
    manifests = test_db["_capstone_fixture_manifests"]
    manifest = manifests.find_one({"_id": "maven_test_v1"})
    if manifest is None:
        if any(test_db[name].find_one({}, {"_id": 1}) is not None for name in snapshots):
            raise RuntimeError("TEST Mongo collections already contain unowned data; initialization refused")
        manifest = {"_id": "maven_test_v1", "event_time": datetime.now(timezone.utc).isoformat(), "status": "preparing"}
        manifests.insert_one(manifest)
    for name, documents in snapshots.items():
        test_db[name].bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in documents], ordered=False)
        print(f"[TEST FIXTURE] {name}: {len(documents)} snapshot documents ensured in isolated database")
    manifests.update_one({"_id": "maven_test_v1"}, {"$set": {"status": "mongo_ready"}})

    connection = {
        "bootstrap.servers": dbutils.secrets.get(scope=scope, key="kafka-bootstrap"),
        "security.protocol": "SASL_SSL", "sasl.mechanisms": "PLAIN",
        "sasl.username": dbutils.secrets.get(scope=scope, key="kafka-api-key"),
        "sasl.password": dbutils.secrets.get(scope=scope, key="kafka-api-secret"),
        "socket.timeout.ms": 30000,
    }
    admin = AdminClient(connection)
    present = admin.list_topics(timeout=30).topics
    missing = [NewTopic(name, num_partitions=1, replication_factor=-1) for name in (orders, inventory) if name not in present]
    if missing:
        for topic, future in admin.create_topics(missing, request_timeout=30, operation_timeout=30).items():
            try:
                future.result(timeout=40)
            except KafkaException as error:
                if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
            print(f"[TEST FIXTURE] Topic available: {topic}")
    producer = Producer({**connection, "enable.idempotence": True, "acks": "all", "message.timeout.ms": 60000})
    payloads = build_fixture_events(snapshots["customers"], snapshots["products"], manifest["event_time"])
    failures = []

    def delivered(error, message):
        if error is not None:
            failures.append(str(error))

    for topic, payload in zip((orders, inventory), payloads):
        producer.produce(topic, key=payload["event_id"].encode(), value=json.dumps(payload).encode(), on_delivery=delivered)
    remaining = producer.flush(timeout=70)
    assert remaining == 0 and not failures, "TEST Kafka fixture delivery failed"
    ready = {"catalog": catalog, "database": database, "orders": orders, "inventory": inventory,
             "mongo_counts": {k: len(v) for k, v in snapshots.items()}, "event_time": manifest["event_time"]}
    marker.write_text(json.dumps(ready, indent=2), encoding="utf-8")
    manifests.update_one({"_id": "maven_test_v1"}, {"$set": {"status": "ready"}})
    print("[PASS] Isolated TEST Mongo fixtures and exactly two bounded Kafka fixture messages prepared.")
finally:
    client.close()
