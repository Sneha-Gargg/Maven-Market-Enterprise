# Databricks notebook source
"""Drain this environment's two Kafka topics to its dedicated live landing path."""
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

for name in ("catalog", "target_env", "secret_scope", "topic_orders", "topic_inventory", "repo_root"):
    dbutils.widgets.text(name, "")

env = dbutils.widgets.get("target_env")
catalog = dbutils.widgets.get("catalog")
assert env in ("dev", "test", "prod") and catalog == f"maven_{env}", "Environment mismatch"
scope = dbutils.widgets.get("secret_scope").strip()
orders = dbutils.widgets.get("topic_orders").strip()
inventory = dbutils.widgets.get("topic_inventory").strip()
assert scope and orders and inventory and orders != inventory, "Configure the target's Kafka scope and two distinct topics"
if env != "dev":
    assert {orders, inventory}.isdisjoint({"online-orders", "inventory-events"}), "DEV topics are prohibited in TEST and PROD"

source = Path(dbutils.widgets.get("repo_root")) / "src/setup/seeding_scripts"
sys.path.insert(0, str(source))
from utils.connections import get_kafka_jaas_config

bootstrap, jaas = get_kafka_jaas_config(dbutils, scope)
volume_root = f"/Volumes/{catalog}/landing/live_kafka"
landing_root = f"{volume_root}/data"
checkpoint_root = f"{volume_root}/checkpoints"
landed_at = datetime.now(timezone.utc).isoformat()

for folder, topic in (("orders", orders), ("inventory", inventory)):
    destination = f"{landing_root}/{folder}"
    dbutils.fs.mkdirs(destination)
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", jaas)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 10000)
        .option("failOnDataLoss", "true")
        .load()
        .selectExpr("CAST(key AS STRING) AS event_key", "CAST(value AS STRING) AS raw_payload",
                    "topic AS kafka_topic", "partition AS kafka_partition", "offset AS kafka_offset",
                    "timestamp AS kafka_timestamp")
        .withColumn("landed_at", F.to_timestamp(F.lit(landed_at)))
    )
    query = (stream.writeStream.format("json").outputMode("append")
             .option("checkpointLocation", f"{checkpoint_root}/{folder}")
             .trigger(availableNow=True).start(destination))
    query.awaitTermination()
    print(f"Completed {folder} Kafka drain. Input records this run: {sum(p['numInputRows'] for p in query.recentProgress)}")
