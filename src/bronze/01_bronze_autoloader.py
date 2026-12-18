# Databricks notebook source
# Databricks notebook source
import dlt
from pyspark.sql import functions as F

# =========================================================
# 1. Pipeline Configuration (Multi-Env Safe for Dev/Test/Prod)
# =========================================================
CATALOG = (
    spark.conf.get("catalog", "")
    or spark.conf.get("pipelines.catalog", "")
    or "maven_dev"
).strip()

LANDING_PATH = (
    spark.conf.get("landing_path", "").strip()
    or f"/Volumes/{CATALOG}/landing/synthetic_files"
)

BATCH_ID_CONF = spark.conf.get("batch_id", "").strip()

# Config-driven dataset list (Req 19: single reusable ingestion function)
DATASETS = [
    {"name": "csv_transactions",       "path": "transactions",       "format": "csv",  "source": "pos_csv"},
    {"name": "csv_returns",            "path": "returns",            "format": "csv",  "source": "pos_csv"},
    {"name": "csv_calendar",           "path": "calendar",           "format": "csv",  "source": "pos_csv"},
    {"name": "csv_stores",             "path": "stores",             "format": "csv",  "source": "pos_csv"},
    {"name": "csv_regions",            "path": "regions",            "format": "csv",  "source": "pos_csv"},
    {"name": "csv_promotions",         "path": "promotions",         "format": "csv",  "source": "reference_csv"},
    {"name": "csv_product_family_map", "path": "product_family_map", "format": "csv",  "source": "reference_csv"},
    {"name": "json_order_amendments",  "path": "order_amendments",   "format": "text", "source": "batch_json"},
    {"name": "mongo_customers",        "path": "mongo_customers",    "format": "text", "source": "mongodb"},
    {"name": "mongo_products",         "path": "mongo_products",     "format": "text", "source": "mongodb"},
]

# =========================================================
# 2. Reusable Auto Loader Bronze Table Factory
# =========================================================
def create_bronze_table(cfg):
    @dlt.table(
        name=f"bronze.{cfg['name']}",
        comment=f"Raw append-only Bronze table for {cfg['name']} ({cfg['source']})",
        table_properties={
            "quality": "bronze",
            "pipelines.autoOptimize.managed": "true",
        },
    )
    def _bronze():
        reader = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", cfg["format"])
        )

        if cfg["format"] == "csv":
            reader = (
                reader
                .option("header", "true")
                .option("cloudFiles.inferColumnTypes", "false")
                .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                .option("cloudFiles.rescuedDataColumn", "_rescued_data")
            )
        else:
            reader = reader.option("cloudFiles.schemaEvolutionMode", "none")

        df = reader.load(f"{LANDING_PATH}/{cfg['path']}")

        if cfg["format"] == "text":
            df = df.withColumnRenamed("value", "raw_payload")
            if cfg["source"] == "batch_json":
                df = df.withColumn("event_id", F.get_json_object("raw_payload", "$.event_id"))
            elif cfg["name"] == "mongo_customers":
                df = df.withColumn("customer_id", F.get_json_object("raw_payload", "$.customer_id"))
            elif cfg["name"] == "mongo_products":
                df = df.withColumn("product_id", F.get_json_object("raw_payload", "$.product_id"))

        batch_expr = (
            F.lit(BATCH_ID_CONF)
            if BATCH_ID_CONF
            else F.concat(
                F.lit(f"{cfg['name']}_{CATALOG}_"),
                F.date_format(F.current_timestamp(), "yyyyMMdd_HHmmss"),
            )
        )

        return df.select(
            "*",
            F.current_timestamp().alias("_ingest_ts"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_file_mod_ts"),
            F.lit(cfg["source"]).alias("_source_system"),
            batch_expr.alias("_batch_id"),
        )

for dataset in DATASETS:
    create_bronze_table(dataset)