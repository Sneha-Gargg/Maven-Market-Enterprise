# Databricks notebook source
from pyspark.sql import functions as F

# =========================================================
# 1. Widgets & Expected Bronze Tables
# =========================================================
dbutils.widgets.dropdown("catalog",                "maven_dev", ["maven_dev", "maven_test", "maven_prod"])
dbutils.widgets.dropdown("check_schema_evolution", "NO",        ["NO", "YES"])

CATALOG                = dbutils.widgets.get("catalog")
CHECK_SCHEMA_EVOLUTION = dbutils.widgets.get("check_schema_evolution") == "YES"
BRONZE_SCHEMA          = f"{CATALOG}.bronze"

CSV_TABLES = [
    "csv_transactions",
    "csv_returns",
    "csv_calendar",
    "csv_stores",
    "csv_regions",
    "csv_promotions",
    "csv_product_family_map",
]

TEXT_TABLES = [
    "json_order_amendments",
    "mongo_customers",
    "mongo_products",
    "kafka_online_orders",
    "kafka_inventory_events",
]

ALL_TABLES = CSV_TABLES + TEXT_TABLES
AUDIT_COLS = ["_ingest_ts", "_source_file", "_batch_id"]

# COMMAND ----------

# =========================================================
# 2. Validate Existence, Row Counts & Audit Metadata
# =========================================================
existing = {r["tableName"] for r in spark.sql(f"SHOW TABLES IN {BRONZE_SCHEMA}").collect()}
failures = []
report   = []

for tname in ALL_TABLES:
    full_name = f"{BRONZE_SCHEMA}.{tname}"
    if tname not in existing:
        failures.append(f"Missing table: {full_name}")
        report.append((tname, "MISSING", 0, "Table not found"))
        continue

    df = spark.table(full_name)
    issues = []

    missing_cols = [c for c in AUDIT_COLS if c not in df.columns]
    if tname in TEXT_TABLES and "raw_payload" not in df.columns:
        missing_cols.append("raw_payload")

    if missing_cols:
        issues.append(f"Missing columns: {missing_cols}")
        row_count = df.count()
    else:
        checks = [F.count("*").alias("cnt")] + [
            F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in AUDIT_COLS
        ]
        if tname in TEXT_TABLES:
            checks.append(F.sum(F.col("raw_payload").isNull().cast("int")).alias("null_payload"))

        stats = df.agg(*checks).first().asDict()
        row_count = int(stats["cnt"])

        if row_count == 0:
            issues.append("0 rows loaded")
        for c in AUDIT_COLS:
            if int(stats[f"null_{c}"] or 0) > 0:
                issues.append(f"Nulls in {c}")
        if tname in TEXT_TABLES and int(stats.get("null_payload") or 0) > 0:
            issues.append("Null raw_payload rows")

    if issues:
        failures.append(f"{full_name}: {'; '.join(issues)}")
        report.append((tname, "FAIL", row_count, "; ".join(issues)))
    else:
        report.append((tname, "PASS", row_count, "OK"))

# Deterministic baseline check (O1001 / E1001)
if "json_order_amendments" in existing:
    if spark.table(f"{BRONZE_SCHEMA}.json_order_amendments").filter(F.col("event_id") == "E1001").count() == 0:
        failures.append(f"{BRONZE_SCHEMA}.json_order_amendments: baseline event E1001 not found")

# Optional schema evolution check (after copying test_drops/transactions_schema_evo.csv)
if CHECK_SCHEMA_EVOLUTION and "csv_transactions" in existing:
    tx = spark.table(f"{BRONZE_SCHEMA}.csv_transactions")
    if "loyalty_tier" not in tx.columns:
        failures.append(f"{BRONZE_SCHEMA}.csv_transactions: missing evolved column 'loyalty_tier'")
    elif tx.filter(F.col("transaction_id").isin("TXN-2026-999001", "TXN-2026-999002")).count() < 2:
        failures.append(f"{BRONZE_SCHEMA}.csv_transactions: schema evolution test rows not loaded")

# COMMAND ----------

# =========================================================
# 3. Display Report & Fail Job on Error
# =========================================================
display(spark.createDataFrame(report, ["table_name", "status", "row_count", "details"]))

if failures:
    raise AssertionError("Bronze verification FAILED:\n- " + "\n- ".join(failures))

print(f"[PASS] All {len(ALL_TABLES)} Bronze tables in '{BRONZE_SCHEMA}' verified.")