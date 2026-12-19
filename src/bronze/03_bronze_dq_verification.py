# Databricks notebook source
# Databricks notebook source
from pyspark.sql import functions as F

# ==============================================================================
# 1. Widgets & Expected Bronze Contracts
# ==============================================================================
VALID_CATALOGS = ["maven_dev", "maven_test", "maven_prod"]
dbutils.widgets.dropdown("catalog",                "maven_dev", VALID_CATALOGS)
dbutils.widgets.dropdown("check_schema_evolution", "NO",        ["NO", "YES"])
dbutils.widgets.dropdown("check_rescued_data",     "NO",        ["NO", "YES"])

raw_catalog = dbutils.widgets.get("catalog").strip()
CATALOG     = raw_catalog if raw_catalog in VALID_CATALOGS else "maven_dev"

CHECK_SCHEMA_EVOLUTION = dbutils.widgets.get("check_schema_evolution") == "YES"
CHECK_RESCUED_DATA     = dbutils.widgets.get("check_rescued_data") == "YES"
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

PAYLOAD_TABLES = [
    "json_order_amendments",
    "mongo_customers",
    "mongo_products",
    "kafka_online_orders",
    "kafka_inventory_events",
]

KAFKA_TABLES = ["kafka_online_orders", "kafka_inventory_events"]
ALL_TABLES   = CSV_TABLES + PAYLOAD_TABLES
AUDIT_COLS   = ["_ingest_ts", "_source_file", "_file_mod_ts", "_source_system", "_batch_id"]

# COMMAND ----------

# ==============================================================================
# 2. Validate Existence, Row Counts, Audit Metadata & Reference Contracts
# ==============================================================================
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

    required_cols = list(AUDIT_COLS)
    if tname in PAYLOAD_TABLES:
        required_cols.append("raw_payload")
    if tname in KAFKA_TABLES:
        required_cols.extend(["kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp"])

    missing_cols = [c for c in required_cols if c not in df.columns]
    if missing_cols:
        issues.append(f"Missing columns: {missing_cols}")
        row_count = df.count()
    else:
        checks = [F.count("*").alias("cnt")] + [
            F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in AUDIT_COLS
        ]
        if tname in PAYLOAD_TABLES:
            checks.append(F.sum(F.col("raw_payload").isNull().cast("int")).alias("null_payload"))

        stats = df.agg(*checks).first().asDict()
        row_count = int(stats["cnt"] or 0)

        if row_count == 0:
            issues.append("0 rows loaded")
        for c in AUDIT_COLS:
            if int(stats[f"null_{c}"] or 0) > 0:
                issues.append(f"Nulls in {c}")
        if tname in PAYLOAD_TABLES and int(stats.get("null_payload") or 0) > 0:
            issues.append("Null raw_payload rows")

    # Verify reference single-column calendar contract (date + rescued + audit cols only)
    if tname == "csv_calendar":
        biz_cal_cols = [c for c in df.columns if not c.startswith("_")]
        if biz_cal_cols != ["date"]:
            issues.append(f"Expected single business column ['date'], found {biz_cal_cols}")

    if issues:
        failures.append(f"{full_name}: {'; '.join(issues)}")
        report.append((tname, "FAIL", row_count, "; ".join(issues)))
    else:
        report.append((tname, "PASS", row_count, "OK"))

# Deterministic Section T baseline check (O1001 / E1001)
if "json_order_amendments" in existing:
    e1001_cnt = (
        spark.table(f"{BRONZE_SCHEMA}.json_order_amendments")
        .filter(F.col("event_id") == "E1001")
        .count()
    )
    if e1001_cnt == 0:
        failures.append(f"{BRONZE_SCHEMA}.json_order_amendments: baseline event E1001 not found")

# Optional Demo Gate 1: Schema Evolution (Req M16 — after copying test_drops/transactions_schema_evo.csv)
if CHECK_SCHEMA_EVOLUTION and "csv_transactions" in existing:
    tx = spark.table(f"{BRONZE_SCHEMA}.csv_transactions")
    if "loyalty_tier" not in tx.columns:
        failures.append(f"{BRONZE_SCHEMA}.csv_transactions: missing evolved column 'loyalty_tier'")
    elif tx.filter(F.col("transaction_id").isin("TXN-2026-999001", "TXN-2026-999002")).count() < 2:
        failures.append(f"{BRONZE_SCHEMA}.csv_transactions: schema evolution test rows not loaded")

# Optional Demo Gate 2: Rescued Data (Req M17 — after copying test_drops/kafka_rescued_data_demo.json)
if CHECK_RESCUED_DATA and "kafka_online_orders" in existing:
    ko = spark.table(f"{BRONZE_SCHEMA}.kafka_online_orders")
    if "_rescued_data" not in ko.columns:
        failures.append(f"{BRONZE_SCHEMA}.kafka_online_orders: missing '_rescued_data' column")
    elif ko.filter(F.col("_rescued_data").isNotNull()).count() == 0:
        failures.append(f"{BRONZE_SCHEMA}.kafka_online_orders: expected >= 1 rescued record, found 0")

# COMMAND ----------

# ==============================================================================
# 3. Display Verification Summary & Fail Task on Any Contract Breach
# ==============================================================================
display(spark.createDataFrame(report, ["table_name", "status", "row_count", "details"]))

if failures:
    raise AssertionError("Bronze verification FAILED:\n- " + "\n- ".join(failures))

print(f"[PASS] All {len(ALL_TABLES)} Bronze tables in '{BRONZE_SCHEMA}' passed existence, metadata, and contract checks.")

# COMMAND ----------

# =========================================================
# 2. Validate Existence, Row Counts, Audit & Kafka Lineage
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

    required_cols = list(AUDIT_COLS)
    if tname in TEXT_TABLES:
        required_cols.append("raw_payload")
    if tname in CSV_TABLES or tname in KAFKA_TABLES:
        required_cols.append("_rescued_data")
    if tname in KAFKA_TABLES:
        required_cols.extend(["event_id"] + KAFKA_SCHEMA_COLS)

    missing_cols = [c for c in required_cols if c not in df.columns]
    if missing_cols:
        issues.append(f"Missing columns: {missing_cols}")
        row_count = df.count()
    else:
        checks = [F.count("*").alias("cnt")] + [
            F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in AUDIT_COLS
        ]

        if tname in KAFKA_TABLES:
            checks.append(
                F.sum((F.col("_rescued_data").isNull() & F.col("raw_payload").isNull()).cast("int")).alias("null_payload")
            )
            for kc in KAFKA_NONNULL_COLS:
                checks.append(
                    F.sum((F.col("_rescued_data").isNull() & F.col(kc).isNull()).cast("int")).alias(f"null_{kc}")
                )
        elif tname in TEXT_TABLES:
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

        if tname in KAFKA_TABLES and row_count > 0:
            for kc in KAFKA_NONNULL_COLS:
                if int(stats.get(f"null_{kc}") or 0) > 0:
                    issues.append(f"Nulls in {kc}")

            clean_kafka = df.filter(F.col("_rescued_data").isNull())
            total_k = clean_kafka.count()
            dist_k  = clean_kafka.select("kafka_topic", "kafka_partition", "kafka_offset").distinct().count()
            if total_k != dist_k:
                issues.append(f"Duplicate Kafka offsets detected ({total_k} rows vs {dist_k} distinct offsets)")

    if issues:
        failures.append(f"{full_name}: {'; '.join(issues)}")
        report.append((tname, "FAIL", row_count, "; ".join(issues)))
    else:
        report.append((tname, "PASS", row_count, "OK"))

# Deterministic baseline check (O1001 / E1001 — Section T Acceptance Test)
if "json_order_amendments" in existing:
    if spark.table(f"{BRONZE_SCHEMA}.json_order_amendments").filter(F.col("event_id") == "E1001").count() == 0:
        failures.append(f"{BRONZE_SCHEMA}.json_order_amendments: baseline event E1001 not found")

# Optional Req 16 Schema Evolution check (after copying test_drops/transactions_schema_evo.csv)
if CHECK_SCHEMA_EVOLUTION and "csv_transactions" in existing:
    tx = spark.table(f"{BRONZE_SCHEMA}.csv_transactions")
    if "loyalty_tier" not in tx.columns:
        failures.append(f"{BRONZE_SCHEMA}.csv_transactions: missing evolved column 'loyalty_tier'")
    elif tx.filter(F.col("transaction_id").isin("TXN-2026-999001", "TXN-2026-999002")).count() < 2:
        failures.append(f"{BRONZE_SCHEMA}.csv_transactions: schema evolution test rows not loaded")

# Optional Req 17 Rescued Data check (after copying test_drops/kafka_rescued_data_demo.json)
if CHECK_RESCUED_DATA and "kafka_online_orders" in existing:
    ko = spark.table(f"{BRONZE_SCHEMA}.kafka_online_orders")
    if ko.filter(F.col("_rescued_data").isNotNull()).count() == 0:
        failures.append(f"{BRONZE_SCHEMA}.kafka_online_orders: expected >= 1 row with non-null _rescued_data")

# COMMAND ----------

# =========================================================
# 3. Display Report & Fail Job on Error
# =========================================================
display(spark.createDataFrame(report, ["table_name", "status", "row_count", "details"]))

if failures:
    raise AssertionError("Bronze verification FAILED:\n- " + "\n- ".join(failures))

print(f"[PASS] All {len(ALL_TABLES)} Bronze tables in '{BRONZE_SCHEMA}' verified.")
