# Databricks notebook source
# Databricks notebook source
from pyspark.sql import functions as F
from datetime import datetime, timezone

# ==============================================================================
# 1. Job-Safe Catalog Widget (Auto-resets invalid/stale values like workspace name)
# ==============================================================================
VALID_CATALOGS = ["maven_dev", "maven_test", "maven_prod"]
dbutils.widgets.dropdown("catalog", "maven_dev", VALID_CATALOGS)
raw_catalog = dbutils.widgets.get("catalog").strip()

if raw_catalog not in VALID_CATALOGS:
    dbutils.widgets.remove("catalog")
    dbutils.widgets.dropdown("catalog", "maven_dev", VALID_CATALOGS)
    CATALOG = "maven_dev"
else:
    CATALOG = raw_catalog

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.ops")

RUN_TS = datetime.now(timezone.utc)
print(f"[INFO] Running Silver DQ Verification against catalog: {CATALOG} at {RUN_TS.isoformat()}")

# COMMAND ----------

# ==============================================================================
# 2. Ensure Governed Ops Tables Exist as Delta Tables with Matching Schemas
# ==============================================================================
OPS_TABLE_DDLS = {
    "dq_rule_results": (
        ["run_ts", "catalog_name", "source_table", "target_table", "rule_name",
         "checked_records", "passed_records", "failed_records", "pass_rate", "status"],
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.ops.dq_rule_results (
            run_ts TIMESTAMP,
            catalog_name STRING,
            source_table STRING,
            target_table STRING,
            rule_name STRING,
            checked_records BIGINT,
            passed_records BIGINT,
            failed_records BIGINT,
            pass_rate DOUBLE,
            status STRING
        ) USING DELTA
        """
    ),
    "dq_quarantine": (
        ["run_ts", "catalog_name", "source_table", "error_reason", "quarantined_records"],
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.ops.dq_quarantine (
            run_ts TIMESTAMP,
            catalog_name STRING,
            source_table STRING,
            error_reason STRING,
            quarantined_records BIGINT
        ) USING DELTA
        """
    ),
    "dq_summary": (
        ["run_ts", "catalog_name", "source_table", "target_table", "bronze_records",
         "silver_records", "distinct_quarantined_records", "total_rule_evaluations",
         "passed_rule_evaluations", "failed_rule_evaluations", "pass_rate", "quarantine_rate"],
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.ops.dq_summary (
            run_ts TIMESTAMP,
            catalog_name STRING,
            source_table STRING,
            target_table STRING,
            bronze_records BIGINT,
            silver_records BIGINT,
            distinct_quarantined_records BIGINT,
            total_rule_evaluations BIGINT,
            passed_rule_evaluations BIGINT,
            failed_rule_evaluations BIGINT,
            pass_rate DOUBLE,
            quarantine_rate DOUBLE
        ) USING DELTA
        """
    ),
    "stream_health": (
        ["run_ts", "catalog_name", "stream_table", "total_events", "late_events",
         "late_rate", "max_event_ts", "max_ingest_ts", "avg_ingest_lag_sec"],
        f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.ops.stream_health (
            run_ts TIMESTAMP,
            catalog_name STRING,
            stream_table STRING,
            total_events BIGINT,
            late_events BIGINT,
            late_rate DOUBLE,
            max_event_ts TIMESTAMP,
            max_ingest_ts TIMESTAMP,
            avg_ingest_lag_sec DOUBLE
        ) USING DELTA
        """
    ),
}

for tbl_name, (expected_cols, create_ddl) in OPS_TABLE_DDLS.items():
    full_name = f"{CATALOG}.ops.{tbl_name}"
    meta = spark.sql(f"""
        SELECT table_type
        FROM {CATALOG}.information_schema.tables
        WHERE table_schema = 'ops' AND table_name = '{tbl_name}'
    """).first()

    if meta is not None:
        tbl_type = (meta["table_type"] or "").upper()
        if tbl_type == "VIEW":
            print(f"[INFO] {full_name} is a VIEW; replacing with Delta table...")
            spark.sql(f"DROP VIEW IF EXISTS {full_name}")
        elif tbl_type == "MATERIALIZED_VIEW":
            print(f"[INFO] {full_name} is a MATERIALIZED_VIEW; replacing with Delta table...")
            spark.sql(f"DROP MATERIALIZED VIEW IF EXISTS {full_name}")
        else:
            col_rows = spark.sql(f"""
                SELECT lower(column_name) AS col_name
                FROM {CATALOG}.information_schema.columns
                WHERE table_schema = 'ops' AND table_name = '{tbl_name}'
                ORDER BY ordinal_position
            """).collect()
            existing_cols = [r["col_name"] for r in col_rows]
            if existing_cols != expected_cols:
                print(f"[INFO] Schema mismatch on {full_name}; recreating table...")
                spark.sql(f"DROP TABLE IF EXISTS {full_name}")

    spark.sql(create_ddl)

print("[INFO] All 4 governed ops tables are ready.")

# COMMAND ----------

# ==============================================================================
# 3. Silver Table Counts, Quarantine Breakdown, O1001 & SCD2 Evidence
# ==============================================================================
display(spark.sql(f"""
SELECT 'calendar' AS tbl, COUNT(*) AS cnt FROM {CATALOG}.silver.calendar
UNION ALL SELECT 'product_family_map', COUNT(*) FROM {CATALOG}.silver.product_family_map
UNION ALL SELECT 'regions', COUNT(*) FROM {CATALOG}.silver.regions
UNION ALL SELECT 'stores', COUNT(*) FROM {CATALOG}.silver.stores
UNION ALL SELECT 'promotions', COUNT(*) FROM {CATALOG}.silver.promotions
UNION ALL SELECT 'customers_scd2', COUNT(*) FROM {CATALOG}.silver.customers_scd2
UNION ALL SELECT 'products', COUNT(*) FROM {CATALOG}.silver.products
UNION ALL SELECT 'sales_transactions', COUNT(*) FROM {CATALOG}.silver.sales_transactions
UNION ALL SELECT 'returns', COUNT(*) FROM {CATALOG}.silver.returns
UNION ALL SELECT 'order_events', COUNT(*) FROM {CATALOG}.silver.order_events
UNION ALL SELECT 'order_headers', COUNT(*) FROM {CATALOG}.silver.order_headers
UNION ALL SELECT 'order_lines', COUNT(*) FROM {CATALOG}.silver.order_lines
UNION ALL SELECT 'order_promos', COUNT(*) FROM {CATALOG}.silver.order_promos
UNION ALL SELECT 'inventory_events', COUNT(*) FROM {CATALOG}.silver.inventory_events
UNION ALL SELECT 'quarantine_bad_records', COUNT(*) FROM {CATALOG}.silver.quarantine_bad_records
"""))

display(spark.sql(f"""
SELECT source_table, error_reason, COUNT(*) AS quarantined_rows
FROM {CATALOG}.silver.quarantine_bad_records
GROUP BY source_table, error_reason
ORDER BY source_table, quarantined_rows DESC
"""))

display(spark.sql(f"""
SELECT customer_id, loyalty_tier, city, __START_AT, __END_AT
FROM {CATALOG}.silver.customers_scd2
WHERE customer_id = 101
ORDER BY __START_AT
"""))

display(spark.sql("""
SELECT schema_of_json(
  '{"event_id":"E1001","event_type":"order_created","order_id":"O1001","customer":{"id":"C101","region":"Asia"},"shipping":{"method":"EXPRESS","city":"Seattle","state":"WA","country":"USA"},"items":[{"product_id":"P10","qty":2,"unit_price":120.0},{"product_id":"P20","qty":1,"unit_price":80.0}],"promotion_groups":[["WELCOME10"],["FESTIVE","LOYALTY"]],"payment":{"method":"UPI"},"event_time":"2026-11-25T06:00:00Z"}'
) AS inferred_order_schema
"""))

# COMMAND ----------

# ==============================================================================
# 4. Populate Governed Ops Tables (dq_rule_results, dq_quarantine, dq_summary, stream_health)
# ==============================================================================
q_df = spark.table(f"{CATALOG}.silver.quarantine_bad_records")

# 4a. ops.dq_quarantine (distinct quarantined records grouped by source_table & error_reason)
dq_quarantine_df = (
    q_df.groupBy("source_table", "error_reason")
    .agg(F.count("*").alias("quarantined_records"))
    .select(
        F.lit(RUN_TS).cast("timestamp").alias("run_ts"),
        F.lit(CATALOG).alias("catalog_name"),
        "source_table",
        "error_reason",
        "quarantined_records",
    )
)
dq_quarantine_df.write.mode("append").saveAsTable(f"{CATALOG}.ops.dq_quarantine")

# 4b. ops.dq_rule_results & ops.dq_summary (explicit separation + zero-denominator NULL handling)
SOURCE_MAPPINGS = [
    ("bronze.csv_calendar",           "silver.calendar"),
    ("bronze.csv_product_family_map", "silver.product_family_map"),
    ("bronze.csv_regions",            "silver.regions"),
    ("bronze.csv_stores",             "silver.stores"),
    ("bronze.csv_promotions",         "silver.promotions"),
    ("bronze.mongo_customers",        "silver.customers_scd2"),
    ("bronze.mongo_products",         "silver.products"),
    ("bronze.csv_transactions",       "silver.sales_transactions"),
    ("bronze.csv_returns",            "silver.returns"),
    ("bronze.unified_order_events",   "silver.order_events"),
    ("bronze.kafka_inventory_events", "silver.inventory_events"),
]

q_counts_map = {
    r["source_table"]: int(r["cnt"])
    for r in q_df.groupBy("source_table").agg(F.count("*").alias("cnt")).collect()
}

rule_fail_rows = (
    q_df.withColumn("rule_name", F.explode(F.split(F.col("error_reason"), r";\s*")))
    .groupBy("source_table", "rule_name")
    .agg(F.count("*").alias("failed_cnt"))
    .collect()
)
rule_fails_by_src = {}
for r in rule_fail_rows:
    rule_fails_by_src.setdefault(r["source_table"], []).append((r["rule_name"], int(r["failed_cnt"])))

rule_result_records = []
summary_records = []
total_eval_all = 0
passed_eval_all = 0

for src_tbl, tgt_tbl in SOURCE_MAPPINGS:
    if src_tbl == "bronze.unified_order_events":
        bronze_cnt = (
            spark.table(f"{CATALOG}.bronze.kafka_online_orders").count()
            + spark.table(f"{CATALOG}.bronze.json_order_amendments").count()
        )
    else:
        bronze_cnt = spark.table(f"{CATALOG}.{src_tbl}").count()

    silver_cnt = spark.table(f"{CATALOG}.{tgt_tbl}").count()
    distinct_q = q_counts_map.get(src_tbl, 0)
    src_rules = rule_fails_by_src.get(src_tbl, [("ALL_SILVER_RULES", 0)])

    tbl_total_eval = 0
    tbl_passed_eval = 0
    tbl_failed_eval = 0

    for rule_name, failed_cnt in src_rules:
        checked = int(bronze_cnt)
        failed = min(int(failed_cnt), checked)
        passed = max(checked - failed, 0)
        rate = (float(passed) / float(checked)) if checked > 0 else None
        status = "PASS" if failed == 0 else "WARN"

        rule_result_records.append((
            RUN_TS, CATALOG, src_tbl, tgt_tbl, rule_name,
            checked, passed, failed, rate, status
        ))
        tbl_total_eval += checked
        tbl_passed_eval += passed
        tbl_failed_eval += failed

    total_eval_all += tbl_total_eval
    passed_eval_all += tbl_passed_eval

    pass_rate = (float(tbl_passed_eval) / float(tbl_total_eval)) if tbl_total_eval > 0 else None
    quarantine_rate = (float(distinct_q) / float(bronze_cnt)) if bronze_cnt > 0 else None

    summary_records.append((
        RUN_TS, CATALOG, src_tbl, tgt_tbl,
        int(bronze_cnt), int(silver_cnt), int(distinct_q),
        int(tbl_total_eval), int(tbl_passed_eval), int(tbl_failed_eval),
        pass_rate, quarantine_rate,
    ))

rule_schema = (
    "run_ts TIMESTAMP, catalog_name STRING, source_table STRING, target_table STRING, "
    "rule_name STRING, checked_records BIGINT, passed_records BIGINT, failed_records BIGINT, "
    "pass_rate DOUBLE, status STRING"
)
dq_rules_df = spark.createDataFrame(rule_result_records, schema=rule_schema)
dq_rules_df.write.mode("append").saveAsTable(f"{CATALOG}.ops.dq_rule_results")

summary_schema = (
    "run_ts TIMESTAMP, catalog_name STRING, source_table STRING, target_table STRING, "
    "bronze_records BIGINT, silver_records BIGINT, distinct_quarantined_records BIGINT, "
    "total_rule_evaluations BIGINT, passed_rule_evaluations BIGINT, failed_rule_evaluations BIGINT, "
    "pass_rate DOUBLE, quarantine_rate DOUBLE"
)
dq_summary_df = spark.createDataFrame(summary_records, schema=summary_schema)
dq_summary_df.write.mode("append").saveAsTable(f"{CATALOG}.ops.dq_summary")

# 4c. ops.stream_health (order_events & inventory_events)
stream_rows = []
for stbl in ["silver.order_events", "silver.inventory_events"]:
    s = spark.table(f"{CATALOG}.{stbl}").agg(
        F.count("*").alias("total_events"),
        F.sum(F.col("is_late").cast("bigint")).alias("late_events"),
        F.max("event_ts").alias("max_event_ts"),
        F.max("_ingest_ts").alias("max_ingest_ts"),
        F.avg(F.col("_ingest_ts").cast("double") - F.col("event_ts").cast("double")).alias("avg_lag_sec"),
    ).first()
    tot = int(s["total_events"] or 0)
    late = int(s["late_events"] or 0)
    late_rate = (float(late) / float(tot)) if tot > 0 else None
    stream_rows.append((
        RUN_TS, CATALOG, stbl, tot, late, late_rate,
        s["max_event_ts"], s["max_ingest_ts"],
        float(s["avg_lag_sec"]) if s["avg_lag_sec"] is not None else None,
    ))

stream_schema = (
    "run_ts TIMESTAMP, catalog_name STRING, stream_table STRING, total_events BIGINT, "
    "late_events BIGINT, late_rate DOUBLE, max_event_ts TIMESTAMP, max_ingest_ts TIMESTAMP, "
    "avg_ingest_lag_sec DOUBLE"
)
stream_health_df = spark.createDataFrame(stream_rows, schema=stream_schema)
stream_health_df.write.mode("append").saveAsTable(f"{CATALOG}.ops.stream_health")

overall_pass_rate = (float(passed_eval_all) / float(total_eval_all)) if total_eval_all > 0 else 0.0
display(dq_summary_df)
display(stream_health_df)

# COMMAND ----------

# ==============================================================================
# 5. Automated DQ, SCD2, PII-Leak & O1001 Acceptance Gates + Job Task Value
# ==============================================================================
inv_cols = set(spark.table(f"{CATALOG}.silver.inventory_events").columns)
inv_pk = "inventory_event_sk" if "inventory_event_sk" in inv_cols else "event_id"

# 1. Fail if any Silver table has duplicate business keys
dup_rows = spark.sql(f"""
    SELECT 'calendar' AS tbl, COUNT(*) - COUNT(DISTINCT calendar_date) AS dups FROM {CATALOG}.silver.calendar
    UNION ALL SELECT 'product_family_map', COUNT(*) - COUNT(DISTINCT product_family_key) FROM {CATALOG}.silver.product_family_map
    UNION ALL SELECT 'regions', COUNT(*) - COUNT(DISTINCT region_id) FROM {CATALOG}.silver.regions
    UNION ALL SELECT 'stores', COUNT(*) - COUNT(DISTINCT store_id) FROM {CATALOG}.silver.stores
    UNION ALL SELECT 'promotions', COUNT(*) - COUNT(DISTINCT promo_code) FROM {CATALOG}.silver.promotions
    UNION ALL SELECT 'customers_scd2_active', COUNT(*) - COUNT(DISTINCT customer_id) FROM {CATALOG}.silver.customers_scd2 WHERE __END_AT IS NULL
    UNION ALL SELECT 'products', COUNT(*) - COUNT(DISTINCT product_id) FROM {CATALOG}.silver.products
    UNION ALL SELECT 'sales_transactions', COUNT(*) - COUNT(DISTINCT transaction_id) FROM {CATALOG}.silver.sales_transactions
    UNION ALL SELECT 'returns', COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', transaction_id, product_id, store_id, return_date)) FROM {CATALOG}.silver.returns
    UNION ALL SELECT 'order_events', COUNT(*) - COUNT(DISTINCT event_id) FROM {CATALOG}.silver.order_events
    UNION ALL SELECT 'order_headers', COUNT(*) - COUNT(DISTINCT order_id) FROM {CATALOG}.silver.order_headers
    UNION ALL SELECT 'order_lines', COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', order_id, line_no)) FROM {CATALOG}.silver.order_lines
    UNION ALL SELECT 'order_promos', COUNT(*) - COUNT(DISTINCT CONCAT_WS('|', order_id, promo_code)) FROM {CATALOG}.silver.order_promos
    UNION ALL SELECT 'inventory_events', COUNT(*) - COUNT(DISTINCT {inv_pk}) FROM {CATALOG}.silver.inventory_events
""").filter("dups > 0").collect()
assert len(dup_rows) == 0, f"Duplicate rows detected in Silver: {dup_rows}"

# 2. Fail if any SCD2 customer has multiple active versions
scd2_dups = spark.sql(f"""
    SELECT customer_id, COUNT(*) AS active_versions
    FROM {CATALOG}.silver.customers_scd2
    WHERE __END_AT IS NULL
    GROUP BY customer_id
    HAVING COUNT(*) > 1
""").count()
assert scd2_dups == 0, f"Found {scd2_dups} customers with multiple active SCD2 versions"

# 3. Fail if quarantine table is empty or leaks raw unredacted customer emails (Reqs 149 & 155)
q_count = q_df.count()
assert q_count > 0, "Expected quarantined records in silver.quarantine_bad_records, got 0"

leaked_pii = q_df.filter(
    "raw_payload RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\\\.[A-Za-z]{2,}'"
).count()
assert leaked_pii == 0, f"PII leak detected in quarantine_bad_records: {leaked_pii} row(s)"

# 4. Automated E1001 / O1001 Acceptance Gate
o1001 = spark.sql(f"""
    SELECT
        (SELECT COUNT(*) FROM {CATALOG}.silver.order_headers WHERE order_id = 'O1001') AS headers_cnt,
        (SELECT COUNT(*) FROM {CATALOG}.silver.order_lines   WHERE order_id = 'O1001') AS lines_cnt,
        (SELECT COUNT(*) FROM {CATALOG}.silver.order_promos  WHERE order_id = 'O1001') AS promos_cnt,
        (SELECT total_qty         FROM {CATALOG}.silver.order_headers WHERE order_id = 'O1001') AS total_qty,
        (SELECT CAST(gross_order_value AS DOUBLE) FROM {CATALOG}.silver.order_headers WHERE order_id = 'O1001') AS gross_val
""").first()

assert o1001["headers_cnt"] == 1, f"O1001 headers expected 1, got {o1001['headers_cnt']}"
assert o1001["lines_cnt"]   == 2, f"O1001 lines expected 2, got {o1001['lines_cnt']}"
assert o1001["promos_cnt"]  == 3, f"O1001 promos expected 3, got {o1001['promos_cnt']}"
assert o1001["total_qty"]   == 3, f"O1001 total_qty expected 3, got {o1001['total_qty']}"
assert abs(o1001["gross_val"] - 320.0) < 0.01, f"O1001 gross expected 320.0, got {o1001['gross_val']}"

# 5. Publish overall DQ pass rate for Req 87 Lakeflow Job conditional task
dbutils.jobs.taskValues.set(key="pass_rate", value=float(overall_pass_rate))
print(f"[PASS] All Silver DQ, SCD2, PII-redaction, Ops-logging, and O1001 gates passed! (pass_rate={overall_pass_rate:.4f})")