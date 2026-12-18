# Databricks notebook source
# Databricks notebook source
from datetime import datetime, timezone
import re

dbutils.widgets.dropdown("catalog", "maven_dev", ["maven_dev", "maven_test", "maven_prod"])
CATALOG = dbutils.widgets.get("catalog").strip()
ENV = CATALOG.replace("maven_", "")
for widget, default in {
    "event_table": "event_log_maven_medallion", "workspace_id": "7405611654917779",
    "workflow_id": "", "pipeline_id": "", "run_id": "",
}.items():
    dbutils.widgets.text(widget, default)
EVENT_TABLE = dbutils.widgets.get("event_table").strip()
WORKSPACE_ID = dbutils.widgets.get("workspace_id").strip()
WORKFLOW_ID = dbutils.widgets.get("workflow_id").strip()
PIPELINE_ID = dbutils.widgets.get("pipeline_id").strip()
RUN_ID = dbutils.widgets.get("run_id").strip()
assert CATALOG in ("maven_dev", "maven_test", "maven_prod")
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", EVENT_TABLE)
assert WORKSPACE_ID.isdigit() and WORKFLOW_ID.isdigit() and RUN_ID.isdigit()
assert re.fullmatch(r"[A-Za-z0-9-]+", PIPELINE_ID)
# Retrying this collection task replaces this run's evaluations, not its history.
spark.sql(f"DELETE FROM {CATALOG}.ops.dq_rule_results WHERE run_id = '{RUN_ID}'")

def table_exists(name: str) -> bool:
    try:
        return spark.catalog.tableExists(name)
    except Exception:
        return False

# Ensure task-level metrics table exists even if an older 01_ops_bootstrap was used
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.job_task_run_metrics (
    workspace_id STRING,
    env          STRING,
    job_id       STRING,
    run_id       STRING,
    task_run_id  STRING,
    task_key     STRING,
    task_start   TIMESTAMP,
    task_end     TIMESTAMP,
    duration_sec BIGINT,
    status       STRING
) USING DELTA
""")

# ==============================================================================
# 1. Distinct PII-Redacted Quarantined Records (Reqs 44, 149, 153, 155)
# ==============================================================================
spark.sql(f"""
MERGE INTO {CATALOG}.ops.dq_quarantine t
USING (
    WITH scrubbed AS (
        SELECT
            sha2(concat_ws('||', source_table, record_key, error_reason, COALESCE(raw_payload, '')), 256) AS quarantine_id,
            source_table AS dataset,
            record_key,
            error_reason AS reason_code,
            regexp_replace(
                regexp_replace(
                    COALESCE(raw_payload, ''),
                    '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z]{{2,}}',
                    '[REDACTED_EMAIL]'
                ),
                '[+0-9][0-9 -]{{7,}}[0-9]',
                '[REDACTED_PHONE]'
            ) AS payload_redacted,
            quarantined_at
        FROM {CATALOG}.silver.quarantine_bad_records
    )
    SELECT
        quarantine_id,
        '{ENV}'                                          AS env,
        dataset,
        record_key,
        transform(split(reason_code, ';'), x -> trim(x)) AS rule_names,
        reason_code,
        payload_redacted,
        MIN(quarantined_at)                              AS first_seen_ts,
        MAX(quarantined_at)                              AS last_seen_ts,
        FALSE                                            AS reprocessed_flag
    FROM scrubbed
    GROUP BY quarantine_id, dataset, record_key, reason_code, payload_redacted
) s
ON t.quarantine_id = s.quarantine_id
WHEN MATCHED THEN UPDATE SET t.last_seen_ts = GREATEST(t.last_seen_ts, s.last_seen_ts)
WHEN NOT MATCHED THEN INSERT *
""")

# ==============================================================================
# 2. Auto-Detect Pipeline Event Log & Rule Evaluations (Reqs 41-45, 139, 153)
# ==============================================================================
EVENT_LOG = f"{CATALOG}.ops.{EVENT_TABLE}"
print(f"[INFO] Using pipeline event log table: {EVENT_LOG}")

if table_exists(EVENT_LOG):
    try:
        # 2a. Pipeline update summary with expectation totals
        spark.sql(f"""
        MERGE INTO {CATALOG}.ops.pipeline_update_metrics t
        USING (
            WITH exp_totals AS (
                SELECT
                    origin.update_id AS uid,
                    SUM(COALESCE(e.passed_records, 0)) AS p_evals,
                    SUM(COALESCE(e.failed_records, 0)) AS f_evals
                FROM {EVENT_LOG}
                LATERAL VIEW OUTER explode(
                    from_json(
                        CAST(details:flow_progress.data_quality.expectations AS STRING),
                        'array<struct<name:string, dataset:string, passed_records:bigint, failed_records:bigint>>'
                    )
                ) x AS e
                WHERE origin.update_id IS NOT NULL
                GROUP BY origin.update_id
            )
            SELECT
                '{ENV}'                                                                       AS env,
                r.origin.update_id                                                            AS update_id,
                MAX('{PIPELINE_ID}')                                                   AS pipeline_name,
                COALESCE(MAX_BY(CAST(r.details:update_progress.state AS STRING), CASE WHEN r.event_type = 'update_progress' THEN r.timestamp END), 'UNKNOWN')   AS state,
                MIN(CAST(r.timestamp AS TIMESTAMP))                                           AS start_ts,
                MAX(CAST(r.timestamp AS TIMESTAMP))                                           AS end_ts,
                unix_timestamp(MAX(CAST(r.timestamp AS TIMESTAMP)))
                  - unix_timestamp(MIN(CAST(r.timestamp AS TIMESTAMP)))                       AS duration_sec,
                COALESCE(SUM(TRY_CAST(CAST(r.details:flow_progress.metrics.num_output_rows AS STRING) AS BIGINT)), 0) AS rows_output,
                COALESCE(MAX(et.p_evals), 0L)                                                 AS passed_evals,
                COALESCE(MAX(et.f_evals), 0L)                                                 AS failed_evals
            FROM {EVENT_LOG} r
            LEFT JOIN exp_totals et ON r.origin.update_id = et.uid
            WHERE r.origin.update_id IS NOT NULL
            GROUP BY r.origin.update_id
        ) s
        ON t.update_id = s.update_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """)

        # 2b. Lakeflow expectation evaluations from latest update
        spark.sql(f"""
        INSERT INTO {CATALOG}.ops.dq_rule_results
        SELECT
            '{RUN_ID}'                                                 AS run_id,
            origin.update_id                                           AS update_id,
            '{ENV}'                                                    AS env,
            'lakeflow_pipeline'                                        AS source_system,
            e.dataset                                                  AS dataset,
            e.name                                                     AS rule_name,
            'DROP'                                                     AS severity,
            CAST(e.passed_records + e.failed_records AS BIGINT)        AS checked_count,
            CAST(e.passed_records AS BIGINT)                           AS passed_count,
            CAST(e.failed_records AS BIGINT)                           AS failed_count,
            current_timestamp()                                        AS event_ts,
            CASE WHEN e.failed_records = 0 THEN 'PASS' ELSE 'FAIL' END AS status
        FROM {EVENT_LOG}
        LATERAL VIEW explode(
            from_json(
                CAST(details:flow_progress.data_quality.expectations AS STRING),
                'array<struct<name:string, dataset:string, passed_records:bigint, failed_records:bigint>>'
            )
        ) x AS e
        WHERE event_type = 'flow_progress'
          AND origin.update_id = (
              SELECT origin.update_id FROM {EVENT_LOG}
              WHERE origin.update_id IS NOT NULL
              ORDER BY timestamp DESC LIMIT 1
          )
        """)
    except Exception as e:
        print(f"[SKIP] pipeline_event_log query skipped: {e}")

# 2c. Quarantine DROP rules + Critical FAIL invariants
spark.sql(f"""
INSERT INTO {CATALOG}.ops.dq_rule_results
WITH clean_totals AS (
    SELECT 'bronze.csv_transactions'          AS src, COUNT(*) AS passed FROM {CATALOG}.silver.sales_transactions
    UNION ALL SELECT 'bronze.csv_returns',            COUNT(*) FROM {CATALOG}.silver.returns
    UNION ALL SELECT 'bronze.mongo_products',         COUNT(*) FROM {CATALOG}.silver.products
    UNION ALL SELECT 'bronze.mongo_customers',        COUNT(*) FROM {CATALOG}.silver.customers_scd2 WHERE __END_AT IS NULL
    UNION ALL SELECT 'bronze.unified_order_events',   COUNT(*) FROM {CATALOG}.silver.order_events
    UNION ALL SELECT 'bronze.kafka_inventory_events', COUNT(*) FROM {CATALOG}.silver.inventory_events
),
quar_rules AS (
    SELECT
        q.source_table,
        trim(r_code) AS rule_name,
        COUNT(*)     AS failed
    FROM {CATALOG}.silver.quarantine_bad_records q
    LATERAL VIEW explode(split(q.error_reason, ';')) x AS r_code
    WHERE trim(r_code) != ''
    GROUP BY q.source_table, trim(r_code)
)
SELECT
    '{RUN_ID}'                                                 AS run_id,
    'quarantine_audit'                                         AS update_id,
    '{ENV}'                                                    AS env,
    split_part(c.src, '.', 2)                                  AS source_system,
    c.src                                                      AS dataset,
    COALESCE(qr.rule_name, 'clean_record_check')               AS rule_name,
    'DROP'                                                     AS severity,
    CAST(c.passed + COALESCE(qr.failed, 0) AS BIGINT)          AS checked_count,
    CAST(c.passed AS BIGINT)                                   AS passed_count,
    CAST(COALESCE(qr.failed, 0) AS BIGINT)                     AS failed_count,
    current_timestamp()                                        AS event_ts,
    CASE WHEN COALESCE(qr.failed, 0) = 0 THEN 'PASS' ELSE 'FAIL' END AS status
FROM clean_totals c
LEFT JOIN quar_rules qr ON c.src = qr.source_table

UNION ALL

-- Critical (FAIL) Rule 1: Zero non-positive prices in trusted silver.products
SELECT
    '{RUN_ID}', 'critical_audit', '{ENV}', 'mongodb', 'silver.products',
    'crit_positive_retail_price', 'FAIL',
    COUNT(*),
    SUM(CASE WHEN retail_price > 0 THEN 1 ELSE 0 END),
    SUM(CASE WHEN retail_price IS NULL OR retail_price <= 0 THEN 1 ELSE 0 END),
    current_timestamp(),
    CASE WHEN SUM(CASE WHEN retail_price IS NULL OR retail_price <= 0 THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM {CATALOG}.silver.products

UNION ALL

-- Critical (FAIL) Rule 2: Zero unredacted emails in ops.dq_quarantine
SELECT
    '{RUN_ID}', 'critical_audit', '{ENV}', 'governance', 'ops.dq_quarantine',
    'crit_quarantine_pii_redacted', 'FAIL',
    COUNT(*),
    SUM(CASE WHEN payload_redacted NOT RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z]{{2,}}' THEN 1 ELSE 0 END),
    SUM(CASE WHEN payload_redacted RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z]{{2,}}' THEN 1 ELSE 0 END),
    current_timestamp(),
    CASE WHEN SUM(CASE WHEN payload_redacted RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z]{{2,}}' THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM {CATALOG}.ops.dq_quarantine
""")

# ==============================================================================
# 3. Streaming Health Snapshots (Req 33: excludes batch json_order_amendments)
# ==============================================================================
spark.sql(f"""
INSERT INTO {CATALOG}.ops.stream_health
SELECT
    current_timestamp()                                                          AS measured_at,
    '{ENV}'                                                                      AS env,
    'kafka_online_orders'                                                        AS stream_name,
    COUNT(*)                                                                     AS total_events,
    COALESCE(SUM(CASE WHEN _ingest_ts >= current_timestamp() - INTERVAL 15 MINUTES THEN 1 ELSE 0 END), 0) AS events_last_15m,
    MAX(event_ts)                                                                AS latest_event_ts,
    unix_timestamp(current_timestamp()) - unix_timestamp(MAX(event_ts))          AS lag_seconds,
    COALESCE(SUM(CASE WHEN _ingest_ts > event_ts + INTERVAL 10 MINUTES THEN 1 ELSE 0 END), 0) AS late_events,
    (SELECT COUNT(*) FROM {CATALOG}.silver.quarantine_bad_records WHERE source_table = 'bronze.unified_order_events') AS quarantined_events,
    CASE
        WHEN MAX(event_ts) IS NULL THEN 'NO_DATA'
        WHEN unix_timestamp(current_timestamp()) - unix_timestamp(MAX(event_ts)) <= 300 THEN 'HEALTHY'
        ELSE 'STALE_SLO_BREACH'
    END                                                                          AS slo_status
FROM {CATALOG}.silver.order_events
WHERE _source_feed = 'kafka_online_orders'

UNION ALL

SELECT
    current_timestamp()                                                          AS measured_at,
    '{ENV}'                                                                      AS env,
    'kafka_inventory_events'                                                     AS stream_name,
    COUNT(*)                                                                     AS total_events,
    COALESCE(SUM(CASE WHEN _ingest_ts >= current_timestamp() - INTERVAL 15 MINUTES THEN 1 ELSE 0 END), 0) AS events_last_15m,
    MAX(event_ts)                                                                AS latest_event_ts,
    unix_timestamp(current_timestamp()) - unix_timestamp(MAX(event_ts))          AS lag_seconds,
    COALESCE(SUM(CASE WHEN _ingest_ts > event_ts + INTERVAL 10 MINUTES THEN 1 ELSE 0 END), 0) AS late_events,
    (SELECT COUNT(*) FROM {CATALOG}.silver.quarantine_bad_records WHERE source_table = 'bronze.kafka_inventory_events') AS quarantined_events,
    CASE
        WHEN MAX(event_ts) IS NULL THEN 'NO_DATA'
        WHEN unix_timestamp(current_timestamp()) - unix_timestamp(MAX(event_ts)) <= 300 THEN 'HEALTHY'
        ELSE 'STALE_SLO_BREACH'
    END                                                                          AS slo_status
FROM {CATALOG}.silver.inventory_events
""")

# ==============================================================================
# 4. System Tables: Lakeflow Job Runs, Task Runs & Daily Billing Cost (Reqs 96, 99, 138)
# ==============================================================================
if table_exists("system.lakeflow.job_run_timeline"):
    try:
        spark.sql(f"""
        MERGE INTO {CATALOG}.ops.job_run_metrics t
        USING (
            SELECT
                CAST(workspace_id AS STRING)                                                  AS workspace_id,
                '{ENV}'                                                                       AS env,
                CAST(job_id AS STRING)                                                        AS job_id,
                CAST(run_id AS STRING)                                                        AS run_id,
                MIN(period_start_time)                                                        AS run_start,
                MAX(period_end_time)                                                          AS run_end,
                unix_timestamp(MAX(period_end_time)) - unix_timestamp(MIN(period_start_time)) AS duration_sec,
                MAX(result_state)                                                             AS result_state,
                MAX(termination_code)                                                         AS termination_code,
                CASE
                    WHEN MAX(result_state) IS NULL THEN 'RUNNING'
                    WHEN MAX(result_state) IN ('SUCCEEDED', 'SUCCESS') THEN 'SUCCESS'
                    ELSE 'FAILED'
                END                                                                           AS status
            FROM system.lakeflow.job_run_timeline
            WHERE period_start_time >= current_date() - INTERVAL 30 DAYS
              AND CAST(workspace_id AS STRING) = '{WORKSPACE_ID}'
              AND CAST(job_id AS STRING) = '{WORKFLOW_ID}'
            GROUP BY workspace_id, job_id, run_id
        ) s
        ON t.workspace_id = s.workspace_id AND t.job_id = s.job_id AND t.run_id = s.run_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """)
    except Exception as e:
        print(f"[SKIP] system.lakeflow.job_run_timeline restricted: {e}")

if table_exists("system.lakeflow.job_task_run_timeline"):
    try:
        spark.sql(f"""
        MERGE INTO {CATALOG}.ops.job_task_run_metrics t
        USING (
            SELECT
                CAST(workspace_id AS STRING)                                                  AS workspace_id,
                '{ENV}'                                                                       AS env,
                CAST(job_id AS STRING)                                                        AS job_id,
                CAST(job_run_id AS STRING)                                                    AS run_id,
                CAST(run_id AS STRING)                                                        AS task_run_id,
                MAX(task_key)                                                                 AS task_key,
                MIN(period_start_time)                                                        AS task_start,
                MAX(period_end_time)                                                          AS task_end,
                unix_timestamp(MAX(period_end_time)) - unix_timestamp(MIN(period_start_time)) AS duration_sec,
                CASE
                    WHEN MAX(result_state) IS NULL THEN 'RUNNING'
                    WHEN MAX(result_state) IN ('SUCCEEDED', 'SUCCESS') THEN 'SUCCESS'
                    ELSE 'FAILED'
                END                                                                           AS status
            FROM system.lakeflow.job_task_run_timeline
            WHERE period_start_time >= current_date() - INTERVAL 30 DAYS
              AND CAST(workspace_id AS STRING) = '{WORKSPACE_ID}'
              AND CAST(job_id AS STRING) = '{WORKFLOW_ID}'
            GROUP BY workspace_id, job_id, job_run_id, run_id
        ) s
        ON t.workspace_id = s.workspace_id AND t.task_run_id = s.task_run_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """)
    except Exception as e:
        print(f"[SKIP] system.lakeflow.job_task_run_timeline restricted: {e}")

if table_exists("system.billing.usage"):
    try:
        spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW _daily_cost AS
        SELECT
            u.usage_date,
            '{ENV}' AS env,
            CASE
                WHEN u.usage_metadata.job_id IS NOT NULL THEN 'JOB'
                WHEN u.usage_metadata.dlt_pipeline_id IS NOT NULL THEN 'PIPELINE'
                WHEN u.usage_metadata.warehouse_id IS NOT NULL THEN 'SQL_WAREHOUSE'
                ELSE 'INTERACTIVE'
            END AS workload_type,
            COALESCE(
                CAST(u.usage_metadata.job_id AS STRING),
                CAST(u.usage_metadata.dlt_pipeline_id AS STRING),
                CAST(u.usage_metadata.warehouse_id AS STRING),
                'shared'
            ) AS resource_id,
            u.sku_name,
            CAST(SUM(u.usage_quantity) AS DECIMAL(18,4))        AS dbus,
            CAST(CASE WHEN COUNT(*) FILTER (WHERE p.pricing.default IS NULL) > 0 THEN NULL
                      ELSE SUM(u.usage_quantity * p.pricing.default) END AS DECIMAL(18,4)) AS estimated_usd
        FROM system.billing.usage u
        LEFT JOIN system.billing.list_prices p
          ON u.sku_name = p.sku_name AND u.cloud = p.cloud AND u.usage_unit = p.usage_unit
         AND p.currency_code = 'USD' AND u.usage_start_time >= p.price_start_time
         AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
        WHERE u.usage_date >= current_date() - INTERVAL 30 DAYS
          AND CAST(u.workspace_id AS STRING) = '{WORKSPACE_ID}' AND u.usage_unit = 'DBU'
          AND (CAST(u.usage_metadata.job_id AS STRING) = '{WORKFLOW_ID}'
               OR CAST(u.usage_metadata.dlt_pipeline_id AS STRING) = '{PIPELINE_ID}')
        GROUP BY 1, 2, 3, 4, 5
        """)
        spark.sql(f"DELETE FROM {CATALOG}.ops.usage_cost_daily WHERE usage_date >= current_date() - INTERVAL 30 DAYS")
        spark.sql(f"INSERT INTO {CATALOG}.ops.usage_cost_daily SELECT * FROM _daily_cost")
    except Exception as e:
        print(f"[SKIP] system.billing.usage restricted: {e}")

# ==============================================================================
# 5. Emit pass_rate Task Value & Display Latest Snapshots (Req 87)
# ==============================================================================
kpi_row  = spark.table(f"{CATALOG}.ops.vw_dq_kpis").first()
kpi_dict = kpi_row.asDict() if kpi_row else {}

pass_rate = (
    float(kpi_dict.get("pass_rate") or 0.0)
    if (
        kpi_dict
        and int(kpi_dict.get("critical_failures") or 0) == 0
        and float(kpi_dict.get("unexplained_variance") or 0.0) < 0.01
    )
    else 0.0
)

try:
    dbutils.jobs.taskValues.set(key="pass_rate", value=pass_rate)
except Exception:
    pass

print("=== Latest DQ KPIs ===")
display(spark.table(f"{CATALOG}.ops.vw_dq_kpis"))

print("=== Latest Streaming Health Snapshots (Newest First) ===")
display(spark.sql(f"SELECT * FROM {CATALOG}.ops.stream_health ORDER BY measured_at DESC LIMIT 6"))

print(f"[OK] Ops telemetry updated for '{CATALOG}' | gate pass_rate={pass_rate:.4%}")