# Databricks notebook source
# Databricks notebook source
dbutils.widgets.dropdown("catalog", "maven_dev", ["maven_dev", "maven_test", "maven_prod"])
CATALOG = dbutils.widgets.get("catalog").strip()
ENV     = CATALOG.replace("maven_", "")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.ops")

# 1. Rule Evaluations (Reqs 45, 153: 1 row per rule evaluation per run)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.dq_rule_results (
    run_id        STRING,
    update_id     STRING,
    env           STRING,
    source_system STRING,
    dataset       STRING,
    rule_name     STRING,
    severity      STRING,
    checked_count BIGINT,
    passed_count  BIGINT,
    failed_count  BIGINT,
    event_ts      TIMESTAMP,
    status        STRING
) USING DELTA
""")

# 2. Distinct Quarantined Records (Reqs 44, 153, 155: PII-redacted, distinct from evaluations)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.dq_quarantine (
    quarantine_id    STRING,
    env              STRING,
    dataset          STRING,
    record_key       STRING,
    rule_names       ARRAY<STRING>,
    reason_code      STRING,
    payload_redacted STRING,
    first_seen_ts    TIMESTAMP,
    last_seen_ts     TIMESTAMP,
    reprocessed_flag BOOLEAN
) USING DELTA
""")

# 3. Reconciliation Results (Req 46, 153: run-scoped contract shared with 04_gold_verify_and_reconcile)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.reconciliation_results (
    run_id       STRING,
    run_ts       TIMESTAMP,
    metric       STRING,
    source_value DECIMAL(18,2),
    gold_value   DECIMAL(18,2),
    variance     DECIMAL(18,2),
    explained    DECIMAL(18,2),
    unexplained  DECIMAL(18,2),
    status       STRING
) USING DELTA
""")

# 4. Streaming Health (Req 33: throughput, event-time lag, late & quarantined counts)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.stream_health (
    measured_at        TIMESTAMP,
    env                STRING,
    stream_name        STRING,
    total_events       BIGINT,
    events_last_15m    BIGINT,
    latest_event_ts    TIMESTAMP,
    lag_seconds        BIGINT,
    late_events        BIGINT,
    quarantined_events BIGINT,
    slo_status         STRING
) USING DELTA
""")

# 5. Lakeflow Job Run Metrics (Req 138: aggregated to 1 row per run_id, never time slices)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.job_run_metrics (
    workspace_id     STRING,
    env              STRING,
    job_id           STRING,
    run_id           STRING,
    run_start        TIMESTAMP,
    run_end          TIMESTAMP,
    duration_sec     BIGINT,
    result_state     STRING,
    termination_code STRING,
    status           STRING
) USING DELTA
""")

# 6. Lakeflow Job Task Run Metrics (Req 138: aggregated to 1 row per task_run_id)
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

# 7. Lakeflow Declarative Pipeline Updates (Req 139)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.pipeline_update_metrics (
    env           STRING,
    update_id     STRING,
    pipeline_name STRING,
    state         STRING,
    start_ts      TIMESTAMP,
    end_ts        TIMESTAMP,
    duration_sec  BIGINT,
    rows_output   BIGINT,
    passed_evals  BIGINT,
    failed_evals  BIGINT
) USING DELTA
""")

# 8. Daily Usage & Cost (Reqs 96, 99)
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.ops.usage_cost_daily (
    usage_date    DATE,
    env           STRING,
    workload_type STRING,
    resource_id   STRING,
    sku_name      STRING,
    dbus          DECIMAL(18,4),
    estimated_usd DECIMAL(18,4)
) USING DELTA
""")

# 9. DQ Summary View (Reqs 45, 154: NULLIF returns NULL on zero denominators instead of 100%)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.ops.dq_summary AS
SELECT
    run_id,
    update_id,
    env,
    source_system,
    dataset                                                           AS table_name,
    rule_name,
    severity,
    checked_count                                                     AS records_checked,
    passed_count                                                      AS records_passed,
    failed_count                                                      AS records_failed,
    CAST(passed_count AS DOUBLE) / NULLIF(checked_count, 0)           AS pass_rate,
    ROUND(100.0 * failed_count / NULLIF(checked_count, 0), 2)         AS failure_pct,
    ROUND((unix_timestamp(current_timestamp()) - unix_timestamp(event_ts)) / 60.0, 1) AS freshness_min,
    event_ts                                                          AS run_timestamp,
    status
FROM {CATALOG}.ops.dq_rule_results
""")

# 10. Dashboard & Alert KPI View (Reqs 154, 156: evaluations vs distinct quarantine + recon variance)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.ops.vw_dq_kpis AS
WITH latest_batch AS (
    SELECT run_id
    FROM {CATALOG}.ops.dq_rule_results
    ORDER BY event_ts DESC
    LIMIT 1
),
ev AS (
    SELECT
        SUM(checked_count)                                                      AS total_evaluations,
        SUM(passed_count)                                                       AS passed_evaluations,
        SUM(failed_count)                                                       AS failed_evaluations,
        SUM(CASE WHEN severity = 'FAIL' AND failed_count > 0 THEN 1 ELSE 0 END) AS critical_failures,
        MAX(event_ts)                                                           AS last_eval_ts
    FROM {CATALOG}.ops.dq_rule_results
    WHERE run_id = (SELECT run_id FROM latest_batch)
),
q AS (
    SELECT COUNT(DISTINCT quarantine_id) AS distinct_quarantined_records
    FROM {CATALOG}.ops.dq_quarantine
    WHERE NOT reprocessed_flag
),
rc AS (
    SELECT
        COALESCE(SUM(ABS(variance)), CAST(0 AS DECIMAL(18,2)))    AS reconciliation_variance,
        COALESCE(SUM(ABS(unexplained)), CAST(0 AS DECIMAL(18,2))) AS unexplained_variance
    FROM (
        SELECT metric, variance, unexplained,
               ROW_NUMBER() OVER (PARTITION BY metric ORDER BY run_ts DESC) AS rn
        FROM {CATALOG}.ops.reconciliation_results
    ) latest_rc
    WHERE rn = 1
)
SELECT
    '{ENV}'                                                                           AS env,
    ev.total_evaluations,
    ev.passed_evaluations,
    ev.failed_evaluations,
    ROUND(CAST(ev.passed_evaluations AS DOUBLE) / NULLIF(ev.total_evaluations, 0), 6) AS pass_rate,
    ROUND(100.0 * ev.passed_evaluations / NULLIF(ev.total_evaluations, 0), 2)         AS pass_rate_pct,
    COALESCE(ev.critical_failures, 0)                                                 AS critical_failures,
    q.distinct_quarantined_records,
    rc.reconciliation_variance,
    rc.unexplained_variance,
    ROUND((unix_timestamp(current_timestamp()) - unix_timestamp(ev.last_eval_ts)) / 60.0, 1) AS freshness_min
FROM ev
CROSS JOIN q
CROSS JOIN rc
""")

# 11. Daily Schedule Status View (Req 142: distinguishes RUNNING vs FAILED vs NOT_YET_STARTED vs MISSED)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.ops.vw_daily_schedule_status AS
SELECT
    current_date() AS schedule_date,
    COALESCE(
        (SELECT status FROM {CATALOG}.ops.job_run_metrics
         WHERE CAST(run_start AS DATE) = current_date()
         ORDER BY run_start DESC LIMIT 1),
        CASE
            WHEN hour(current_timestamp() + INTERVAL 5 HOURS 30 MINUTES) < 6
            THEN 'NOT_YET_STARTED'
            ELSE 'MISSED_OR_NOT_STARTED'
        END
    ) AS daily_batch_status,
    current_timestamp() AS data_as_of_ts
""")

print(f"[OK] Bootstrapped all 8 governed tables and 3 views in '{CATALOG}.ops'.")