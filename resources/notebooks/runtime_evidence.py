# Databricks notebook source
"""DAB adapter: current resource identities and authoritative terminal states.

Runs after the unchanged source collector. No Bronze/Silver/Gold data is changed.
Published event-log states are selected by event time (MAX(state) is not temporal).
"""
import json
from pathlib import Path
from itertools import islice
from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F

for key, default in {
    "catalog": "maven_dev", "workspace_id": "7405611654917779", "pipeline_id": "",
    "event_log_name": "event_log_maven_medallion_pipeline", "job_id": "", "job_run_id": "",
    "repo_root": "",
}.items():
    dbutils.widgets.text(key, default)
p = {key: dbutils.widgets.get(key).strip() for key in (
    "catalog", "workspace_id", "pipeline_id", "event_log_name", "job_id", "job_run_id", "repo_root",
)}
catalog = p["catalog"]
assert catalog in ("maven_dev", "maven_test", "maven_prod")
env = catalog.removeprefix("maven_")
assert p["event_log_name"].replace("_", "").isalnum()
log = f"{catalog}.ops.{p['event_log_name']}"
assert spark.catalog.tableExists(log), "Published event log is required"
pipeline_id = p["pipeline_id"]
assert len(pipeline_id) == 36 and all(c in "0123456789abcdef-" for c in pipeline_id)

spark.sql(f"""
MERGE INTO {catalog}.ops.pipeline_update_metrics t
USING (
  WITH states AS (
    SELECT CAST(origin.update_id AS STRING) AS update_id,
           CAST(details:update_progress.state AS STRING) AS state,
           timestamp,
           row_number() OVER (PARTITION BY origin.update_id ORDER BY timestamp DESC, id DESC) AS rn
    FROM {log}
    WHERE event_type='update_progress'
      AND CAST(origin.pipeline_id AS STRING)='{pipeline_id}'
  ), bounds AS (
    SELECT CAST(origin.update_id AS STRING) AS update_id, min(timestamp) AS start_ts, max(timestamp) AS end_ts
    FROM {log}
    WHERE origin.update_id IS NOT NULL
      AND CAST(origin.pipeline_id AS STRING)='{pipeline_id}'
    GROUP BY origin.update_id
  )
  SELECT '{env}' AS env, b.update_id, '{pipeline_id}' AS pipeline_name,
         s.state, b.start_ts,
         CASE WHEN s.state IN ('COMPLETED','FAILED','CANCELED') THEN b.end_ts END AS end_ts,
         timestampdiff(SECOND,b.start_ts,b.end_ts) AS duration_sec
  FROM bounds b JOIN states s ON b.update_id=s.update_id AND s.rn=1
) s
ON t.update_id=s.update_id AND t.env=s.env
WHEN MATCHED THEN UPDATE SET t.pipeline_name=s.pipeline_name, t.state=s.state,
  t.start_ts=s.start_ts, t.end_ts=s.end_ts, t.duration_sec=s.duration_sec
WHEN NOT MATCHED THEN INSERT
  (env,update_id,pipeline_name,state,start_ts,end_ts,duration_sec,rows_output,passed_evals,failed_evals)
VALUES (s.env,s.update_id,s.pipeline_name,s.state,s.start_ts,s.end_ts,s.duration_sec,0,0,0)
""").collect()

# Native notebook authentication; no tokens or secret values are read or logged.
w = WorkspaceClient()
snapshot = []
task_snapshot = []
for job in w.jobs.list():
    tags = job.settings.tags or {}
    if tags.get("project") != "maven_market" or tags.get("environment") != env:
        continue
    for run in islice(w.jobs.list_runs(job_id=job.job_id, limit=10, expand_tasks=True), 10):
        state = run.state
        terminal = state.result_state.value if state and state.result_state else None
        lifecycle = state.life_cycle_state.value if state and state.life_cycle_state else "UNKNOWN"
        status = "SUCCESS" if terminal == "SUCCESS" else ("FAILED" if terminal in ("FAILED", "TIMEDOUT") else (terminal or lifecycle))
        snapshot.append({
            "workspace_id": p["workspace_id"], "env": env, "job_id": str(job.job_id),
            "run_id": str(run.run_id), "start_ms": run.start_time or None,
            "end_ms": run.end_time or None, "result_state": terminal,
            "termination_code": None, "status": status,
        })
        for task in run.tasks or []:
            result = task.state.result_state.value if task.state and task.state.result_state else None
            life = task.state.life_cycle_state.value if task.state and task.state.life_cycle_state else "UNKNOWN"
            task_status = "SUCCESS" if result == "SUCCESS" else ("FAILED" if result in ("FAILED", "TIMEDOUT") else (result or life))
            task_snapshot.append({
                "workspace_id": p["workspace_id"], "env": env, "job_id": str(job.job_id),
                "run_id": str(run.run_id), "task_run_id": str(task.run_id), "task_key": task.task_key,
                "start_ms": task.start_time or None, "end_ms": task.end_time or None, "status": task_status,
            })
if snapshot:
    from pyspark.sql.types import StructType, StructField, StringType, LongType
    schema = StructType([StructField(k, LongType() if k in ("start_ms", "end_ms") else StringType(), True)
                         for k in snapshot[0]])
    spark.createDataFrame(snapshot, schema).createOrReplaceTempView("_dab_job_api_snapshot")
    spark.sql(f"""
    MERGE INTO {catalog}.ops.job_run_metrics t
    USING (
      SELECT workspace_id,env,job_id,run_id,timestamp_millis(start_ms) AS run_start,
             timestamp_millis(end_ms) AS run_end,
             CAST((end_ms-start_ms)/1000 AS BIGINT) AS duration_sec,
             result_state,termination_code,status FROM _dab_job_api_snapshot
    ) s
    ON t.workspace_id=s.workspace_id AND t.job_id=s.job_id AND t.run_id=s.run_id
    WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """).collect()
if task_snapshot:
    from pyspark.sql.types import StructType, StructField, StringType, LongType
    schema = StructType([StructField(k, LongType() if k in ("start_ms", "end_ms") else StringType(), True)
                         for k in task_snapshot[0]])
    spark.createDataFrame(task_snapshot, schema).createOrReplaceTempView("_dab_task_api_snapshot")
    spark.sql(f"""
    MERGE INTO {catalog}.ops.job_task_run_metrics t
    USING (
      SELECT workspace_id,env,job_id,run_id,task_run_id,task_key,
             timestamp_millis(start_ms) AS task_start,timestamp_millis(end_ms) AS task_end,
             CAST((end_ms-start_ms)/1000 AS BIGINT) AS duration_sec,status
      FROM _dab_task_api_snapshot
    ) s
    ON t.workspace_id=s.workspace_id AND t.job_id=s.job_id AND t.task_run_id=s.task_run_id
    WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """).collect()
latest = spark.sql(f"SELECT update_id,state FROM {catalog}.ops.pipeline_update_metrics WHERE env='{env}' ORDER BY start_ts DESC LIMIT 1").first()
assert latest is not None, "Pipeline telemetry is missing"

# Public list prices are deployment data, not privileged account telemetry.
# SQL monitoring reads the platform's permission-filtered usage view and joins
# this snapshot, so runtime principals need no broad system-table SELECT grant.
prices = json.loads((Path(p["repo_root"]) / "resources/azure_list_prices.json").read_text(encoding="utf-8"))
columns = ("sku_name", "cloud", "usage_unit", "currency_code", "price_start_time", "price_end_time", "price_usd")
rows = [tuple(row.get(k) for k in columns) + (prices["captured_at"],) for row in prices["prices"]]
assert rows and all(row[3] == "USD" for row in rows)
schema = ", ".join(k + " STRING" for k in columns) + ", captured_at STRING"
price_df = spark.createDataFrame(rows, schema)
for key in ("price_start_time", "price_end_time", "captured_at"):
    price_df = price_df.withColumn(key, F.to_timestamp(key))
price_df = price_df.withColumn("price_usd", F.col("price_usd").cast("decimal(38,18)"))
price_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.ops.dabs_list_price_snapshot")
print(json.dumps({"catalog": catalog, "pipeline_id": pipeline_id, "latest_update": latest.asDict(),
                  "job_runs_captured": len(snapshot), "task_runs_captured": len(task_snapshot), "public_price_rows": len(rows),
                  "telemetry_source": "published event log + Jobs API; scoped usage collected by SQL task"}))

# Derive a task value from this master update, independent of which event log
# the supplied collector happened to discover. No missing task can authorize a release.
dbutils.widgets.text("evaluate_master_gate", "")
if dbutils.widgets.get("evaluate_master_gate") == "true":
    import sys
    sys.path.insert(0, str(Path(p["repo_root"]) / "resources"))
    from master_release import gate_sql, decision, missing_expectations

    run = w.api_client.do("GET", "/api/2.2/jobs/runs/get", query={"run_id": int(p["job_run_id"])})
    report = spark.sql(gate_sql(catalog, pipeline_id, run)).first().asDict()
    emitted = dbutils.jobs.taskValues.get(taskKey="collect_metrics", key="pass_rate", default=-1)
    reason, pass_rate = decision(report, emitted)
    if reason in ("APPROVED", "PASS_RATE_BELOW_99_PERCENT", "CRITICAL_RULE_FAILURE", "RECONCILIATION_FAILED"):
        spark.sql(missing_expectations(catalog, pipeline_id, run, report)).collect()
        kpi = spark.sql(f"SELECT * FROM {catalog}.ops.vw_dq_kpis WHERE env='{env}'").first()
        if reason == "APPROVED" and (
            not kpi or kpi.total_evaluations != report["checked"] or kpi.passed_evaluations != report["passed"]
            or kpi.critical_failures != 0 or kpi.pass_rate is None or kpi.pass_rate < 0.99
            or kpi.unexplained_variance is None or abs(kpi.unexplained_variance) >= 0.01
        ):
            reason, pass_rate = "INCONSISTENT_PUBLISHED_METRICS", 0.0
    print(json.dumps({"quality": report, "decision": reason, "gate_value": pass_rate}, default=str))
    dbutils.jobs.taskValues.set(key="decision", value=reason)
    dbutils.jobs.taskValues.set(key="release_update", value=report["update_id"] or "missing")
    dbutils.jobs.taskValues.set(key="pass_rate", value=pass_rate)
