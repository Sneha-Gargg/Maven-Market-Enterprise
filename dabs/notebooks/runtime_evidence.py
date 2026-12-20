# Databricks notebook source
"""DAB adapter: current resource identities and authoritative terminal states.

Runs after the unchanged source collector. No Bronze/Silver/Gold data is changed.
Published event-log states are selected by event time (MAX(state) is not temporal).
"""
import json
from databricks.sdk import WorkspaceClient

for key, default in {
    "catalog": "maven_dev", "workspace_id": "7405611654917779", "pipeline_id": "",
    "event_log_name": "event_log_maven_medallion_pipeline", "job_id": "", "job_run_id": "",
}.items():
    dbutils.widgets.text(key, default)
p = {key: dbutils.widgets.get(key).strip() for key in (
    "catalog", "workspace_id", "pipeline_id", "event_log_name", "job_id", "job_run_id",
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
for job in w.jobs.list():
    tags = job.settings.tags or {}
    if tags.get("project") != "maven_market" or tags.get("environment") != env:
        continue
    for run in w.jobs.list_runs(job_id=job.job_id, limit=10, expand_tasks=True):
        state = run.state
        terminal = state.result_state.value if state and state.result_state else None
        lifecycle = state.life_cycle_state.value if state and state.life_cycle_state else "UNKNOWN"
        status = "SUCCESS" if terminal == "SUCCESS" else ("FAILED" if terminal else lifecycle)
        snapshot.append({
            "workspace_id": p["workspace_id"], "env": env, "job_id": str(job.job_id),
            "run_id": str(run.run_id), "start_ms": run.start_time or None,
            "end_ms": run.end_time or None, "result_state": terminal,
            "termination_code": None, "status": status,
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
latest = spark.sql(f"SELECT update_id,state FROM {catalog}.ops.pipeline_update_metrics WHERE env='{env}' ORDER BY start_ts DESC LIMIT 1").first()
assert latest is not None, "Pipeline telemetry is missing"
print(json.dumps({"catalog": catalog, "pipeline_id": pipeline_id, "latest_update": latest.asDict(),
                  "job_runs_captured": len(snapshot), "telemetry_source": "published event log + Jobs API"}))
