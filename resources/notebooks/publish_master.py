# Databricks notebook source
"""The negative branch never touches the last approved snapshot."""
import json
import sys
from pathlib import Path
from databricks.sdk import WorkspaceClient

for key in ("action", "catalog", "pipeline_id", "job_run_id", "repo_root"):
    dbutils.widgets.text(key, "")
action = dbutils.widgets.get("action")
reason = dbutils.jobs.taskValues.get(taskKey="runtime_evidence", key="decision", default="MISSING_GATE")
if action != "publish" or reason != "APPROVED":
    raise RuntimeError(f"Master publication blocked: {reason}. Previous dashboard snapshot retained.")

sys.path.insert(0, str(Path(dbutils.widgets.get("repo_root")) / "resources"))
from master_release import COLUMNS, gate_sql, decision, provision_sql, publish_sql

catalog = dbutils.widgets.get("catalog")
pid = dbutils.widgets.get("pipeline_id")
run_id = int(dbutils.widgets.get("job_run_id"))
expected = dbutils.jobs.taskValues.get(taskKey="runtime_evidence", key="release_update", default="missing")
client = WorkspaceClient()
run = client.api_client.do("GET", "/api/2.2/jobs/runs/get", query={"run_id": run_id})
states = {t["task_key"]: t["state"].get("result_state")
          for t in sorted(run["tasks"], key=lambda t: t.get("start_time", 0))}
for task in ("runtime_evidence", "collect_scoped_cost", "smoke_tests", "check_dq_pass_rate_gate"):
    if states.get(task) != "SUCCESS":
        raise RuntimeError(f"Publication blocked by missing prerequisite {task}")

# A manually started pipeline or a repair can invalidate an earlier decision.
report = spark.sql(gate_sql(catalog, pid, run)).first().asDict()
emitted = dbutils.jobs.taskValues.get(taskKey="collect_metrics", key="pass_rate", default=-1)
status, rate = decision(report, emitted)
latest = client.pipelines.get(pid).latest_updates[0]
if status != "APPROVED" or rate < 0.99 or report["update_id"] != expected or latest.update_id != expected:
    raise RuntimeError(f"Master approval is missing or stale ({status}). Previous dashboard snapshot retained.")

if catalog != "maven_dev":
    published_objects = spark.sql(f"""
        SELECT table_name FROM {catalog}.information_schema.tables
        WHERE (table_schema = 'ops' AND table_name = 'master_dashboard_snapshot')
           OR (table_schema = 'gold' AND table_name LIKE 'v_approved_%')
    """).collect()
    required_objects = {"master_dashboard_snapshot", *(f"v_approved_{name}" for name in COLUMNS)}
    if not required_objects.issubset(row.table_name for row in published_objects):
        for statement in provision_sql(catalog):
            spark.sql(statement).collect()
        if client.pipelines.get(pid).latest_updates[0].update_id != expected:
            raise RuntimeError("A newer medallion update started during reporting setup.")

spark.sql(publish_sql(catalog, run_id, expected)).collect()
dbutils.notebook.exit(json.dumps({"published_run": run_id, "update_id": expected,
                                  "pass_rate": rate, "comparisons": report["comparisons"]}))
