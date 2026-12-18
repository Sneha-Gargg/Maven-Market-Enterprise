# Databricks notebook source
import json
import os
import re
import sys
from datetime import datetime
from pathlib import Path
from pyspark.sql import functions as F

for name, default in {
    "catalog": "maven_dev", "event_table": "event_log_maven_medallion",
    "pipeline_id": "", "run_id": "", "run_started_at": "", "recon_id": "",
}.items():
    dbutils.widgets.text(name, default)

catalog = dbutils.widgets.get("catalog")
event_table = dbutils.widgets.get("event_table")
pipeline_id = dbutils.widgets.get("pipeline_id")
run_id = dbutils.widgets.get("run_id")
recon_id = dbutils.widgets.get("recon_id")
started = dbutils.widgets.get("run_started_at")
assert catalog in ("maven_dev", "maven_test", "maven_prod")
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", event_table)
assert pipeline_id and run_id and recon_id and started, "Job context is required"
datetime.fromisoformat(started.replace("Z", "+00:00"))

roots = [Path(os.getcwd())]
nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
roots.append(Path("/Workspace") / nb_path.lstrip("/"))
for root in roots:
    for candidate in (root, *root.parents):
        if (candidate / "ops" / "quality_rules.py").is_file():
            sys.path.insert(0, str(candidate / "ops"))
            break
from quality_rules import evaluate_quality

# A historical successful update must not satisfy the current run's gate.
latest = (
    spark.table(f"{catalog}.ops.{event_table}")
    .where((F.col("origin.pipeline_id") == pipeline_id)
           & (F.col("timestamp") >= F.to_timestamp(F.lit(started)))
           & (F.col("event_type") == "update_progress"))
    .select(F.col("origin.update_id").alias("update_id"), "timestamp",
            F.get_json_object(F.col("details").cast("string"), "$.update_progress.state").alias("state"))
    .orderBy(F.col("timestamp").desc()).first()
)
update_id = latest["update_id"] if latest else None
completed = bool(latest and latest["state"] == "COMPLETED")

current = spark.table(f"{catalog}.ops.dq_rule_results").where(F.col("run_id") == run_id)
evaluations = current.where((F.col("source_system") == "lakeflow_pipeline")
                            & (F.col("update_id") == F.lit(update_id)))
counts = evaluations.agg(F.sum("checked_count").alias("checked"),
                         F.sum("passed_count").alias("passed"),
                         F.sum("failed_count").alias("failed")).first()
critical = current.where((F.col("severity") == "FAIL") & (F.col("failed_count") > 0)).count()
recon = spark.table(f"{catalog}.ops.reconciliation_results").where(F.col("run_id") == recon_id)
recon_count = recon.count()
bad_recon = recon.where(F.coalesce(F.col("status") != "PASS", F.lit(True))
                        | F.coalesce(F.abs(F.col("unexplained")) >= 0.01, F.lit(True))).count()
decision = evaluate_quality(
    checked=int(counts["checked"] or 0), passed=int(counts["passed"] or 0),
    failed=int(counts["failed"] or 0), critical_failures=critical,
    pipeline_completed=completed, reconciliation_passed=(recon_count >= 6 and bad_recon == 0),
)
dbutils.jobs.taskValues.set(key="quality_ok", value=str(decision["quality_ok"]).lower())
dbutils.jobs.taskValues.set(key="pass_rate", value=decision["pass_rate"] or 0.0)
print(json.dumps({"run_id": run_id, "update_id": update_id, "critical_failures": critical, **decision}))
