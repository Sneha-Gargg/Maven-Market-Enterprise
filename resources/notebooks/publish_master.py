# Databricks notebook source
"""Check the current release decision and publish only an approved batch."""
import json
import sys
from pathlib import Path


def publish(expected):
    from databricks.sdk import WorkspaceClient

    sys.path.insert(0, str(Path(dbutils.widgets.get("repo_root")) / "resources"))
    from master_release import (COLUMNS, CUSTOMER_ROW_FILTERS, decision, gate_sql, provision_sql,
                                publish_sql, reporting_query)

    catalog = dbutils.widgets.get("catalog")
    pid = dbutils.widgets.get("pipeline_id")
    run_id = int(dbutils.widgets.get("job_run_id"))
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

    customer_filters = {}
    if catalog == "maven_dev":
        for name, (_, columns) in CUSTOMER_ROW_FILTERS.items():
            attached = client.tables.get(f"{catalog}.gold.{name}").row_filter
            if attached:
                if tuple(attached.input_column_names) != columns:
                    raise RuntimeError(f"Unexpected customer policy inputs for {name}")
                reporting_query(catalog, name, attached.function_name)
                customer_filters[name] = attached.function_name

    published_objects = spark.sql(f"""
        SELECT table_schema, table_name FROM {catalog}.information_schema.tables
        WHERE (table_schema = 'ops' AND table_name = 'master_dashboard_snapshot')
           OR (table_schema = 'gold' AND table_name LIKE 'v_approved_%')
    """).collect()
    published_objects = {(row.table_schema, row.table_name) for row in published_objects}
    required_objects = {("ops", "master_dashboard_snapshot"), *(("gold", f"v_approved_{name}") for name in COLUMNS)}
    include_customer_country = "dim_customer" in customer_filters
    snapshot = f"{catalog}.ops.master_dashboard_snapshot"
    if catalog == "maven_dev" and ("ops", "master_dashboard_snapshot") in published_objects:
        has_country = "country" in spark.table(snapshot).schema["dim_customer"].dataType.fieldNames()
        if include_customer_country and not has_country:
            spark.sql(f"ALTER TABLE {snapshot} ADD COLUMNS (dim_customer.country STRING)").collect()
        include_customer_country = include_customer_country or has_country

    if not required_objects.issubset(published_objects):
        for statement in provision_sql(catalog, customer_filters=customer_filters):
            spark.sql(statement).collect()

    if customer_filters and any(("gold", f"v_approved_{name}") in published_objects for name in customer_filters):
        definitions = spark.sql(f"""
            SELECT table_name, view_definition FROM {catalog}.information_schema.views
            WHERE table_schema = 'gold' AND table_name LIKE 'v_approved_%'
        """).collect()
        existing = {row.table_name: " ".join((row.view_definition or "").split()) for row in definitions}
        for name, function in customer_filters.items():
            view = f"v_approved_{name}"
            if ("gold", view) not in published_objects:
                continue
            base_function = f"{catalog}.governance.{CUSTOMER_ROW_FILTERS[name][0]}"
            current_query = reporting_query(catalog, name, function)
            approved = {" ".join(reporting_query(catalog, name, policy).split())
                        for policy in (function, base_function)}
            if existing.get(view) in approved:
                continue
            if existing.get(view) != " ".join(reporting_query(catalog, name).split()):
                raise RuntimeError(f"Review the existing definition of {catalog}.gold.{view} before publishing")
            spark.sql(f"ALTER VIEW {catalog}.gold.{view} AS {current_query}").collect()

    if client.pipelines.get(pid).latest_updates[0].update_id != expected:
        raise RuntimeError("A newer medallion update started during reporting setup.")
    spark.sql(publish_sql(catalog, run_id, expected, include_customer_country=include_customer_country)).collect()
    return {"published_run": run_id, "update_id": expected, "pass_rate": rate,
            "comparisons": report["comparisons"]}

for key in ("action", "catalog", "pipeline_id", "job_run_id", "repo_root"):
    dbutils.widgets.text(key, "")
action = dbutils.widgets.get("action")
if action not in ("check", "publish"):
    raise RuntimeError(f"Unsupported release action: {action}")
reason = dbutils.jobs.taskValues.get(taskKey="runtime_evidence", key="decision", default="MISSING_GATE")
if reason != "APPROVED":
    raise RuntimeError(f"Quality gate rejected the batch ({reason}). Previous dashboard snapshot retained.")
expected = dbutils.jobs.taskValues.get(taskKey="runtime_evidence", key="release_update", default="missing")
rate = dbutils.jobs.taskValues.get(taskKey="runtime_evidence", key="pass_rate", default=-1)
if not expected or expected == "missing" or not isinstance(rate, (int, float)) or not 0.99 <= rate <= 1:
    raise RuntimeError("Missing or invalid quality approval. Previous dashboard snapshot retained.")

result = {"decision": reason, "update_id": expected, "pass_rate": rate}
if action == "publish":
    result = publish(expected)
dbutils.notebook.exit(json.dumps(result))
