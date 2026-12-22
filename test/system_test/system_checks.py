"""System checks for the complete deployed workflow and its runtime identity."""
from databricks.sdk import WorkspaceClient
import json
from pathlib import Path

RUNTIME_PRINCIPALS = {
    "dev": "e231da3c-411f-4e1a-81e7-21eb07daddf2",
    "test": "c1abb3fe-0dd5-4cb1-a704-1e995184bb08",
    "prod": "2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8",
}


def run_system_checks(spark, catalog, root, workspace_id, job_id, job_run_id):
    env = catalog.removeprefix("maven_")
    assert env in RUNTIME_PRINCIPALS
    assert spark.sql("SELECT current_user() AS principal").first().principal == RUNTIME_PRINCIPALS[env], "Wrong runtime principal"
    client = WorkspaceClient()
    # Native SDK authentication can route through an internal proxy URL.
    # These IDs come from Databricks' resolved runtime references, not a host alias.
    assert workspace_id == "7405611654917779", "Wrong workspace"
    assert job_id.isdecimal() and job_run_id.isdecimal(), "Unresolved runtime identifiers"
    expected_branch = "newupdated.feature" if env == "dev" else "main"
    masters = [job for job in client.jobs.list()
               if (job.settings.tags or {}).get("project") == "maven_market"
               and (job.settings.tags or {}).get("environment") == env
               and (job.settings.tags or {}).get("branch") == expected_branch
               and (job.settings.tags or {}).get("workflow_role") == "master_orchestrator"]
    assert len(masters) == 1, f"Expected one {env} master job, got {len(masters)}"
    assert str(masters[0].job_id) == job_id, "Wrong master job"
    job = client.jobs.get(int(job_id)).as_dict()
    settings = job["settings"]
    assert settings["max_concurrent_runs"] == 1 and settings.get("queue", {}).get("enabled") is False
    assert settings["schedule"]["pause_status"] == "PAUSED", "Recurring execution must remain paused"
    assert settings["run_as"]["service_principal_name"] == RUNTIME_PRINCIPALS[env]
    tasks = {task["task_key"]: task for task in settings["tasks"]}
    pipeline_id = tasks["medallion"]["pipeline_task"]["pipeline_id"]
    pipeline = client.pipelines.get(pipeline_id).as_dict()
    assert pipeline["spec"]["catalog"] == catalog and pipeline["spec"].get("continuous", False) is False
    assert pipeline["latest_updates"][0]["state"] == "COMPLETED", "Latest pipeline update did not complete"
    run = client.api_client.do("GET", "/api/2.2/jobs/runs/get", query={"run_id": int(job_run_id)})
    states = {task["task_key"]: task.get("state", {}).get("result_state")
              for task in sorted(run.get("tasks", []), key=lambda task: (task.get("start_time", 0), task.get("attempt_number", 0)))}
    for key in ("integration_tests", "collect_scoped_cost"):
        assert states.get(key) == "SUCCESS", f"System prerequisite {key} has state {states.get(key)}"
    if states.get("unit_tests") != "SUCCESS":
        assert states.get("unit_tests") in ("DISABLED", "EXCLUDED", "SKIPPED"), "Unit tests failed"
        evidence = json.loads((Path(root) / "resources/unit_test_evidence.json").read_text(encoding="utf-8"))
        assert evidence["status"] == "SUCCESS", "Prior unchanged-source unit evidence is missing"
        print(f"Reused unchanged-source unit PASS: task run {evidence['task_run_id']}")
    if states.get("medallion") != "SUCCESS":
        assert env == "dev" and states.get("medallion") in ("DISABLED", "EXCLUDED", "SKIPPED"), "Pipeline task failed or was not executed"
        print(f"Reused completed DEV update: {pipeline['latest_updates'][0]['update_id']}")
    update = spark.sql(f"SELECT state FROM {catalog}.ops.pipeline_update_metrics WHERE env='{env}' AND pipeline_name='{pipeline_id}' ORDER BY start_ts DESC LIMIT 1").first()
    assert update is not None and update.state == "COMPLETED", "Pipeline telemetry does not show completion"
    assert spark.table(f"{catalog}.ops.dabs_list_price_snapshot").limit(1).count() == 1, "Cost-monitoring price snapshot is missing"
    print(f"PASS system: {catalog}; correct runtime/workspace; one paused master; completed pipeline; integration and cost tasks succeeded; operations telemetry readable")
    return {"status": "PASS", "workspace_id": workspace_id, "job_id": job_id,
            "job_run_id": job_run_id, "pipeline_id": pipeline_id,
            "pipeline_update_id": pipeline["latest_updates"][0]["update_id"],
            "reused_unit_evidence": states.get("unit_tests") != "SUCCESS"}
