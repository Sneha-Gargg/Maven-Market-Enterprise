"""Record authoritative completed-run status after the master has finished.

The in-job collector sees its own parent as RUNNING. This operator/CI step
records the actual terminal state without creating another Databricks Job.
"""
import argparse
import json
import re
import subprocess
import tempfile
import time
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, choices=("dev", "test", "prod"))
    selector = parser.add_mutually_exclusive_group(required=True)
    selector.add_argument("--run-id", type=int)
    selector.add_argument("--run-log", type=Path)
    parser.add_argument("--databricks-cli", default="databricks")
    parser.add_argument("--profile")
    parser.add_argument("--warehouse-id", default="88267ce6d68e6365")
    args = parser.parse_args()

    def cli(*words):
        command = [args.databricks_cli, *words, "-o", "json"]
        if args.profile:
            command += ["-p", args.profile]
        result = subprocess.run(command, capture_output=True, text=True, encoding="utf-8")
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return json.loads(result.stdout)

    run_id = args.run_id
    if args.run_log:
        match = re.search(r"Run URL:\s+\S*?/runs/(\d+)", args.run_log.read_text(encoding="utf-8"))
        assert match, "No master run URL in the verification log"
        run_id = int(match.group(1))
    run = cli("jobs", "get-run", str(run_id))
    assert run["state"].get("result_state") == "SUCCESS", "Cannot record success for an unsuccessful master"
    job = cli("jobs", "get", str(run["job_id"]))
    tags = job["settings"].get("tags", {})
    expected_branch = "newupdated.feature" if args.target == "dev" else "main"
    assert tags.get("environment") == args.target and tags.get("branch") == expected_branch
    assert tags.get("workflow_role") == "master_orchestrator"
    assert run.get("end_time", 0) > 0
    catalog = "maven_" + args.target
    job_id = str(run["job_id"])

    def literal(value):
        return "NULL" if value is None else "'" + str(value).replace("'", "''") + "'"

    start, end = run["start_time"], run["end_time"]
    statements = [f"""MERGE INTO {catalog}.ops.job_run_metrics t USING (
      SELECT '7405611654917779' AS workspace_id,'{args.target}' AS env,
      '{job_id}' AS job_id,'{run_id}' AS run_id,timestamp_millis({start}) AS run_start,
      timestamp_millis({end}) AS run_end,CAST(({end}-{start})/1000 AS BIGINT) AS duration_sec,
      'SUCCESS' AS result_state,CAST(NULL AS STRING) AS termination_code,'SUCCESS' AS status
    ) s ON t.workspace_id=s.workspace_id AND t.job_id=s.job_id AND t.run_id=s.run_id
    WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"""]
    for task in run.get("tasks", []):
        state = task.get("state", {})
        status = state.get("result_state") or state.get("life_cycle_state")
        task_start, task_end = task.get("start_time", 0), task.get("end_time", 0)
        start_sql = f"timestamp_millis({task_start})" if task_start else "CAST(NULL AS TIMESTAMP)"
        end_sql = f"timestamp_millis({task_end})" if task_end else "CAST(NULL AS TIMESTAMP)"
        duration_sql = f"CAST(({task_end}-{task_start})/1000 AS BIGINT)" if task_start and task_end else "CAST(NULL AS BIGINT)"
        statements.append(f"""MERGE INTO {catalog}.ops.job_task_run_metrics t USING (
          SELECT '7405611654917779' AS workspace_id,'{args.target}' AS env,
          '{job_id}' AS job_id,'{run_id}' AS run_id,'{task['run_id']}' AS task_run_id,
          {literal(task['task_key'])} AS task_key,{start_sql} AS task_start,
          {end_sql} AS task_end,{duration_sql} AS duration_sec,{literal(status)} AS status
        ) s ON t.workspace_id=s.workspace_id AND t.job_id=s.job_id AND t.task_run_id=s.task_run_id
        WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    with tempfile.TemporaryDirectory(prefix="maven-run-finalization-") as temporary:
        for index, statement in enumerate(statements):
            request = Path(temporary) / f"statement_{index}.json"
            request.write_text(json.dumps({"warehouse_id": args.warehouse_id, "statement": statement,
                "wait_timeout": "0s", "on_wait_timeout": "CONTINUE"}), encoding="utf-8")
            response = cli("api", "post", "/api/2.0/sql/statements", "--json", "@" + str(request))
            deadline = time.monotonic() + 300
            while response["status"]["state"] in ("PENDING", "RUNNING") and time.monotonic() < deadline:
                time.sleep(3)
                response = cli("api", "get", "/api/2.0/sql/statements/" + response["statement_id"])
            assert response["status"]["state"] == "SUCCEEDED", response["status"]
    print(json.dumps({"catalog": catalog, "run_id": run_id, "authoritative_status": "SUCCESS",
                      "task_attempts_recorded": len(run.get("tasks", []))}))


if __name__ == "__main__":
    main()
