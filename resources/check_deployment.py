"""Check an existing bundle deployment using read-only metadata calls."""
import argparse
import json
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def cli(*args):
    return json.loads(subprocess.check_output(["databricks", *args, "-o", "json"], text=True))


def check_plan(path):
    plan = json.loads(path.read_text(encoding="utf-8-sig"))
    allowed = {"update", "skip"}
    changes = plan["plan"]
    unsafe = {key: item["action"] for key, item in changes.items() if item["action"] not in allowed}
    if unsafe:
        raise RuntimeError(f"Expected an in-place deployment. Review these plan actions: {unsafe}")


def effective_principal(kind, name, principal, required, forbidden=()):
    grants = cli("grants", "get-effective", kind, name, "--principal", principal)
    privileges = {
        permission["privilege"]
        for assignment in grants.get("privilege_assignments", [])
        for permission in assignment["privileges"]
    }
    missing = set(required) - privileges if "ALL_PRIVILEGES" not in privileges else set()
    unexpected = set(forbidden) & (
        privileges | (set(forbidden) if "ALL_PRIVILEGES" in privileges else set())
    )
    if missing or unexpected:
        raise RuntimeError(f"{name}: missing {sorted(missing)}, unexpected {sorted(unexpected)}")
    print(f"PASS permissions: {name}")


def verify_catalog(target):
    deployed = cli("bundle", "summary", "-t", target)
    catalog = f"maven_{target}"
    resources = deployed["resources"]
    job_id = str(resources["jobs"]["maven_refresh"]["id"])
    pipeline_id = resources["pipelines"]["maven_medallion"]["id"]

    job = cli("jobs", "get", job_id)
    pipeline = cli("pipelines", "get", pipeline_id)["spec"]
    principal = job["run_as_user_name"]
    settings = job["settings"]
    if settings["schedule"]["pause_status"] != "PAUSED":
        raise RuntimeError("The master schedule must remain paused")
    if pipeline["continuous"] or pipeline["catalog"] != catalog:
        raise RuntimeError("Expected a triggered pipeline in the selected catalog")
    if pipeline.get("run_as", {}).get("service_principal_name", principal) != principal:
        raise RuntimeError("The pipeline and master job must use the same runtime identity")
    if pipeline["configuration"]["landing_path"] != f"/Volumes/{catalog}/landing/synthetic_files":
        raise RuntimeError("The pipeline points outside the selected landing volume")
    if len(resources["dashboards"]) != 8 or any(not d.get("id") for d in resources["dashboards"].values()):
        raise RuntimeError("Expected eight deployed dashboards")

    # The supplied operations notebook issues CREATE SCHEMA IF NOT EXISTS.
    checks = [("catalog", catalog, ("USE_CATALOG", "CREATE_SCHEMA"), ())]
    for schema in ("landing", "bronze", "silver", "gold", "ops", "governance"):
        required = ["USE_SCHEMA"]
        if schema not in ("landing", "governance"):
            required.append("CREATE_TABLE")
        if schema in ("bronze", "silver", "gold"):
            required.append("CREATE_MATERIALIZED_VIEW")
        if schema == "governance":
            required.append("CREATE_FUNCTION")
        checks.append(("schema", f"{catalog}.{schema}", required, ()))
    for volume in ("raw_files", "synthetic_files", "_checkpoints"):
        raw = volume == "raw_files"
        checks.append((
            "volume", f"{catalog}.landing.{volume}",
            ("READ_VOLUME",) if raw else ("READ_VOLUME", "WRITE_VOLUME"),
            ("WRITE_VOLUME",) if raw else (),
        ))

    def verify(check):
        kind, name, required, forbidden = check
        verb = "read" if kind == "volume" else "get"
        cli(f"{kind}s", verb, name)
        if required or forbidden:
            effective_principal(kind, name, principal, required, forbidden)
        else:
            print(f"PASS exists: {name}")

    with ThreadPoolExecutor(4) as workers:
        list(workers.map(verify, checks))
    print(f"PASS deployment smoke: {target}, eight dashboards, paused master, targeted catalog")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=("dev", "test", "prod"))
    parser.add_argument("--plan", type=Path)
    args = parser.parse_args()
    if args.plan:
        check_plan(args.plan)
    else:
        verify_catalog(args.target)
