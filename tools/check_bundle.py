"""Check source integrity, manual execution and paused recurring triggers offline."""
import argparse
import ast
import copy
import json
from graphlib import TopologicalSorter
from pathlib import Path

import yaml
from prepare_bundle import ROOT, prepare
from refresh_price_snapshot import validate as validate_prices


class UniqueKeys(yaml.SafeLoader):
    pass


def mapping(loader, node, deep=False):
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in result:
            raise ValueError(f"Duplicate YAML key: {key}")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueKeys.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, mapping)


def merge(left, right):
    result = copy.deepcopy(left)
    for key, value in right.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = merge(result[key], value)
        elif key in ("tasks", "job_clusters", "depends_on") and isinstance(value, list) and isinstance(result.get(key), list):
            # DAB target overrides join these lists by their declared identity.
            identity = "job_cluster_key" if key == "job_clusters" else "task_key"
            by_id = {item[identity]: item for item in result[key]}
            for item in value:
                name = item[identity]
                by_id[name] = merge(by_id[name], item) if name in by_id else copy.deepcopy(item)
            result[key] = list(by_id.values())
        else:
            result[key] = copy.deepcopy(value)
    return result


def notebook_source(path):
    if path.suffix == ".ipynb":
        nb = json.loads(path.read_text(encoding="utf-8-sig"))
        return "\n".join("".join(cell.get("source", [])) for cell in nb["cells"] if cell["cell_type"] == "code")
    return path.read_text(encoding="utf-8-sig")


def widgets(source):
    # Single-line notebook magics are not Python expressions.
    cleaned = "\n".join(line if not line.lstrip().startswith(("%", "!")) else "# notebook magic" for line in source.splitlines())
    tree = ast.parse(cleaned)
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in ("text", "dropdown", "multiselect") and node.args and isinstance(node.args[0], ast.Constant):
                names.add(node.args[0].value)
        if isinstance(node, ast.For) and isinstance(node.iter, ast.Call):
            function = node.iter.func
            if isinstance(function, ast.Attribute) and function.attr == "items" and isinstance(function.value, ast.Dict):
                names.update(key.value for key in function.value.keys if isinstance(key, ast.Constant))
    return names


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_schema(documents, schema_path):
    import jsonschema
    import regex
    schema = json.loads(schema_path.read_text(encoding="utf-8-sig"))

    def unicode_pattern(validator, pattern, instance, subschema):
        if isinstance(instance, str) and not regex.search(pattern, instance):
            yield jsonschema.ValidationError(f"{instance!r} does not match {pattern!r}")

    validator = jsonschema.validators.extend(jsonschema.Draft202012Validator, {"pattern": unicode_pattern})(schema)
    for path, document in documents:
        errors = sorted(validator.iter_errors(document), key=lambda error: str(error.path))
        require(not errors, f"{path.name}: {errors[0].message if errors else ''}")


def main(schema_path=None):
    prepare(check=True)
    validate_prices(json.loads((ROOT / "dabs/data/azure_list_prices.json").read_text(encoding="utf-8")))
    root = yaml.load((ROOT / "databricks.yml").read_text(encoding="utf-8"), Loader=UniqueKeys)
    paths = [ROOT / "databricks.yml"]
    for pattern in root["include"]:
        matches = sorted(ROOT.glob(pattern))
        require(matches, f"Empty include: {pattern}")
        paths.extend(matches)
    documents = [(path, yaml.load(path.read_text(encoding="utf-8"), Loader=UniqueKeys)) for path in paths]
    if schema_path:
        validate_schema(documents, schema_path)
    combined = {}
    for _, document in documents:
        combined = merge(combined, document)
    require(combined["bundle"]["engine"] == "direct", "Policy resource requires direct deployment engine")
    require(set(combined["targets"]) == {"dev", "test", "prod"}, "Expected three targets")
    for env, target in combined["targets"].items():
        require(target.get("mode") != "development", "Development mode can override zero run concurrency")
        presets = target["presets"]
        require(presets["jobs_max_concurrent_runs"] == 1 and presets["trigger_pause_status"] == "PAUSED", "Manual runs must work while recurring triggers stay paused")
        require(presets["pipelines_development"] is False, "Pipeline must stop after a triggered update")
        values = target["variables"]
        require(values["catalog"] == f"maven_{env}", "Catalog isolation")
        if env != "dev":
            require(values["mongo_db"] == f"maven_market_{env}", "MongoDB isolation")
            require(values["topic_orders"] == f"online-orders-{env}", "Order-topic isolation")
            require(values["topic_inventory"] == f"inventory-events-{env}", "Inventory-topic isolation")
        resources = merge(combined["resources"], target.get("resources", {}))
        require(set(resources) == {"jobs", "pipelines", "dashboards", "cluster_policies", "alerts"}, "Storage/bootstrap resources must stay outside this bundle")
        require(len(resources["pipelines"]) == 1 and len(resources["dashboards"]) == 8, "Resource contract")
        for pipeline in resources["pipelines"].values():
            require(pipeline["continuous"] is False, "Continuous compute is disabled")
            require(pipeline.get("development") is not True and pipeline["clusters"][0]["num_workers"] == 0, "Bounded triggered pipeline compute")
            require(pipeline["notifications"][0]["email_recipients"] == "${var.notification_emails}", "Native pipeline failure notifications")
            require(len(pipeline["libraries"]) == 10, "Exactly ten medallion notebooks are pipeline libraries")
            for library in pipeline["libraries"]:
                path = (ROOT / "resources" / library["notebook"]["path"]).resolve()
                require(path.is_file() and path.suffix == ".ipynb", f"Missing native notebook: {path}")
                require("setup" not in path.parts and "ops" not in path.parts, "Pipeline must contain declarative definitions only")
        policy = resources["cluster_policies"]["maven_job_compute"]
        require(policy["max_clusters_per_user"] == 1 and policy["definition"]["num_workers"]["value"] == 0, "One-node Jobs policy")
        pipeline_policy = resources["cluster_policies"]["maven_pipeline_compute"]
        require(pipeline_policy["definition"]["cluster_type"]["value"] == "dlt", "Lakeflow requires a pipeline-specific compute policy")
        require(pipeline_policy["max_clusters_per_user"] == 1 and pipeline_policy["definition"]["num_workers"]["value"] == 0, "One-node pipeline policy")
        require(resources["pipelines"]["maven_medallion"]["clusters"][0]["policy_id"] == "${resources.cluster_policies.maven_pipeline_compute.id}", "Runtime principal must use the authorized pipeline policy")
        jobs = resources["jobs"]
        require(values.get("bronze_demo_checks", combined["variables"]["bronze_demo_checks"]["default"]) == ("YES" if env == "test" else "NO"), "Optional Bronze demonstrations must use staged TEST inputs")
        require(len(jobs) == (7 if env == "test" else 6), "TEST-only integration job plus common observability job")
        for key, job in jobs.items():
            require(job["max_concurrent_runs"] == 1 and job["queue"]["enabled"] is False, f"{key}: manual one-off execution and no backlog")
            require({"cost_center", "dev", "environment", "managed_by", "owner", "project", "workflow_role"} <= job["tags"].keys(), f"{key}: required attribution tags")
            require(0 < job["timeout_seconds"] <= 7200, f"{key}: finite job timeout")
            if "schedule" in job:
                require(job["schedule"]["pause_status"] == "PAUSED", f"{key}: unpaused schedule")
            tasks = {task["task_key"]: task for task in job["tasks"]}
            graph = {name: {d["task_key"] for d in task.get("depends_on", [])} for name, task in tasks.items()}
            require(all(deps <= tasks.keys() for deps in graph.values()), f"{key}: unknown task dependency")
            list(TopologicalSorter(graph).static_order())
            for task in tasks.values():
                allowed_retries = 1 if key == "maven_ingest_once" and task["task_key"] in ("extract_mongo", "drain_kafka") else 0
                require(task["timeout_seconds"] > 0 and task.get("max_retries") == allowed_retries, f"{key}: bounded timeout and intentional retry policy")
                require(task.get("run_if", "ALL_SUCCESS") == "ALL_SUCCESS", f"{key}: quality tasks fail closed")
                if "notebook_task" not in task:
                    continue
                nb = task["notebook_task"]
                path = (ROOT / "resources" / nb["notebook_path"]).resolve()
                require(path.is_file() and ROOT in path.parents, f"{key}: invalid notebook path")
                require(not path.name.startswith("00_") and "bootstrap" not in path.parts, "Do not schedule cleanup or environment bootstrap notebooks")
                declared = widgets(notebook_source(path))
                require(set(nb.get("base_parameters", {})) <= declared, f"{key}/{task['task_key']}: undeclared notebook parameters: {set(nb.get('base_parameters', {})) - declared}")
            if key in ("maven_seed_sources", "maven_ingest_once"):
                require(job["parameters"] == [{"name": "confirm_source_writes", "default": "NO"}], f"{key}: explicit source-write gate")
                require(tasks["preflight"]["notebook_task"]["base_parameters"]["confirm_source_writes"] == "{{job.parameters.confirm_source_writes}}", "Source-write gate must be wired")
            for cluster in job["job_clusters"]:
                spec = cluster["new_cluster"]
                require(spec["num_workers"] == 0 and "existing_cluster_id" not in spec, "Bounded ephemeral Jobs compute")
        refresh = jobs["maven_refresh"]
        refresh_tasks = {t["task_key"]: t for t in refresh["tasks"]}
        validation = next(c["new_cluster"] for c in refresh["job_clusters"] if c["job_cluster_key"] == "task_compute")
        require(validation["data_security_mode"] == "USER_ISOLATION", "Streaming-table history verification requires Standard access mode")
        if env == "test":
            require(refresh_tasks["stage_test_demos"]["depends_on"] == [{"task_key": "medallion"}], "Establish TEST schema before staging demonstrations")
            require({d["task_key"] for d in refresh_tasks["bootstrap_ops"]["depends_on"]} == {"medallion", "medallion_demo_update"}, "Verify only after TEST demonstration update")
        else:
            require("stage_test_demos" not in refresh_tasks, "No DEV/PROD demo writes")
        if "maven_seed_sources" in jobs:
            tasks = {t["task_key"]: t for t in jobs["maven_seed_sources"]["tasks"]}
            require(tasks["produce_kafka"]["notebook_task"]["base_parameters"]["duration_sec"] == "15", "Kafka producer must be bounded")
        for key in ("maven_ingest_once", "maven_seed_sources"):
            drain = next(t for t in jobs[key]["tasks"] if t["task_key"] == "drain_kafka")
            require(drain["notebook_task"]["base_parameters"]["trigger_mode"] == "available_now", "Kafka drain must terminate")
        for dash in resources["dashboards"].values():
            require(dash["embed_credentials"] is False, "Dashboards use viewer credentials")
            require("serialized_dashboard" in dash and "file_path" not in dash, "Resolve resource references in generated serialized dashboards")
        require(len(resources["alerts"]) == 6, "Six monitoring alert categories")
        for alert in resources["alerts"].values():
            require(alert["schedule"]["pause_status"] == "PAUSED", "No automatic SQL warehouse starts")
            require(alert["evaluation"]["empty_result_state"] == "TRIGGERED", "Missing telemetry must not report healthy")
            require(alert["run_as"]["service_principal_name"] == "${var.runtime_sp}", "Environment runtime identity for SQL alerts")
        print(f"PASS {env}: {len(jobs)} manually runnable jobs, 1 triggered pipeline, 2 bounded policies, 8 dashboards, 6 paused alerts")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", type=Path, help="JSON produced by the pinned Databricks CLI bundle schema command")
    main(parser.parse_args().schema)
