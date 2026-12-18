"""Offline bundle checks. Never authenticates, deploys, or runs a workspace task."""
import argparse
import ast
import copy
import fnmatch
import json
import re
from graphlib import TopologicalSorter
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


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


def load(path):
    return yaml.load(path.read_text(encoding="utf-8"), Loader=UniqueKeys)


def merge(left, right):
    result = copy.deepcopy(left)
    for key, value in right.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = merge(result[key], value)
        elif key in ("tasks", "job_clusters") and isinstance(value, list) and isinstance(result.get(key), list):
            identity = "task_key" if key == "tasks" else "job_cluster_key"
            items = copy.deepcopy(result[key])
            index = {item[identity]: position for position, item in enumerate(items)}
            for item in value:
                if item[identity] in index:
                    position = index[item[identity]]
                    items[position] = merge(items[position], item)
                else:
                    index[item[identity]] = len(items)
                    items.append(copy.deepcopy(item))
            result[key] = items
        else:
            result[key] = copy.deepcopy(value)
    return result


def declared_widgets(source):
    tree = ast.parse(source)
    widgets = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr in ("text", "dropdown", "multiselect") and node.args:
                if isinstance(node.args[0], ast.Constant):
                    widgets.add(node.args[0].value)
        # Some adapters declare their widgets from a literal dictionary.
        if isinstance(node, ast.For) and isinstance(node.iter, ast.Call):
            function = node.iter.func
            if isinstance(function, ast.Attribute) and function.attr == "items" and isinstance(function.value, ast.Dict):
                widgets.update(k.value for k in function.value.keys if isinstance(k, ast.Constant))
    return widgets


def require(condition, message):
    if not condition:
        raise ValueError(message)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", type=Path, help="JSON from databricks bundle schema")
    parser.add_argument("--allow-job-runs", action="store_true",
                        help="Validate a deliberately armed release with selected job limits set to 1; does not change settings or execute jobs")
    args = parser.parse_args()
    root = load(ROOT / "databricks.yml")
    files = [ROOT / "databricks.yml"]
    for pattern in root["include"]:
        matched = sorted(ROOT.glob(pattern))
        require(matched, f"Empty include: {pattern}")
        files.extend(matched)
    documents = [(path, load(path)) for path in files]
    combined = {}
    for path, document in documents:
        combined = merge(combined, document)
    if args.schema:
        import jsonschema
        import regex
        schema = json.loads(args.schema.read_text(encoding="utf-8-sig"))
        # The CLI uses Unicode property classes (\p{L}) in its schema patterns.
        # Python's standard re engine does not implement these classes.
        def unicode_pattern(validator, pattern, instance, schema):
            if isinstance(instance, str) and not regex.search(pattern, instance):
                yield jsonschema.ValidationError(f"{instance!r} does not match {pattern!r}")
        validator_type = jsonschema.validators.extend(
            jsonschema.Draft202012Validator, {"pattern": unicode_pattern}
        )
        validator = validator_type(schema)
        for path, document in documents:
            errors = sorted(validator.iter_errors(document), key=lambda e: str(e.path))
            if errors:
                error = errors[0]
                # Show concrete nested errors when a schema union fails.
                leaf = error
                while leaf.context:
                    leaf = leaf.context[0]
                raise ValueError(f"Schema: {path.name}: {list(leaf.absolute_path)}: {leaf.message}")
    variables = combined["variables"]
    for path, document in documents:
        for variable in re.findall(r"\$\{var\.([A-Za-z0-9_]+)\}", json.dumps(document)):
            require(variable in variables, f"{path.name}: undefined variable {variable}")
    require(set(combined["targets"]) == {"dev", "test", "prod"}, "Expected three isolated targets")
    require(combined["workspace"]["host"] == "https://adb-7405611654917779.19.azuredatabricks.net", "Wrong host")
    require(variables["workspace_id"]["default"] == "7405611654917779", "Wrong workspace ID")
    require(variables["warehouse_id"]["default"] == "88267ce6d68e6365", "Wrong confirmed warehouse")

    notebook_sources = {}
    sync_excludes = combined["sync"]["exclude"]

    def local_path(value, origin, synced=True):
        require("${" not in value, f"Unexpected dynamic source path: {value}")
        path = (origin.parent / value).resolve()
        require(path.is_relative_to(ROOT), f"Path outside repository: {value}")
        require(path.is_file(), f"Missing file: {value}")
        relative = path.relative_to(ROOT).as_posix()
        if synced:
            require(not any(fnmatch.fnmatchcase(relative, p) for p in sync_excludes), f"Referenced file excluded from sync: {relative}")
        return path

    for origin, document in documents:
        resource_sets = [document.get("resources", {})]
        resource_sets += [t.get("resources", {}) for t in document.get("targets", {}).values()]
        for resources in resource_sets:
            for pipeline in resources.get("pipelines", {}).values():
                if "continuous" in pipeline:
                    require(pipeline["continuous"] is False, "Default pipeline must be triggered")
                require(pipeline.get("development", False) is False, "Pipeline must not keep development compute warm")
                if "libraries" in pipeline:
                    require(len(pipeline["libraries"]) == 10, "Expected ten current pipeline notebooks")
                for library in pipeline.get("libraries", []):
                    path = local_path(library["notebook"]["path"], origin)
                    require("import dlt" in path.read_text(encoding="utf-8"), f"Non-pipeline notebook: {path.name}")
            for dashboard in resources.get("dashboards", {}).values():
                require(dashboard["embed_credentials"] is False, "Dashboard must use viewer identity")
                require(dashboard["dataset_catalog"] == "${var.catalog}", "Dashboard catalog not parameterized")
                path = local_path(dashboard["file_path"], origin, synced=False)
                source = path.read_text(encoding="utf-8")
                dashboard_document = json.loads(source)
                for dataset in dashboard_document.get("datasets", []):
                    sql = "".join(dataset.get("queryLines", []))
                    require(not re.search(r"'[a-f0-9]{8}-[a-f0-9-]{27}'\s+AS\s+pipeline_id", sql, re.I), f"Fixed pipeline ID: {path.name}")
                    require(not re.search(r"'(DEV|TEST|PROD)'\s+AS\s+environment", sql, re.I), f"Fixed environment label: {path.name}")
                require(not re.search(r"maven_(dev|test|prod)\.", source), f"Fixed dashboard catalog: {path.name}")
                require(not re.search(r"7405614729562253|7405608721539387", source), f"Old workspace ID: {path.name}")
            for job in resources.get("jobs", {}).values():
                if "max_concurrent_runs" in job:
                    allowed_limit = job["max_concurrent_runs"] == 0 or (
                        args.allow_job_runs and job["max_concurrent_runs"] == 1
                    )
                    require(allowed_limit, "Azure trial protection: all new job runs must be disabled (0)")
                if "queue" in job:
                    require(job["queue"].get("enabled") is False, "Paused jobs must not accumulate queued runs")
                if "schedule" in job:
                    require(job["schedule"]["pause_status"] == "PAUSED", "Schedule must remain paused")
                for task in job["tasks"]:
                    if "notebook_task" not in task:
                        continue
                    notebook = task["notebook_task"]
                    path = local_path(notebook["notebook_path"], origin)
                    source = path.read_text(encoding="utf-8")
                    require(source.startswith("# Databricks notebook source"), f"Missing notebook source header: {path}")
                    notebook_sources[task["task_key"]] = source
                    require(not re.search(r"/(00_|01_generate|03_generate)|/governance/|/bootstrap/", notebook["notebook_path"]), f"Manual script in job: {path}")
                    supplied = set(notebook.get("base_parameters", {}))
                    require(supplied <= declared_widgets(source), f"Unknown widgets in {path.name}: {supplied - declared_widgets(source)}")
                    if task["task_key"] == "extract_mongo":
                        parameters = notebook["base_parameters"]
                        require(parameters["run_mode"] == "extract_only" and parameters["overwrite_collections"] == "none" and parameters["append_collections"] == "none", "Mongo task could seed or overwrite")
                    if task["task_key"] == "drain_kafka":
                        require(notebook["base_parameters"]["trigger_mode"] == "available_now", "Kafka task must terminate")

    expected_service_principals = {
        "dev": "e231da3c-411f-4e1a-81e7-21eb07daddf2",
        "test": "c1abb3fe-0dd5-4cb1-a704-1e995184bb08",
        "prod": "2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8",
    }
    for target, settings in combined["targets"].items():
        effective = merge(combined.get("resources", {}), settings.get("resources", {}))
        # Target overrides can contain only permissions; check complete merged definitions.
        for pipeline in effective.get("pipelines", {}).values():
            require(pipeline.get("continuous") is False, f"{target}: pipeline must be triggered")
            require(pipeline.get("development", False) is False, f"{target}: pipeline must not keep development compute warm")
            require(len(pipeline.get("libraries", [])) == 10, f"{target}: expected ten current pipeline notebooks")
        require(settings["variables"]["catalog"] == f"maven_{target}", f"Wrong catalog in {target}")
        require(settings["workspace"]["root_path"].endswith("/${bundle.target}"), "Deployment path must isolate targets")
        require(settings.get("mode") != "development", "Development mode overrides zero-run protection in the pinned CLI")
        require(settings["presets"]["trigger_pause_status"] == "PAUSED", "Target triggers must default to paused")
        require(settings["presets"]["jobs_max_concurrent_runs"] == 0, "Target must default to zero job runs")
        require(settings["presets"]["pipelines_development"] is False, "Target must disable pipeline warm-keeping")
        require(settings["variables"]["runtime_sp"] == expected_service_principals[target], f"Wrong supplied service principal in {target}")
        require(settings["run_as"]["service_principal_name"] == "${var.runtime_sp}", "Missing runtime identity")
        if target == "prod":
            for name in ("secret_scope", "mongo_db", "topic_orders", "topic_inventory"):
                require("default" not in variables[name] and name not in settings["variables"], f"Unconfirmed {target} input silently defaulted: {name}")
        if target == "test":
            require(settings["variables"]["allow_shared_secret_scope"] == "YES", "Single-Key-Vault TEST opt-in must be explicit")
            for name, value in (("mongo_db", "maven_market_test"), ("topic_orders", "online-orders-test"), ("topic_inventory", "inventory-events-test")):
                require(settings["variables"][name] == value, f"Wrong isolated TEST source: {name}")
        for job_key, job in effective["jobs"].items():
            require(job["max_concurrent_runs"] == 0 or (args.allow_job_runs and job["max_concurrent_runs"] == 1), "Effective target must keep job starts disabled")
            require(job.get("queue", {}).get("enabled") is False, "Effective target must disable queueing")
            tasks = {t["task_key"]: t for t in job["tasks"]}
            require(len(tasks) == len(job["tasks"]), f"Duplicate tasks: {job_key}")
            graph = {key: {d["task_key"] for d in task.get("depends_on", [])} for key, task in tasks.items()}
            for key, dependencies in graph.items():
                require(dependencies <= tasks.keys(), f"Unknown dependencies: {target}/{job_key}/{key}")
            tuple(TopologicalSorter(graph).static_order())
            for key, task in tasks.items():
                if "run_job_task" in task:
                    reference = task["run_job_task"]["job_id"]
                    require(reference == "${resources.jobs.maven_job.id}" and "maven_job" in effective["jobs"], "Unknown child job")
                if "pipeline_task" in task:
                    require(task["pipeline_task"]["pipeline_id"] == "${resources.pipelines.maven_pipeline.id}" and "maven_pipeline" in effective["pipelines"], "Unknown pipeline")
                    require(task["pipeline_task"]["full_refresh"] is False, "Full refresh must be an explicit operator decision")
                for dependency in task.get("depends_on", []):
                    if "outcome" in dependency:
                        require("condition_task" in tasks[dependency["task_key"]], "Outcome requires a condition task")
                for producer, value in re.findall(r"\{\{tasks\.([\w]+)\.values\.([\w]+)\}\}", json.dumps(task)):
                    require(producer in tasks, f"Unknown task value producer {producer}")
                    require(re.search(r"taskValues\.set\(key=[\"']" + re.escape(value) + r"[\"']", notebook_sources.get(producer, "")), f"Missing task value: {producer}.{value}")
        print(f"PASS {target}: {len(effective['pipelines'])} pipeline, {len(effective['jobs'])} jobs, {len(effective['dashboards'])} dashboards")
    python_files = list(ROOT.rglob("*.py"))
    for path in python_files:
        if not any(part in (".git", ".venv", ".databricks") for part in path.parts):
            ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for path in (ROOT / ".github" / "workflows").glob("*.yml"):
        require(not re.search(r"bundle\s+(deploy|run|destroy)\b", path.read_text()), "CI must not deploy or run workspace resources")
    print(f"PASS source paths, sync rules, widgets, task DAGs/values, target isolation, paused schedules and {len(python_files)} Python files")
    print("PASS official CLI JSON schema" if args.schema else "NOTE official CLI schema not supplied")


if __name__ == "__main__":
    main()
