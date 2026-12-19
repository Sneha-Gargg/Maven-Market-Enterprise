"""Check paused bundle configuration offline; never deploy or start compute."""
import argparse
import ast
import copy
import json
from graphlib import TopologicalSorter
from pathlib import Path

import yaml
from prepare_bundle import ROOT, prepare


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
    root = yaml.load((ROOT / "databricks.yml").read_text(), Loader=UniqueKeys)
    paths = [ROOT / "databricks.yml"]
    for pattern in root["include"]:
        matches = sorted(ROOT.glob(pattern))
        require(matches, f"Empty include: {pattern}")
        paths.extend(matches)
    documents = [(path, yaml.load(path.read_text(), Loader=UniqueKeys)) for path in paths]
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
        require(presets["jobs_max_concurrent_runs"] == 0 and presets["trigger_pause_status"] == "PAUSED", "Target must stay paused")
        require(presets["pipelines_development"] is False, "Pipeline must stop after a triggered update")
        values = target["variables"]
        require(values["catalog"] == f"maven_{env}", "Catalog isolation")
        if env != "dev":
            require(values["mongo_db"] == f"maven_market_{env}", "MongoDB isolation")
            require(values["topic_orders"] == f"online-orders-{env}", "Order-topic isolation")
            require(values["topic_inventory"] == f"inventory-events-{env}", "Inventory-topic isolation")
        resources = merge(combined["resources"], target.get("resources", {}))
        require(set(resources) == {"jobs", "pipelines", "dashboards", "cluster_policies"}, "Storage/bootstrap resources must stay outside this bundle")
        require(len(resources["pipelines"]) == 1 and len(resources["dashboards"]) == 8, "Resource contract")
        for pipeline in resources["pipelines"].values():
            require(pipeline["continuous"] is False, "Continuous compute is disabled")
            require(len(pipeline["libraries"]) == 10, "Exactly ten medallion notebooks are pipeline libraries")
            for library in pipeline["libraries"]:
                path = (ROOT / "resources" / library["notebook"]["path"]).resolve()
                require(path.is_file() and path.suffix == ".ipynb", f"Missing native notebook: {path}")
                require("setup" not in path.parts and "ops" not in path.parts, "Pipeline must contain declarative definitions only")
        policy = resources["cluster_policies"]["maven_job_compute"]
        require(policy["max_clusters_per_user"] == 1 and policy["definition"]["num_workers"]["value"] == 0, "One-node Jobs policy")
        jobs = resources["jobs"]
        require(len(jobs) == (6 if env == "test" else 5), "TEST-only integration job")
        for key, job in jobs.items():
            require(job["max_concurrent_runs"] == 0 and job["queue"]["enabled"] is False, f"{key}: jobs must skip runs")
            require(0 < job["timeout_seconds"] <= 7200, f"{key}: finite job timeout")
            if "schedule" in job:
                require(job["schedule"]["pause_status"] == "PAUSED", f"{key}: unpaused schedule")
            tasks = {task["task_key"]: task for task in job["tasks"]}
            graph = {name: {d["task_key"] for d in task.get("depends_on", [])} for name, task in tasks.items()}
            require(all(deps <= tasks.keys() for deps in graph.values()), f"{key}: unknown task dependency")
            list(TopologicalSorter(graph).static_order())
            for task in tasks.values():
                require(task["timeout_seconds"] > 0 and task.get("max_retries") == 0, f"{key}: finite task/no automatic retries")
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
        if "maven_seed_sources" in jobs:
            tasks = {t["task_key"]: t for t in jobs["maven_seed_sources"]["tasks"]}
            require(tasks["produce_kafka"]["notebook_task"]["base_parameters"]["duration_sec"] == "15", "Kafka producer must be bounded")
        for key in ("maven_ingest_once", "maven_seed_sources"):
            drain = next(t for t in jobs[key]["tasks"] if t["task_key"] == "drain_kafka")
            require(drain["notebook_task"]["base_parameters"]["trigger_mode"] == "available_now", "Kafka drain must terminate")
        for dash in resources["dashboards"].values():
            require(dash["embed_credentials"] is False, "Dashboards use viewer credentials")
        print(f"PASS {env}: {len(jobs)} disabled jobs, 1 triggered pipeline, 1 bounded policy, 8 dashboard copies")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", type=Path, help="JSON produced by the pinned Databricks CLI bundle schema command")
    main(parser.parse_args().schema)
