"""Verify untouched source files and generate environment-bound dashboard copies."""
import argparse
import hashlib
import json
import re
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]
OLD_WORKSPACES = ("7405608721539387", "7405614729562253")
CATALOGS = ("maven_dev", "maven_test", "maven_prod")
OLD_PIPELINE = "94941b4c-8797-479c-a497-1af527b55543"
PIPELINE_REF = "${resources.pipelines.maven_medallion.id}"
RESOURCE_KEYS = (
    "commercial_performance", "customers_products", "real_time_orders", "regional_manager",
    "data_quality", "platform_operations", "governance_security", "cost_monitoring",
)


def verify_sources():
    manifest = json.loads((ROOT / "dabs/source_manifest.json").read_text(encoding="utf-8"))
    for name, expected in manifest["files"].items():
        actual = hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
        if actual != expected:
            raise ValueError(f"Original ZIP source changed: {name}")
    return len(manifest["files"])


def bind(value, catalog, workspace_id):
    if isinstance(value, dict):
        return {key: bind(item, catalog, workspace_id) for key, item in value.items()}
    if isinstance(value, list):
        return [bind(item, catalog, workspace_id) for item in value]
    if isinstance(value, str):
        result = re.sub(r"\bmaven_dev\b", catalog, value)
        for previous in OLD_WORKSPACES:
            result = result.replace(previous, workspace_id)
        result = result.replace(OLD_PIPELINE, PIPELINE_REF)
        env = "${var.environment_label}" if catalog == "${var.catalog}" else catalog.removeprefix("maven_").upper()
        result = result.replace("'DEV' AS environment", "'" + env + "' AS environment")
        return result
    return value


def prepare(workspace_id="7405611654917779", check=False):
    if not re.fullmatch(r"[0-9]+", workspace_id):
        raise ValueError("workspace_id must be numeric")
    count = verify_sources()
    dashboards = sorted((ROOT / "dashboard").glob("*.lvdash.json"))
    if len(dashboards) != 8:
        raise ValueError("Expected the eight supplied dashboard exports")
    generated = ROOT / ".generated/dashboard-resources.yml"
    resources = yaml.safe_load((ROOT / "dabs/dashboard_settings.yml").read_text(encoding="utf-8"))
    for key, source in zip(RESOURCE_KEYS, dashboards):
        original = json.loads(source.read_text(encoding="utf-8-sig"))
        # Inline serialized_dashboard is a bundle configuration value, so DAB
        # resolves the actual pipeline resource ID during deployment. A literal
        # placeholder inside a file_path asset would not guarantee that binding.
        bound = bind(original, "${var.catalog}", "${var.workspace_id}")
        serialized = json.dumps(bound, ensure_ascii=False)
        resources["resources"]["dashboards"][key]["serialized_dashboard"] = serialized
    expected_yaml = yaml.safe_dump(resources, sort_keys=False, allow_unicode=True, width=120)
    if check:
        if yaml.safe_load(generated.read_text(encoding="utf-8")) != resources:
            raise ValueError("Stale generated dashboard resource bindings")
    else:
        generated.parent.mkdir(parents=True, exist_ok=True)
        generated.write_text(expected_yaml, encoding="utf-8")
    for catalog in CATALOGS:
        folder = ROOT / ".generated/dashboards" / catalog
        if not check:
            folder.mkdir(parents=True, exist_ok=True)
        for source in dashboards:
            original = json.loads(source.read_text(encoding="utf-8-sig"))
            expected = bind(original, catalog, workspace_id)
            target = folder / source.name
            if check:
                if json.loads(target.read_text(encoding="utf-8")) != expected:
                    raise ValueError(f"Stale generated dashboard: {target.relative_to(ROOT)}")
            else:
                target.write_text(json.dumps(expected, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Verified {count} unchanged ZIP files; {'checked' if check else 'prepared'} dashboard deployment copies and resource bindings.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-id", default="7405611654917779")
    parser.add_argument("--check", action="store_true", help="Verify existing generated copies without writing files")
    args = parser.parse_args()
    prepare(args.workspace_id, args.check)
