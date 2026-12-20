"""Verify supplied source hashes and bind dashboard copies; standard library only."""
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KEYS = ("commercial_performance", "customers_products", "real_time_orders", "regional_manager",
        "data_quality", "platform_operations", "governance_security", "cost_monitoring")


def bind(value):
    if isinstance(value, dict):
        return {k: bind(v) for k, v in value.items()}
    if isinstance(value, list):
        return [bind(v) for v in value]
    if isinstance(value, str):
        value = re.sub(r"\bmaven_dev\b", "${var.catalog}", value)
        for old in ("7405608721539387", "7405614729562253"):
            value = value.replace(old, "${var.workspace_id}")
        return value.replace("94941b4c-8797-479c-a497-1af527b55543", "${resources.pipelines.maven_medallion.id}").replace("'DEV' AS environment", "'${var.environment_label}' AS environment")
    return value


def main():
    manifest = json.loads((ROOT / "resources/source_manifest.json").read_text(encoding="utf-8"))
    for name, digest in manifest["files"].items():
        assert hashlib.sha256((ROOT / name).read_bytes()).hexdigest() == digest, f"Supplied source changed: {name}"
    unit = json.loads((ROOT / "resources/data/unit_test_evidence.json").read_text(encoding="utf-8"))
    manifest_digest = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    assert unit["status"] == "SUCCESS" and unit["source_manifest_sha256"] == manifest_digest, "Unit evidence belongs to a different source version"
    sources = sorted((ROOT / "dashboard").glob("*.lvdash.json"))
    assert len(sources) == len(KEYS) == 8
    settings = json.loads((ROOT / "resources/dashboard_settings.json").read_text(encoding="utf-8"))
    for key, source in zip(KEYS, sources):
        settings["resources"]["dashboards"][key]["serialized_dashboard"] = json.dumps(bind(json.loads(source.read_text(encoding="utf-8-sig"))), ensure_ascii=False)
    output = ROOT / "resources/.generated/dashboard-resources.yml"
    output.parent.mkdir(parents=True, exist_ok=True)
    # JSON is valid YAML; no bundle-only Python dependencies are needed.
    output.write_text(json.dumps(settings, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"PASS: {len(manifest['files'])} supplied files unchanged; eight dashboard definitions prepared")


if __name__ == "__main__":
    main()
