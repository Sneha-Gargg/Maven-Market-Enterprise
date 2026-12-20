"""Verify supplied source hashes and bind dashboard copies; standard library only."""
import hashlib
import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KEYS = ("commercial_performance", "customers_products", "real_time_orders", "regional_manager",
        "data_quality", "platform_operations", "governance_security", "cost_monitoring")
REGIONAL_GOLD_TABLES = re.compile(
    r"\$\{var\.catalog\}\.gold\.(dim_(?:customer|product|store)|"
    r"fact_(?:inventory_events|online_orders|returns|sales))\b"
)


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


def add_live_page(dashboard):
    dataset = "approved_live_kafka"
    columns = {
        "feed": "Feed",
        "minute_utc": "Event minute (UTC)",
        "record_count": "Records",
        "gross_order_value": "Gross order value",
        "quantity_delta": "Inventory change",
        "published_at": "Approved at",
        "latest_event_to_dashboard_seconds": "Event lag at approval (seconds)",
    }
    dashboard["datasets"].append({
        "name": dataset, "displayName": "Approved Live Kafka",
        "queryLines": [f"SELECT {', '.join(columns)}\n",
                       "FROM ${var.catalog}.gold.live_kafka_approved\n",
                       "ORDER BY minute_utc DESC, feed LIMIT 200"],
    })
    dashboard["pages"].append({
        "name": "approved_live_kafka_page", "displayName": "Live Kafka (Approved)",
        "layout": [{
            "position": {"x": 0, "y": 0, "width": 6, "height": 10},
            "widget": {
                "name": "approved_live_kafka_table",
                "queries": [{"name": "main_query", "query": {
                    "datasetName": dataset, "disaggregated": True,
                    "fields": [{"name": key, "expression": f"`{key}`"} for key in columns],
                }}],
                "spec": {
                    "version": 2, "widgetType": "table", "rowsPerPage": 15,
                    "frame": {"showTitle": True, "title": {"value": "Approved live Kafka results", "fields": []}},
                    "encodings": {"columns": [{"fieldName": k, "displayName": v} for k, v in columns.items()]},
                    "data": {"queryName": "main_query"},
                },
            },
        }],
    })


def main():
    manifest = json.loads((ROOT / "resources/source_manifest.json").read_text(encoding="utf-8"))
    for name, digest in manifest["files"].items():
        assert hashlib.sha256((ROOT / name).read_bytes()).hexdigest() == digest, f"Supplied source changed: {name}"
    unit = json.loads((ROOT / "resources/unit_test_evidence.json").read_text(encoding="utf-8"))
    manifest_digest = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    assert unit["status"] == "SUCCESS" and unit["source_manifest_sha256"] == manifest_digest, "Unit evidence belongs to a different source version"
    sources = sorted((ROOT / "dashboard").glob("*.lvdash.json"))
    assert len(sources) == len(KEYS) == 8
    settings = json.loads((ROOT / "resources/dashboard_settings.json").read_text(encoding="utf-8"))
    dashboard_overrides = settings["targets"] = {}
    for key, source in zip(KEYS, sources):
        dashboard = bind(json.loads(source.read_text(encoding="utf-8-sig")))
        serialized = json.dumps(dashboard, ensure_ascii=False)
        settings["resources"]["dashboards"][key]["serialized_dashboard"] = serialized
        if key == "real_time_orders":
            add_live_page(dashboard)
            dashboard_overrides["dev"] = {"resources": {"dashboards": {
                key: {"serialized_dashboard": json.dumps(dashboard, ensure_ascii=False)},
            }}}
        if key == "regional_manager":
            dashboard_overrides["test"] = {"resources": {"dashboards": {key: {
                "serialized_dashboard": REGIONAL_GOLD_TABLES.sub(
                    lambda match: "${var.catalog}.gold.v_regional_" + match[1], serialized
                ),
                "permissions": [{"group_name": "maven_region_south_west", "level": "CAN_READ"}],
            }}}}
    output = ROOT / "resources/dashboards.yml"
    output.parent.mkdir(parents=True, exist_ok=True)
    # JSON is valid YAML; no bundle-only Python dependencies are needed.
    output.write_text(json.dumps(settings, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"PASS: {len(manifest['files'])} supplied files unchanged; eight dashboard definitions prepared")


if __name__ == "__main__":
    main()
