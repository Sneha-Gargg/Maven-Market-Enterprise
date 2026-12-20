"""Verify supplied source hashes and bind dashboard copies; standard library only."""
import hashlib
import json
import re
from pathlib import Path

from master_release import COLUMNS

ROOT = Path(__file__).resolve().parents[1]
KEYS = ("commercial_performance", "customers_products", "real_time_orders", "regional_manager",
        "data_quality", "platform_operations", "governance_security", "cost_monitoring")
# 939a166 changed the storage and vault defaults in manual setup notebooks.
# Pin these separately so the original archive and its unit evidence stay intact.
SETUP_HASHES = {
    "src/setup/bootstrap/00-bootstrap-manual run.ipynb": "4f621f7b6697f0595517968375f0d2a814e74ed88fc62efe9b755f0c64373cab",
    "src/setup/seeding_scripts/02_seed_and_extract_mongo.ipynb": "00fd28df6489edb798179391b5d8a09fb1122a42cc2d30f3e663bf5b8367dcf7",
    "src/setup/seeding_scripts/03_generate_kafka_events.ipynb": "fa8be9c7f712d1fe76f6e4f6c4a31f4c6db4c22ec8292eee3240ee671cf10d2d",
    "src/setup/seeding_scripts/04_kafka_to_adls.ipynb": "8d7428f72ac5fcf68204a0f5f59deedf6116d70e4b06175b700f9c552365c18e",
}
REGIONAL_GOLD_TABLES = re.compile(
    r"\$\{var\.catalog\}\.gold\.(dim_(?:customer|product|store)|"
    r"fact_(?:inventory_events|online_orders|returns|sales))\b"
)
GOLD_SOURCE = re.compile(r"\$\{var\.catalog\}\.gold\.([a-zA-Z_0-9]+)\b")


def approved_source(match):
    name = match[1]
    if name not in COLUMNS:
        raise ValueError(f"Add a governed reporting projection before publishing {name}")
    return "${var.catalog}.gold.v_approved_" + name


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
    # Resolve the eight managed dashboards by number, even after a rename.
    # A new standalone dashboard must not shift any deployed dashboard IDs.
    sources = {}
    for name, digest in manifest["files"].items():
        # The archive README is replaced by the maintained project README.
        # Keep validating the immutable source archive fingerprint and all
        # shipped code/data files while allowing this documentation overlay.
        if name == "README.md":
            continue
        path = ROOT / name
        if name.startswith("dashboard/"):
            number = path.name.split("_", 1)[0]
            matches = list(path.parent.glob(f"{number}_*.lvdash.json"))
            assert len(matches) == 1, f"Expected one dashboard numbered {number}"
            path = sources[int(number)] = matches[0]
        content = path.read_bytes().replace(b"\r\n", b"\n")
        assert hashlib.sha256(content).hexdigest() == SETUP_HASHES.get(name, digest), f"Source changed: {path.name}"
    unit = json.loads((ROOT / "resources/unit_test_evidence.json").read_text(encoding="utf-8"))
    manifest_digest = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    assert unit["status"] == "SUCCESS" and unit["source_manifest_sha256"] == manifest_digest, "Unit evidence belongs to a different source version"
    assert len(sources) == len(KEYS) == 8
    settings = json.loads((ROOT / "resources/dashboard_settings.json").read_text(encoding="utf-8"))
    dashboard_overrides = settings["targets"] = {}
    dev = {}
    dashboard_overrides["dev"] = {"resources": {"dashboards": dev}}
    # Viewer credentials stay enabled so UC policies remain in effect. The
    # intended operations audience already has USE CATALOG, ops table access,
    # and warehouse CAN_USE; explicitly share this dashboard with that group.
    dev["data_quality"] = {
        "permissions": [{"group_name": "maven_engineers", "level": "CAN_READ"}]
    }
    for number, key in enumerate(KEYS, 1):
        source = sources[number]
        dashboard = json.loads(source.read_text(encoding="utf-8-sig"))
        if key == "data_quality":
            # Use the supplied R4 operational dashboard. Its incident detail
            # query is restricted to the Maven engineers group.
            dashboard = json.loads(
                (ROOT / "resources/data_quality_r4.json").read_text(encoding="utf-8-sig")
            )
        dashboard = bind(dashboard)
        serialized = json.dumps(dashboard, ensure_ascii=False)
        settings["resources"]["dashboards"][key]["serialized_dashboard"] = serialized
        # Route both SQL datasets and metric-view config.source through the
        # approved snapshot. Monitoring must still show rejected updates.
        if key in ("commercial_performance", "customers_products", "real_time_orders", "regional_manager"):
            approved = json.loads(GOLD_SOURCE.sub(approved_source, serialized))
            if key == "real_time_orders":
                add_live_page(approved)  # independently gated five-minute workflow
            dev[key] = {"serialized_dashboard": json.dumps(approved, ensure_ascii=False)}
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
    print(f"PASS: {len(manifest['files']) - 1} archived source hashes verified; eight dashboard definitions prepared")


if __name__ == "__main__":
    main()
