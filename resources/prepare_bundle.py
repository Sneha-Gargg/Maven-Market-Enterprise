"""Verify supplied source hashes and bind dashboard copies; standard library only."""
import hashlib
import json
import re
from pathlib import Path

from master_release import COLUMNS

ROOT = Path(__file__).resolve().parents[1]
KEYS = ("commercial_performance", "customers_products", "real_time_orders", "regional_manager",
        "data_quality", "platform_operations", "governance_security", "cost_monitoring")
# Pin reviewed changes separately from the original archive and unit evidence.
REVIEWED_HASHES = {
    "dashboard/01_Commercial_Performance.lvdash.json": "81f9ffa65f15b74519811d6a1ae82ebf014b4736cc5accaf0a854f1b800334f5",
    "dashboard/05_Data_Quality.lvdash.json": "f591188999af9b3218ff28b4db987ecf7be2bb21ecb36b4e2c35b680c7630cec",
    "dashboard/06_Platform_Operations.lvdash.json": "f7c9e8c4997d5649b92e876b18a62edf1cc9443fd5ca8ec466eccf59ff42eafa",
    "dashboard/08_Maven_Cost_Monitoring.lvdash.json": "32445ea4f7c39947c53b6c9c65be5d912147051ec8302b9bc613863aa34c769d",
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
APPROVED_GOLD_SOURCE = re.compile(r"(\$\{var\.catalog\}\.gold\.)v_approved_([a-zA-Z_0-9]+)\b")
# The checked-in export opens in DEV. Bind its workspace, resources, and alerts
# to the selected target when producing the bundle's dashboard definition.
COST_BINDINGS = {
    "https://adb-7405611654917779.19.azuredatabricks.net": "${workspace.host}",
    "7405611654917779": "${var.workspace_id}",
    "88267ce6d68e6365": "${var.warehouse_id}",
    "186323462572210": "${resources.jobs.maven_refresh.id}",
    "8495d97b-046e-4893-a7b5-c451b7b46fe4": "${resources.pipelines.maven_medallion.id}",
    "1601660400749388": "${resources.alerts.maven_daily_cost_budget.id}",
    "1601660400749394": "${resources.alerts.maven_runtime_failure.id}",
    "1601660400749393": "${resources.alerts.maven_dashboard_freshness.id}",
    "1601660400749385": "${resources.alerts.maven_stream_freshness.id}",
    "'maven_market' AS project_tag": "'${var.project}' AS project_tag",
    "'dev' AS target_environment": "'${bundle.target}' AS target_environment",
    "maven_dev.ops.event_log_maven_medallion_pipeline": "${var.catalog}.ops.${var.pipeline_event_log_name}",
    "900 AS freshness_slo_seconds": "${var.dashboard_freshness_seconds} AS freshness_slo_seconds",
    "300 AS streaming_slo_seconds": "${var.stream_freshness_seconds} AS streaming_slo_seconds",
    "5 AS budget_usd": "${var.daily_cost_budget_usd} AS budget_usd",
}
MONITORING_BINDINGS = {
    "7405611654917779": "${var.workspace_id}",
    "'maven_market' AS project_tag": "'${var.project}' AS project_tag",
    "CAST(NULL AS STRING) AS monitoring_environment": "'${bundle.target}' AS monitoring_environment",
    "maven_dev.ops.event_log_maven_medallion_pipeline": "${var.catalog}.ops.${var.pipeline_event_log_name}",
}
MONITORING_EVENT_SOURCES = re.compile(
    r"(-- Begin monitoring event sources\n)(.*?)(\n  -- End monitoring event sources)", re.DOTALL
)


def approved_source(match, prefix="v_approved_"):
    name = match[1]
    if name not in COLUMNS:
        raise ValueError(f"Add a governed reporting projection before publishing {name}")
    return "${var.catalog}.gold." + prefix + name


def bind(value, replacements=None):
    if isinstance(value, dict):
        return {k: bind(v, replacements) for k, v in value.items()}
    if isinstance(value, list):
        return [bind(v, replacements) for v in value]
    if isinstance(value, str):
        if replacements:
            for old, new in replacements.items():
                value = value.replace(old, new)
        value = re.sub(r"\bmaven_dev\b", "${var.catalog}", value)
        for old in ("7405608721539387", "7405614729562253"):
            value = value.replace(old, "${var.workspace_id}")
        return value.replace("94941b4c-8797-479c-a497-1af527b55543", "${resources.pipelines.maven_medallion.id}").replace("'DEV' AS environment", "'${var.environment_label}' AS environment")
    return value


def bind_monitoring_dashboard(dashboard, *, live_kafka):
    """The workspace export spans Maven environments; each bundle sees its own logs."""
    bound = bind(dashboard, MONITORING_BINDINGS)

    def target_event_sources(match):
        branches = match[2].split("\n  UNION ALL\n")
        if len(branches) != 4 or "${var.pipeline_event_log_name}" not in branches[0]:
            raise ValueError("Unexpected event log sources in the monitoring dashboard")
        sources = branches[:2] if live_kafka else branches[:1]
        return match[1] + "\n  UNION ALL\n".join(sources) + match[3]

    for dataset in bound["datasets"]:
        if "queryLines" in dataset:
            sql = "".join(dataset["queryLines"])
            dataset["queryLines"] = MONITORING_EVENT_SOURCES.sub(target_event_sources, sql).splitlines(keepends=True)
    return bound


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


def business_viewer_dashboard(dashboard, key):
    """Keep viewer dashboards within approved Gold. Operations has its own dashboards."""
    if key == "customers_products":
        staff_pages = {"data_quality", "ops_monitoring", "cost_ops"}
        staff_datasets = {"d6_reconciliation", "d6_quarantine", "d7_job_runs", "d7_pipeline_updates", "d8_cost"}
    else:
        staff_pages = {"stream_health"}
        staff_datasets = {"d3_stream_health", "d3_stream_quarantine", "d3_recon"}
    return {
        **dashboard,
        "datasets": [dataset for dataset in dashboard["datasets"] if dataset["name"] not in staff_datasets],
        "pages": [
            {**page, "layout": [
                entry for entry in page["layout"]
                if not any(query["query"].get("datasetName") in staff_datasets
                           for query in entry["widget"].get("queries", []))
            ]}
            for page in dashboard["pages"] if page["name"] not in staff_pages
        ],
    }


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
        assert hashlib.sha256(content).hexdigest() == REVIEWED_HASHES.get(name, digest), f"Source changed: {path.name}"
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
        if key == "platform_operations":
            dev[key] = {"serialized_dashboard": json.dumps(
                bind_monitoring_dashboard(dashboard, live_kafka=True), ensure_ascii=False
            )}
            dashboard = bind_monitoring_dashboard(dashboard, live_kafka=False)
        else:
            dashboard = bind(dashboard, COST_BINDINGS if key == "cost_monitoring" else None)
        serialized = json.dumps(dashboard, ensure_ascii=False)
        if key == "commercial_performance":
            # The workspace Git copy opens directly in DEV. The bundle uses
            # each target's Gold surfaces, with the approved override below.
            serialized = APPROVED_GOLD_SOURCE.sub(r"\1\2", serialized)
        if key in ("commercial_performance", "customers_products", "real_time_orders", "regional_manager"):
            # TEST and PROD can switch after their first approved snapshot exists.
            viewer_source = (json.dumps(business_viewer_dashboard(dashboard, key), ensure_ascii=False)
                             if key in ("customers_products", "real_time_orders") else serialized)
            viewer_resource = settings["resources"]["dashboards"][key]
            viewer_resource["serialized_dashboard"] = GOLD_SOURCE.sub(
                lambda match: approved_source(match, "${var.dashboard_gold_prefix}"), viewer_source
            )
            if key != "regional_manager":
                viewer_resource["permissions"] = "${var.business_dashboard_viewers}"
            approved = json.loads(GOLD_SOURCE.sub(approved_source, serialized))
            if key == "real_time_orders":
                add_live_page(approved)  # independently gated five-minute workflow
            dev[key] = {"serialized_dashboard": json.dumps(approved, ensure_ascii=False)}
        else:
            settings["resources"]["dashboards"][key]["serialized_dashboard"] = serialized
        if key == "regional_manager":
            dashboard_overrides["prod"] = {"resources": {"dashboards": {key: {
                "permissions": "${var.business_dashboard_viewers}",
            }}}}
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
