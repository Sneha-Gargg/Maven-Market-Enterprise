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
    "dashboard/01_Commercial_Performance.lvdash.json": "b25e865c920a4fe48f581195a681e3133663dec60dc4c597d8c5b63104c8294a",
    "dashboard/02_Customers_and_Products.lvdash.json": "0edf2d4ac20ebe484ce56b6d5f3ed4a60e069c57bbb1da2edc235ac48431503a",
    "dashboard/03_Real_Time_Orders.lvdash.json": "ec955e2ae0d07b759a71f8bbf14bc09539e775177c41e3ca4e9359206def8263",
    "dashboard/05_Data_Quality.lvdash.json": "9ae54a3afae1aef6535bc1e465b59ea53a7f1358a61410a8d2ae6dc88b08d4c0",
    "dashboard/06_Platform_Operations.lvdash.json": "1e62936b878e53e15062ccf599ed749045026fceea95a6c689f4eecdda841117",
    "dashboard/08_Maven_Cost_Monitoring.lvdash.json": "0d0f0c8bc14d1025dce179d02579d7d6b65a6aec917aedef8ce3329310293989",
    "governance/01_UC_Governance_Admin_Setup.py": "59e6c3f07b19467ee5cfc2754f17e79b5715a2c129fc12fcc505d98e11d772dc",
    "governance/02_UC_Governance_Examiner_Persona_Demo.py": "dfef7fc589fb8550dee86353e86b5a80488789d0079cfaf4032ba3f47a98ece2",
    "src/gold/01_gold_dimensions.ipynb": "6472567c18f7e2be3401cc418563895f35f9ef8cf1551335841dad81e2c48b2e",
    "src/gold/02_gold_facts.ipynb": "b71abad80eac28d609d62edaad8226bd9e14a176e9db0eb9a1d3fc5a99e3b540",
    "src/gold/03_gold_aggregates.ipynb": "df0f712d6beeb01af7bfcb726ae5c4ee42e4879c24ff36b6bc074ef1af01e596",
    "src/gold/05_gold_innovation.ipynb": "3eb4263a8de1e80a5c6e0bf613f4d7666795936d0ea3679f2d241e2829e4ca77",
    "src/setup/bootstrap/00-bootstrap-manual run.ipynb": "4f621f7b6697f0595517968375f0d2a814e74ed88fc62efe9b755f0c64373cab",
    "src/setup/seeding_scripts/00_drop_data_from_adls.ipynb": "e7255596f2d82815da4232b2f9a51029772d5b93dad350d27b720580e8edf36c",
    "src/setup/seeding_scripts/02_seed_and_extract_mongo.ipynb": "6f327d54b1dda7fdc4ab3e4c0e308bc28837515b3b5bd81f09e5e04e0f2b6693",
    "src/setup/seeding_scripts/03_generate_kafka_events.ipynb": "13cb18e1fac785ffa84945d20e16d4d2917fd45dc7e7dacafe5fc264f8c15876",
    "src/setup/seeding_scripts/04_kafka_to_adls.ipynb": "7b4325e2d6d5af13422f93e3ef008a566659bf1198bb36d06b81a1eb5d994433",
    "src/silver/04_silver_streaming_json.ipynb": "b467afa54b69a4314f022f3a161f0999d6c2d396ea461bfab4fa48f023dffee0",
    "src/silver/transforms.py": "0137bbc2f3536501c2f05d375d34110b49c7b2d5c99c7f1bf4416e940f4791f6",
    "test/unit_test/run_tests.ipynb": "72ec8cc995b5e2ed4c63be65e5488e2570de99c07e17481a344c41810ff2fcd2",
    "test/unit_test/silver/test_facts_and_streaming.py": "18b809ec54d9428b0cd20e6bf37531f0a41fba201c13be05d03edecd51a3681a",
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
QUALITY_ALERT_BINDINGS = {
    "https://adb-7405611654917779.19.azuredatabricks.net": "${workspace.host}",
    "7405611654917779": "${var.workspace_id}",
    "1601660400749382": "${resources.alerts.maven_data_quality.id}",
    "1601660400749383": "${resources.alerts.maven_quarantine_review.id}",
    "1601660400749393": "${resources.alerts.maven_dashboard_freshness.id}",
}
LIVE_KAFKA_BINDINGS = {
    "https://adb-7405611654917779.19.azuredatabricks.net": "${workspace.host}",
    "7405611654917779": "${var.workspace_id}",
    "580092426108365": "${resources.jobs.maven_live_streaming.id}",
}
MONITORING_BINDINGS = {
    "https://adb-7405611654917779.19.azuredatabricks.net": "${workspace.host}",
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
    dashboard_bindings = {"cost_monitoring": COST_BINDINGS, "data_quality": QUALITY_ALERT_BINDINGS}
    for number, key in enumerate(KEYS, 1):
        source = sources[number]
        dashboard = json.loads(source.read_text(encoding="utf-8-sig"))
        if key == "real_time_orders":
            # The independent Kafka pipeline publishes this dataset in DEV.
            kafka_dataset = next(d for d in dashboard["datasets"] if d["name"] == "approved_live_kafka")
            kafka_page = next(p for p in dashboard["pages"] if p["name"] == "approved_live_kafka_page")
            dashboard["datasets"].remove(kafka_dataset)
            dashboard["pages"].remove(kafka_page)
        if key == "platform_operations":
            dev[key] = {"serialized_dashboard": json.dumps(
                bind_monitoring_dashboard(dashboard, live_kafka=True), ensure_ascii=False
            )}
            dashboard = bind_monitoring_dashboard(dashboard, live_kafka=False)
        else:
            dashboard = bind(dashboard, dashboard_bindings.get(key))
        serialized = json.dumps(dashboard, ensure_ascii=False)
        if key in ("commercial_performance", "customers_products", "real_time_orders"):
            # The workspace Git copy opens directly in DEV. The bundle uses
            # each target's Gold surfaces, with the approved override below.
            serialized = APPROVED_GOLD_SOURCE.sub(r"\1\2", serialized)
        if key in ("commercial_performance", "customers_products", "real_time_orders", "regional_manager"):
            # TEST and PROD can switch after their first approved snapshot exists.
            viewer_resource = settings["resources"]["dashboards"][key]
            viewer_resource["serialized_dashboard"] = GOLD_SOURCE.sub(
                lambda match: approved_source(match, "${var.dashboard_gold_prefix}"), serialized
            )
            if key != "regional_manager":
                viewer_resource["permissions"] = "${var.business_dashboard_viewers}"
            approved = json.loads(GOLD_SOURCE.sub(approved_source, serialized))
            if key == "real_time_orders":
                approved["datasets"].append(bind(kafka_dataset))
                approved["pages"].insert(-1, bind(kafka_page, LIVE_KAFKA_BINDINGS))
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
