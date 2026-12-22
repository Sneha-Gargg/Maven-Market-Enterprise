"""Native AI/BI dashboard built from the same evidence as the medallion job."""

# Use the published event log, including updates where integration failed before
# the metrics notebook ran. A rule evaluation and a quarantined row differ.
LOG = "maven_dev.ops.event_log_maven_medallion_pipeline"
RULES = f"""
WITH events AS (
  SELECT origin.update_id AS update_id, timestamp AS observed_at,
         substring_index(e.dataset, '.', -1) AS dataset_name, e.name AS rule_name,
         e.passed_records AS passed, e.failed_records AS failed
  FROM {LOG}
  LATERAL VIEW explode(from_json(CAST(details:flow_progress.data_quality.expectations AS STRING),
    'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) x AS e
  WHERE event_type='flow_progress' AND origin.update_id IS NOT NULL
    AND timestamp >= date_sub(current_date(), 29)
), by_rule AS (
  SELECT update_id, dataset_name, rule_name, max(observed_at) AS event_ts,
         sum(passed) AS passed, sum(failed) AS failed
  FROM events WHERE passed IS NOT NULL AND failed IS NOT NULL
  GROUP BY update_id, dataset_name, rule_name
)
SELECT 'DEV' AS environment, *, to_date(event_ts) AS event_day,
       max(event_ts) OVER (PARTITION BY update_id) AS update_at,
       passed + failed AS evaluated,
       round(100.0 * passed / nullif(passed + failed, 0), 3) AS pass_pct,
       CASE dataset_name
         WHEN 'sales_transactions' THEN 'bronze.csv_transactions'
         WHEN 'order_events' THEN 'bronze.unified_order_events'
         WHEN 'v_silver_customers_stream' THEN 'bronze.mongo_customers'
         WHEN 'v_silver_inventory_stream' THEN 'bronze.kafka_inventory_events'
         WHEN 'products' THEN 'bronze.mongo_products'
         WHEN 'quarantine_bad_records' THEN 'silver.quarantine_bad_records'
         ELSE concat('bronze.csv_', dataset_name) END AS source_table,
       CASE rule_name
         WHEN 'quarantine_has_required_metadata' THEN 'Critical'
         WHEN 'stock_not_after_txn' THEN 'Warning'
         ELSE 'Drop' END AS severity
FROM by_rule
"""
# Keep the collector's quarantine_id definition. Raw payloads, record keys and
# file paths never leave the query, even in dashboard downloads.
QUARANTINE = """
SELECT 'DEV' AS environment, source_table, quarantined_at, to_date(quarantined_at) AS event_day,
       sha2(concat_ws('||', source_table, record_key, error_reason, coalesce(raw_payload, '')), 256) AS quarantine_id,
       error_reason, _batch_id AS batch_id
FROM maven_dev.silver.quarantine_bad_records
WHERE quarantined_at >= date_sub(current_date(), 29)
"""
REASONS = f"""
SELECT environment, event_day, source_table, quarantine_id, trim(reason) AS reason_code
FROM ({QUARANTINE}) q
LATERAL VIEW explode(array_distinct(split(error_reason, ';'))) x AS reason
WHERE trim(reason) <> ''
"""
RECON = """
SELECT 'DEV' AS environment, run_ts, to_date(run_ts) AS event_day,
       CASE metric
         WHEN 'pos_net_sales_bronze_to_gold' THEN 'POS net sales'
         WHEN 'pos_gross_sales_silver_to_gold' THEN 'POS gross sales'
         WHEN 'online_orders_header_vs_lines' THEN 'Online orders'
         WHEN 'gold_measure_consistency_fact_vs_agg_region' THEN 'Regional totals'
         ELSE metric END AS check_name,
       metric, source_value, gold_value, variance, explained, unexplained,
       CASE WHEN status = 'PASS' AND abs(unexplained) < 0.01 THEN 'Passed' ELSE 'Failed' END AS result
FROM maven_dev.ops.reconciliation_results
WHERE run_ts >= date_sub(current_date(), 29)
"""
LATEST = f"SELECT * FROM ({RECON}) r QUALIFY run_ts = max(run_ts) OVER ()"
OVERVIEW = f"""
WITH latest AS (
  SELECT max_by(origin.update_id, timestamp) AS uid,
         max_by(CAST(details:update_progress.state AS STRING), timestamp) AS pipeline_state,
         max(timestamp) AS update_ts
  FROM {LOG} WHERE event_type='update_progress' AND origin.update_id IS NOT NULL
), evaluations AS (
  SELECT coalesce(sum(evaluated), 0) AS checks, coalesce(sum(failed), 0) AS failures,
         round(100.0 * sum(passed) / nullif(sum(evaluated), 0), 3) AS pass_pct,
         sum(CASE WHEN severity='Critical' THEN failed ELSE 0 END) AS critical
  FROM ({RULES}) r JOIN latest ON r.update_id = latest.uid
), financial AS (
  SELECT max(run_ts) AS reconciled_at, count(*) AS comparisons,
         count(DISTINCT metric) AS unique_metrics, count_if(result='Failed') AS failed_checks
  FROM ({LATEST}) rc
), held AS (
  SELECT count(DISTINCT quarantine_id) AS quarantined FROM ({QUARANTINE}) q
)
SELECT 'DEV' AS environment, pipeline_state, update_ts, checks, failures, pass_pct,
       quarantined, comparisons, failed_checks, reconciled_at,
       CASE WHEN checks=0 THEN 'No evaluations'
            WHEN critical>0 THEN 'Critical failure'
            WHEN pass_pct<99 THEN 'Below 99%'
            ELSE 'On target' END AS rule_state,
       CASE WHEN comparisons=0 THEN 'No results'
            WHEN reconciled_at < update_ts THEN 'Previous run'
            WHEN comparisons<>4 OR unique_metrics<>4 THEN 'Incomplete'
            WHEN failed_checks>0 THEN 'Failed'
            ELSE 'Passed' END AS finance_state
FROM latest CROSS JOIN evaluations CROSS JOIN financial CROSS JOIN held
"""

BLUE, TEAL, ROSE, AMBER = "#285596", "#08796F", "#B93250", "#AD620C"
RATE = "ROUND(100.0 * SUM(passed) / NULLIF(SUM(evaluated), 0), 3)"


def tile(name, box, kind, encodings, title=None, dataset=None, fields=None,
         *, version=3, detail=False, order=None, **settings):
    spec = dict(version=version, widgetType=kind, encodings=encodings, **settings)
    widget = dict(name=name, spec=spec)
    if title:
        spec["frame"] = dict(showTitle=True, title=title)
    if dataset:
        query = dict(datasetName=dataset, disaggregated=detail,
                     fields=[dict(name=k, expression=v) for k, v in fields.items()])
        if order:
            query["orders"] = [dict(direction="DESC", expression=fields[order])]
        widget["queries"] = [dict(name="main_query", query=query)]
        spec["data"] = dict(queryName="main_query")
    return dict(widget=widget, position=dict(zip(("x", "y", "width", "height"), box)))


def heading(name, title, description):
    return tile(name, (0, 0, 6, 2), "text",
                {"text": {"lines": ["## " + title, description], "fields": []}}, version=1)


def card(name, x, y, title, dataset, expression, color=BLUE, *, width=2):
    style = [{"condition": {"operator": ">=", "value": 0}, "fontColor": color}]
    if color == ROSE:
        style = [{"condition": {"operator": ">", "value": 0}, "fontColor": ROSE},
                 {"condition": {"operator": "=", "value": 0}, "fontColor": TEAL}]
    return tile(name, (x, y, width, 2), "counter",
                {"value": {"fieldName": "amount", "rowNumber": 0, "style": {"rules": style}}},
                title, dataset, {"amount": expression}, version=2)


def chart(name, box, title, dataset, dimension, measure, color=BLUE, *, kind="bar", horizontal=False):
    fields = {dimension: dimension, "amount": measure}
    value = {"fieldName": "amount", "scale": {"type": "quantitative"}}
    category = {"fieldName": dimension, "scale": {"type": "categorical"}}
    if kind == "pie":
        return tile(name, box, kind, {"angle": value, "color": category}, title, dataset, fields)
    for axis in (value, category):
        axis["axis"] = {"hideTitle": True}
    if horizontal:
        category["scale"].update(sort={"by": "x-reversed"},
                                 categorySize={"type": "number-of-categories", "number": 10})
    elif dimension in ("event_day", "update_at", "run_ts"):
        category["scale"] = {"type": "temporal"}
    encodings = {"x": value, "y": category} if horizontal else {"x": category, "y": value}
    if kind == "bar":
        encodings["label"] = {"show": True}
    return tile(name, box, kind, encodings, title, dataset, fields, mark={"colors": [color]})


def table(name, y, h, title, dataset, columns, order=None):
    return tile(name, (0, y, 6, h), "table",
                {"columns": [dict(fieldName=k, displayName=v) for k, v in columns.items()]},
                title, dataset, {k: k for k in columns}, version=2,
                rowsPerPage=10, detail=True, order=order)


def selector(field, label, datasets, index):
    item = tile("filter_" + field, (index % 3 * 2, index // 3 * 2, 2, 2),
                "filter-date-range-picker" if field == "event_day" else "filter-multi-select",
                {"fields": []}, label, version=2)
    widget = item["widget"]
    widget["queries"] = []
    for dataset in datasets:
        key = field + "_" + dataset
        query = dict(datasetName=dataset, fields=[dict(name=field, expression=field)], disaggregated=False)
        widget["queries"].append(dict(name=key, query=query))
        widget["spec"]["encodings"]["fields"].append(dict(fieldName=field, queryName=key))
    return item


def page(name, title, *tiles):
    return dict(name=name, displayName=title, pageType="PAGE_TYPE_CANVAS", layout=list(tiles))

def build_data_quality_dashboard(ui_settings):
    queries = {
        "overview": OVERVIEW, "rules": RULES, "quarantine": QUARANTINE,
        "reasons": REASONS, "reconciliation": RECON, "latest_finance": LATEST,
    }
    datasets = [dict(name=name, displayName=name.replace("_", " ").title(),
                     queryLines=sql.strip().splitlines(keepends=True)) for name, sql in queries.items()]
    theme = ui_settings["theme"]
    theme["canvasBackgroundColor"]["light"] = "#F1F5FA"
    theme["widgetBorderColor"]["light"] = "#D5E0ED"
    theme["visualizationColors"] = [BLUE, TEAL, AMBER, ROSE, "#735CA9", "#438BA7"]
    theme["visualizationColorMappings"].extend([
        dict(value="Critical", color=ROSE), dict(value="Warning", color=AMBER),
        dict(value="Drop", color=BLUE),
    ])
    pages = [
        page("quality_overview", "Overview",
             heading("overview_intro", "Data quality overview",
                     "Start with the latest update and financial run. Explore the last 30 days in the charts and detail tabs. Filters apply to history only."),
             card("checked_now", 0, 2, "Evaluations · latest update", "overview", "MAX(checks)"),
             card("rate_now", 2, 2, "Pass rate (%) · target 99", "overview", "MAX(pass_pct)", TEAL),
             card("failed_now", 4, 2, "Failed evaluations", "overview", "MAX(failures)", ROSE),
             card("financial_run", 0, 4, "Financial checks · latest run", "overview", "MAX(comparisons)"),
             card("financial_failures", 2, 4, "Failed financial checks", "overview", "MAX(failed_checks)", ROSE),
             card("held_now", 4, 4, "Distinct quarantines · 30 days", "overview", "MAX(quarantined)", AMBER),
             table("evidence", 6, 3, "Latest evidence", "overview",
                   dict(environment="Environment", pipeline_state="Pipeline", update_ts="Last change",
                        rule_state="Expectations", finance_state="Reconciliation", reconciled_at="Last check")),
             chart("history_failures", (0, 9, 3, 5), "Failed evaluations by update", "rules",
                   "update_at", "SUM(failed)", ROSE),
             chart("affected_sources", (3, 9, 3, 5), "Quarantined records by source", "quarantine",
                   "source_table", "COUNT(DISTINCT quarantine_id)", AMBER, horizontal=True),
             table("financial_summary", 14, 5, "Latest financial checks · tolerance below 0.01", "latest_finance",
                   dict(check_name="Comparison", result="Outcome", source_value="Source", gold_value="Compared",
                        explained="Explained", unexplained="Unexplained"))),
        page("maven_6", "Evaluation trends",
             heading("trend_intro", "Pipeline evaluations",
                     "Each rule checks individual rows. A row can contribute to several evaluations. The pass rate uses total passed divided by total checked."),
             card("passed_history", 0, 2, "Passed evaluations", "rules", "COALESCE(SUM(passed), 0)", TEAL),
             card("failed_history", 2, 2, "Failed evaluations", "rules", "COALESCE(SUM(failed), 0)", ROSE),
             card("rate_history", 4, 2, "Weighted pass rate (%)", "rules", RATE),
             chart("volume_trend", (0, 4, 3, 6), "Evaluation volume by update", "rules", "update_at", "SUM(evaluated)"),
             chart("pass_trend", (3, 4, 3, 6), "Pass rate by update (%)", "rules", "update_at", RATE, TEAL, kind="line"),
             chart("dataset_load", (0, 10, 4, 7), "Evaluations by dataset", "rules",
                   "dataset_name", "SUM(evaluated)", horizontal=True),
             chart("policy_mix", (4, 10, 2, 7), "Evaluations by action", "rules", "severity",
                   "SUM(evaluated)", kind="pie"),
             table("evaluation_detail", 17, 7, "Update history · newest first", "rules",
                   dict(event_ts="Observed", dataset_name="Dataset", rule_name="Rule", passed="Passed",
                        failed="Failed", evaluated="Checked", pass_pct="Pass (%)", update_id="Update ID"), "event_ts")),
        page("rule_health", "Rule health",
             heading("rules_intro", "Rule health and freshness",
                     "Critical rules stop the flow. Drop rules reject rows. Warnings retain rows. Use the severity and dataset filters to investigate failures."),
             card("tracked_rules", 0, 2, "Distinct rule names", "rules", "COUNT(DISTINCT rule_name)"),
             card("tracked_datasets", 2, 2, "Datasets checked", "rules", "COUNT(DISTINCT dataset_name)"),
             card("critical", 4, 2, "Critical failures", "rules",
                  "COALESCE(SUM(CASE WHEN severity = 'Critical' THEN failed ELSE 0 END), 0)", ROSE),
             chart("rules_ranked", (0, 4, 3, 7), "Failed evaluations by rule", "rules", "rule_name",
                   "SUM(failed)", ROSE, horizontal=True),
             chart("freshness", (3, 4, 3, 7), "Minutes since last evaluation", "rules", "dataset_name",
                   "TIMESTAMPDIFF(MINUTE, MAX(event_ts), CURRENT_TIMESTAMP())", BLUE, horizontal=True),
             table("rule_detail", 11, 8, "Rule results · largest failures first", "rules",
                   dict(rule_name="Rule", dataset_name="Dataset", severity="Action", evaluated="Checked",
                        passed="Passed", failed="Failed", pass_pct="Pass (%)", event_ts="Observed"), "failed")),
        page("quarantine_investigation", "Quarantine",
             heading("held_intro", "Quarantine investigation",
                     "Repeated records share a quarantine ID. A record can carry multiple reasons. The detail table omits payloads and customer keys."),
             card("held_count", 0, 2, "Distinct records", "quarantine", "COUNT(DISTINCT quarantine_id)", AMBER),
             card("raw_count", 2, 2, "Quarantine rows", "quarantine", "COUNT(*)"),
             card("held_sources", 4, 2, "Affected sources", "quarantine", "COUNT(DISTINCT source_table)"),
             chart("reason_rank", (0, 4, 4, 7), "Distinct records by reason", "reasons", "reason_code",
                   "COUNT(DISTINCT quarantine_id)", AMBER, horizontal=True),
             chart("held_mix", (4, 4, 2, 7), "Record share by source", "quarantine", "source_table",
                   "COUNT(DISTINCT quarantine_id)", kind="pie"),
             chart("held_day", (0, 11, 6, 5), "Distinct quarantines by day", "quarantine", "event_day",
                   "COUNT(DISTINCT quarantine_id)", AMBER),
             table("held_detail", 16, 8, "Quarantine register", "quarantine",
                   dict(quarantined_at="Observed", source_table="Source", error_reason="Reasons",
                        batch_id="Batch", quarantine_id="Quarantine ID"), "quarantined_at")),
        page("reconciliation_tracking", "Reconciliation",
             heading("finance_intro", "Financial reconciliation",
                     "Each run compares four measures. A check passes when the absolute unexplained difference is below 0.01. Positive and negative differences are counted separately."),
             card("runs", 0, 2, "Runs checked", "reconciliation", "COUNT(DISTINCT run_ts)"),
             card("recon_failures", 2, 2, "Failed comparisons", "reconciliation",
                  "COALESCE(SUM(CASE WHEN result='Failed' THEN 1 ELSE 0 END), 0)", ROSE),
             card("worst_gap", 4, 2, "Largest absolute gap", "reconciliation", "COALESCE(MAX(ABS(unexplained)), 0)", AMBER),
             chart("finance_trend", (0, 4, 3, 6), "Absolute unexplained amount by run", "reconciliation",
                   "run_ts", "SUM(ABS(unexplained))", ROSE, kind="line"),
             chart("gap_by_check", (3, 4, 3, 6), "Largest gap by comparison", "reconciliation",
                   "check_name", "MAX(ABS(unexplained))", AMBER, horizontal=True),
             table("financial_detail", 10, 8, "Run history · signed amounts", "reconciliation",
                   dict(run_ts="Run time", check_name="Comparison", result="Outcome", source_value="Source",
                        gold_value="Compared", variance="Difference", explained="Explained", unexplained="Unexplained"), "run_ts")),
    ]
    history = ["rules", "quarantine", "reasons", "reconciliation"]
    filters = [
        ("event_day", "Activity date", history), ("environment", "Environment", history),
        ("source_table", "Source", history[:3]), ("dataset_name", "Dataset", ["rules"]),
        ("rule_name", "Rule", ["rules"]), ("severity", "Severity", ["rules"]),
        ("check_name", "Financial check", ["reconciliation"]), ("result", "Outcome", ["reconciliation"]),
    ]
    pages.append(dict(name="global_filters", displayName="History filters", pageType="PAGE_TYPE_GLOBAL_FILTERS",
                      layout=[selector(*args, i) for i, args in enumerate(filters)]))
    return dict(datasets=datasets, pages=pages, uiSettings=ui_settings)
