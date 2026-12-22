"""Evaluate one master run and publish the business datasets in one Delta commit.

The publication task maintains the snapshot and binds the reporting views to
the existing Unity Catalog policy functions on the first approved release.
"""
from decimal import Decimal
import re
from uuid import UUID

# Only fields consumed by business dashboards. No source payloads, account
# numbers, customer names, contact data or raw quarantine records are copied.
COLUMNS = {
    "dim_customer": "customer_sk customer_id loyalty_tier",
    "dim_store": "store_sk store_type store_name store_city store_state sales_region",
    "dim_product": "product_sk product_id department product_category brand name",
    "fact_sales": "sales_region date_key store_sk customer_sk product_sk net_sales gross_profit quantity",
    "fact_returns": "sales_region date_key store_sk product_sk returned_qty returned_value return_reason",
    "fact_online_orders": "order_id event_ts store_sk customer_sk sales_region payment_method order_status "
                          "channel gross_order_value discount_amount net_order_value",
    "fact_online_order_lines": "order_id line_no date_key product_sk quantity line_gross",
    "fact_inventory_events": "event_id event_ts store_sk product_sk event_type sales_region quantity_delta",
    "bridge_order_promotions": "promo_code order_id",
    "agg_returns_rate_month": "sales_region department year_month units_sold net_sales returned_qty returned_value",
    "agg_top_products": "product_id name department net_sales gross_profit",
    "agg_top_stores": "store_id store_name store_type store_city sales_region net_sales gross_profit units_sold",
    "agg_customer_loyalty": "customer_id loyalty_tier country baskets customer_ltv total_units",
    "agg_customer_rfm_segments": "customer_id rfm_segment loyalty_tier country monetary_value last_purchase_date",
    "agg_product_affinity": "product_a_id product_a_name department_a product_b_id product_b_name department_b "
                            "pair_baskets support confidence_a_to_b lift",
    "agg_orders_per_minute": "minute_start sales_region payment_method order_count revenue_per_minute "
                             "active_customers latest_event_ts",
}

CUSTOMER_ROW_FILTERS = {
    "dim_customer": ("rls_dim_customer", ("country", "customer_sk")),
    "agg_customer_loyalty": ("rls_country", ("country",)),
    "agg_customer_rfm_segments": ("rls_country", ("country",)),
}


def environment(catalog):
    if catalog not in {"maven_dev", "maven_test", "maven_prod"}:
        raise ValueError("Unexpected catalog")
    return catalog.removeprefix("maven_")


def task_windows(run, *, require_live_sources=True):
    """Reject partial runs, upstream skips, and inverted or missing task times."""
    latest = {t["task_key"]: t for t in sorted(run["tasks"], key=lambda t: t.get("start_time", 0))}
    order = ["preflight", "unit_tests"]
    if require_live_sources:
        order += ["extract_mongodb", "drain_kafka"]
    order += ["medallion", "bootstrap_ops", "verify_gold_governance", "integration_tests", "collect_metrics"]
    windows = {}
    previous = int(run["start_time"])
    for key in order:
        task = latest.get(key, {})
        start, end = int(task.get("start_time", 0)), int(task.get("end_time", 0))
        if task.get("state", {}).get("result_state") != "SUCCESS" or not previous <= start < end:
            raise ValueError(f"Missing, failed or stale prerequisite: {key}")
        windows[key] = f"BETWEEN timestamp_millis({start}) AND timestamp_millis({end})"
        previous = end
    return windows


def gate_sql(catalog, pipeline_id, run, *, bootstrap=False):
    """Scope each input to its own successful task, including after a repair."""
    env = environment(catalog)
    pid = str(UUID(pipeline_id))
    windows = task_windows(run, require_live_sources=env == "dev" and not bootstrap)
    # The supplied collector discovers the first event log alphabetically.
    # With two pipelines that can be the Kafka log. Count the master log once,
    # separately from the collector's critical, quarantine and warning audits.
    return f"""
WITH latest AS (
  SELECT origin.update_id AS uid, CAST(details:update_progress.state AS STRING) AS state,
         timestamp AS update_ts
  FROM {catalog}.ops.event_log_maven_medallion_pipeline
  WHERE event_type='update_progress' AND origin.pipeline_id='{pid}'
  ORDER BY timestamp DESC, id DESC LIMIT 1
), events AS (
  SELECT e.passed_records AS passed, e.failed_records AS failed
  FROM {catalog}.ops.event_log_maven_medallion_pipeline
  LATERAL VIEW explode(from_json(CAST(details:flow_progress.data_quality.expectations AS STRING),
    'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) x AS e
  WHERE event_type='flow_progress' AND origin.pipeline_id='{pid}'
    AND origin.update_id=(SELECT uid FROM latest) AND timestamp {windows['medallion']}
), pipeline AS (
  SELECT sum(passed+failed) AS n, sum(passed) AS ok,
         count_if(passed IS NULL OR failed IS NULL OR passed<0 OR failed<0) AS invalid
  FROM events
), current_rules AS (
  SELECT * FROM {catalog}.ops.dq_rule_results
  WHERE env='{env}' AND event_ts {windows['collect_metrics']}
), raw_metrics AS (
  SELECT count(DISTINCT run_id) AS batches, max(run_id) AS batch,
         round(sum(passed_count)/nullif(sum(checked_count),0),6) AS collector_rate
  FROM current_rules
), audits AS (
  SELECT sum(checked_count) AS n, sum(passed_count) AS ok, count(DISTINCT update_id) AS tiers,
         count_if(severity='FAIL' AND (failed_count<>0 OR status<>'PASS' OR status IS NULL)) AS critical,
         count(DISTINCT CASE WHEN severity='FAIL' AND rule_name IN
           ('crit_positive_retail_price','crit_quarantine_pii_redacted','crit_gold_financial_reconciliation')
           THEN rule_name END) AS required,
         count_if(checked_count IS NULL OR passed_count IS NULL OR failed_count IS NULL
           OR passed_count<0 OR failed_count<0 OR checked_count<>passed_count+failed_count) AS invalid
  FROM current_rules
  WHERE update_id IN ('critical_audit','standardization_audit','quarantine_audit')
), finance AS (
  SELECT count(*) AS comparisons, count(DISTINCT CASE WHEN metric IN
           ('pos_net_sales_bronze_to_gold','pos_gross_sales_silver_to_gold',
            'online_orders_header_vs_lines','gold_measure_consistency_fact_vs_agg_region')
           THEN metric END) AS matched,
         count_if(status IS NULL OR status<>'PASS' OR unexplained IS NULL) AS failed,
         sum(abs(unexplained)) AS gap
  FROM {catalog}.ops.reconciliation_results WHERE run_ts {windows['integration_tests']}
)
SELECT l.uid AS update_id, r.batch, r.collector_rate, p.n AS pipeline_checks,
       a.n AS audit_checks, a.critical, f.comparisons, f.gap, p.ok+a.ok AS passed, p.n+a.n AS checked,
       CASE WHEN l.uid IS NULL OR l.state IS NULL OR l.state<>'COMPLETED'
                   OR NOT (l.update_ts {windows['medallion']}) THEN 'MISSING_OR_STALE_UPDATE'
            WHEN r.batches<>1 OR r.collector_rate IS NULL OR a.tiers<>3 OR a.required<>3
                   OR coalesce(p.n,0)<=0 OR coalesce(a.n,0)<=0 OR p.invalid+a.invalid>0
                 THEN 'INCOMPLETE_TELEMETRY'
            WHEN a.critical>0 THEN 'CRITICAL_RULE_FAILURE'
            WHEN f.comparisons<>4 OR f.matched<>4 OR f.failed>0 OR f.gap IS NULL OR f.gap>=0.01
                 THEN 'RECONCILIATION_FAILED'
            WHEN 100*(p.ok+a.ok)<99*(p.n+a.n) THEN 'PASS_RATE_BELOW_99_PERCENT'
            ELSE 'APPROVED' END AS reason
FROM raw_metrics r CROSS JOIN audits a CROSS JOIN pipeline p CROSS JOIN finance f
LEFT JOIN latest l ON true
"""


def decision(row, emitted):
    """Check the collector task value against its batch before using corrected totals."""
    result = row["reason"]
    if result == "APPROVED":
        if emitted is None or Decimal(str(emitted)) != Decimal(str(row["collector_rate"])):
            result = "MISSING_OR_INCONSISTENT_TASK_VALUE"
        elif not row["checked"] or not row["passed"] or row["passed"] > row["checked"]:
            result = "INCOMPLETE_TELEMETRY"
        elif row["critical"] != 0 or row["comparisons"] != 4 or row["gap"] is None or abs(row["gap"]) >= Decimal("0.01"):
            result = "UNSAFE_QUALITY_RESULT"
        elif 100 * row["passed"] < 99 * row["checked"]:
            result = "PASS_RATE_BELOW_99_PERCENT"
    rate = float(Decimal(row["passed"]) / Decimal(row["checked"])) if result == "APPROVED" else 0.0
    return result, rate


def missing_expectations(catalog, pipeline_id, run, report):
    """Fill a missing medallion batch for the ops KPI without rewriting any audit rows.

    Use original event times so replaying this step never changes the collector
    task window or counts the same expectation twice.
    """
    env = environment(catalog)
    batch = report["batch"]
    if not re.fullmatch(f"ops_{env}_[0-9]{{8}}_[0-9]{{6}}", batch):
        raise ValueError("Unexpected collector batch")
    windows = task_windows(run, require_live_sources=env == "dev")
    return f"""
INSERT INTO {catalog}.ops.dq_rule_results
  (run_id,update_id,env,source_system,dataset,rule_name,severity,
   checked_count,passed_count,failed_count,event_ts,status)
WITH observed AS (
  SELECT e.dataset, e.name AS rule_name, sum(e.passed_records) AS passed,
         sum(e.failed_records) AS failed, max(timestamp) AS observed_at
  FROM {catalog}.ops.event_log_maven_medallion_pipeline
  LATERAL VIEW explode(from_json(CAST(details:flow_progress.data_quality.expectations AS STRING),
    'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) x AS e
  WHERE event_type='flow_progress' AND origin.pipeline_id='{UUID(pipeline_id)}'
    AND origin.update_id='{UUID(report["update_id"])}' AND timestamp {windows["medallion"]}
  GROUP BY e.dataset, e.name
)
SELECT '{batch}', '{UUID(report["update_id"])}', '{env}', 'lakeflow_pipeline', dataset, rule_name,
       CASE rule_name WHEN 'stock_not_after_txn' THEN 'WARN'
            WHEN 'quarantine_has_required_metadata' THEN 'FAIL' ELSE 'DROP' END,
       passed+failed, passed, failed, observed_at, IF(failed=0,'PASS','FAIL')
FROM observed WHERE NOT EXISTS (
  SELECT 1 FROM {catalog}.ops.dq_rule_results
  WHERE env='{env}' AND run_id='{batch}' AND source_system='lakeflow_pipeline'
)
"""


def snapshot_query(catalog, run_id, update_id, *, include_customer_country=False):
    """Each record carries one typed source struct. All 16 sources switch together."""
    environment(catalog)
    branches = []
    for name, columns in COLUMNS.items():
        fields = ", ".join(columns.split())
        if name == "dim_customer" and include_customer_country:
            fields += ", country"
        structs = ", ".join(f"struct({fields}) AS {key}" if key == name else f"NULL AS {key}"
                            for key in COLUMNS)
        branches.append(f"SELECT {structs} FROM {catalog}.gold.{name}")
    rows = "\nUNION ALL\n".join(branches)
    return f"""SELECT '{int(run_id)}' AS approved_run_id, '{UUID(update_id)}' AS approved_update_id,
              current_timestamp() AS published_at, candidate.* FROM ({rows}) candidate"""


def publish_sql(catalog, run_id, update_id, *, include_customer_country=False):
    return (f"INSERT OVERWRITE TABLE {catalog}.ops.master_dashboard_snapshot BY NAME\n"
            + snapshot_query(catalog, run_id, update_id, include_customer_country=include_customer_country))


def reporting_query(catalog, name, customer_filter=None):
    environment(catalog)
    columns = COLUMNS[name].split()
    where = f"s.{name} IS NOT NULL"
    fields = []
    for col in columns:
        field = f"s.{name}.{col}"
        if col == "gross_profit":
            field = f"{catalog}.governance.mask_fin({field})"
        fields.append(f"{field} AS {col}")
    if "sales_region" in columns:
        where += f" AND {catalog}.governance.rls_sales_region(s.{name}.sales_region)"
    if customer_filter:
        policy, inputs = CUSTOMER_ROW_FILTERS[name]
        functions = {f"{catalog}.governance.{policy}", f"{catalog}.governance.{policy}_dev_runtime"}
        if customer_filter not in functions:
            raise ValueError(f"Unexpected customer reporting policy for {name}: {customer_filter}")
        args = ", ".join(f"s.{name}.{column}" for column in inputs)
        where += f" AND {customer_filter}({args})"
    return f"SELECT {', '.join(fields)} FROM {catalog}.ops.master_dashboard_snapshot s WHERE {where}"


def provision_sql(catalog, *, customer_filters=None):
    """Create the snapshot and views using the existing Gold governance policies."""
    customer_filters = customer_filters or {}
    store = f"{catalog}.ops.master_dashboard_snapshot"
    empty = snapshot_query(catalog, 0, str(UUID(int=0)), include_customer_country="dim_customer" in customer_filters)
    yield f"CREATE TABLE IF NOT EXISTS {store} USING DELTA AS {empty} WHERE false"
    for name in COLUMNS:
        yield (f"CREATE VIEW IF NOT EXISTS {catalog}.gold.v_approved_{name} AS\n"
               + reporting_query(catalog, name, customer_filters.get(name)))


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Print one-time reporting view SQL for a catalog administrator.")
    parser.add_argument("catalog")
    print(";\n\n".join(provision_sql(parser.parse_args().catalog)) + ";")
