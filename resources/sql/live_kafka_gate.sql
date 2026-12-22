-- The first run creates an empty serving table. The gate never replaces its rows.
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.gold.live_kafka_approved') (
  feed STRING,
  minute_utc TIMESTAMP,
  record_count BIGINT,
  gross_order_value DECIMAL(28, 2),
  quantity_delta BIGINT,
  latest_event_ts TIMESTAMP,
  published_at TIMESTAMP,
  accepted_landed_at TIMESTAMP,
  pipeline_update_id STRING,
  latest_event_to_dashboard_seconds BIGINT
) USING DELTA;

WITH last_publish AS (
  SELECT coalesce(max(accepted_landed_at), timestamp '1970-01-01') AS watermark
  FROM IDENTIFIER(:catalog || '.gold.live_kafka_approved')
), latest_terminal_update AS (
  SELECT origin.update_id AS update_id, CAST(details:update_progress.state AS STRING) AS state, timestamp AS updated_at
  FROM IDENTIFIER(:catalog || '.ops.event_log_maven_live_kafka')
  WHERE event_type = 'update_progress' AND origin.pipeline_id = :pipeline_id AND origin.update_id IS NOT NULL
    AND CAST(details:update_progress.state AS STRING) IN ('COMPLETED', 'FAILED', 'CANCELED')
  ORDER BY timestamp DESC, id DESC LIMIT 1
), pending AS (
  SELECT count(*) AS checked, count_if(is_valid) AS passed, count_if(critical_failure) AS critical,
         max(landed_at) AS high_watermark
  FROM IDENTIFIER(:catalog || '.silver.live_kafka_quality') CROSS JOIN last_publish
  WHERE landed_at > watermark OR landed_at IS NULL
), silver_orders AS (
  SELECT count(*) AS expected_count, coalesce(sum(gross_order_value), 0) AS gross
  FROM IDENTIFIER(:catalog || '.silver.live_kafka_orders') WHERE event_type <> 'order_cancelled'
), silver_inventory AS (
  SELECT count(*) AS expected_count, coalesce(sum(qty_delta), 0) AS quantity
  FROM IDENTIFIER(:catalog || '.silver.live_kafka_inventory')
), gold AS (
  SELECT coalesce(sum(CASE WHEN feed = 'Orders' THEN record_count END), 0) AS orders,
         coalesce(sum(CASE WHEN feed = 'Inventory' THEN record_count END), 0) AS inventory,
         coalesce(sum(gross_order_value), 0) AS gross, coalesce(sum(quantity_delta), 0) AS quantity,
         max(CASE WHEN feed = 'Orders' THEN latest_event_ts END) AS newest_order_event
  FROM IDENTIFIER(:catalog || '.gold.live_kafka_candidate')
), decision AS (
  SELECT CASE
    WHEN u.update_id IS NULL OR u.state <> 'COMPLETED'
         OR u.updated_at < timestamp_millis(CAST(:run_started_at AS BIGINT)) THEN 'STALE_OR_MISSING_PIPELINE_UPDATE'
    WHEN p.critical > 0 THEN 'CRITICAL_KAFKA_ENVELOPE_FAILURE'
    WHEN p.checked = 0 THEN 'NO_NEW_RECORDS'
    WHEN p.high_watermark IS NULL THEN 'MISSING_LANDING_WATERMARK'
    WHEN CAST(p.passed AS DECIMAL(38, 8)) / nullif(p.checked, 0) < 0.99 THEN 'DQ_PASS_RATE_BELOW_99_PERCENT'
    WHEN o.expected_count <> g.orders OR i.expected_count <> g.inventory OR i.quantity <> g.quantity
         OR abs(o.gross - g.gross) >= 0.01 THEN 'GOLD_RECONCILIATION_MISMATCH'
    WHEN g.orders + g.inventory = 0 THEN 'EMPTY_GOLD_CANDIDATE'
    ELSE 'APPROVED' END AS reason,
    coalesce(u.update_id, 'missing') AS update_id, p.checked, p.passed, p.critical,
    CAST(p.high_watermark AS STRING) AS accepted_landed_at, abs(o.gross - g.gross) AS gross_variance,
    timestampdiff(SECOND, g.newest_order_event, current_timestamp()) AS newest_order_lag_seconds
  FROM pending p CROSS JOIN silver_orders o CROSS JOIN silver_inventory i CROSS JOIN gold g
  LEFT JOIN latest_terminal_update u ON true
)
SELECT reason, CASE WHEN reason = 'APPROVED' THEN 'PUBLISH' WHEN reason = 'NO_NEW_RECORDS' THEN 'NO_CHANGE' ELSE 'REJECT' END AS action,
       update_id, checked, passed, critical, accepted_landed_at, gross_variance, newest_order_lag_seconds,
       CASE WHEN newest_order_lag_seconds IS NULL THEN 'NO_ORDER_DATA'
            WHEN newest_order_lag_seconds BETWEEN 0 AND 300 THEN 'WITHIN_FIVE_MINUTE_SLO'
            WHEN newest_order_lag_seconds < 0 THEN 'FUTURE_EVENT_TIME'
            ELSE 'OVER_FIVE_MINUTE_SLO' END AS freshness_status
FROM decision;
