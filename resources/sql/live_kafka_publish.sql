-- Atomic replacement of the single dashboard dataset, after the gate approves.
CREATE OR REPLACE TABLE IDENTIFIER(:catalog || '.gold.live_kafka_approved')
USING DELTA AS
SELECT feed, minute_utc, record_count, CAST(gross_order_value AS DECIMAL(28, 2)) AS gross_order_value,
       quantity_delta, latest_event_ts, current_timestamp() AS published_at,
       CAST(:accepted_landed_at AS TIMESTAMP) AS accepted_landed_at, :update_id AS pipeline_update_id,
       timestampdiff(SECOND, latest_event_ts, current_timestamp()) AS latest_event_to_dashboard_seconds
FROM IDENTIFIER(:catalog || '.gold.live_kafka_candidate');
