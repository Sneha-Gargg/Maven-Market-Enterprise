-- Runs as the target runtime principal on the existing SQL warehouse.
-- The by-principal view enforces resource permissions. No broad system grants.
MERGE INTO IDENTIFIER(:catalog || '.ops.usage_cost_daily') t
USING (
  SELECT u.usage_date, :environment AS env,
    CASE WHEN u.usage_metadata.job_id IS NOT NULL THEN 'JOB'
         WHEN u.usage_metadata.dlt_pipeline_id IS NOT NULL THEN 'PIPELINE'
         WHEN u.usage_metadata.warehouse_id IS NOT NULL THEN 'WAREHOUSE'
         ELSE 'OTHER' END AS workload_type,
    COALESCE(u.usage_metadata.job_id,u.usage_metadata.dlt_pipeline_id,
             u.usage_metadata.warehouse_id,u.usage_metadata.cluster_id,'unattributed') AS resource_id,
    u.sku_name, CAST(SUM(u.usage_quantity) AS DECIMAL(18,4)) AS dbus,
    CASE WHEN COUNT_IF(p.price_usd IS NULL)>0 THEN CAST(NULL AS DECIMAL(18,4))
         ELSE CAST(SUM(u.usage_quantity*p.price_usd) AS DECIMAL(18,4)) END AS estimated_usd
  FROM system.billing_by_principal.usage u
  LEFT JOIN IDENTIFIER(:catalog || '.ops.dabs_list_price_snapshot') p
    ON u.sku_name=p.sku_name AND u.cloud=p.cloud AND u.usage_unit=p.usage_unit
    AND p.currency_code='USD' AND u.usage_start_time>=p.price_start_time
    AND (p.price_end_time IS NULL OR u.usage_start_time<p.price_end_time)
  WHERE CAST(u.workspace_id AS STRING)=:workspace_id
    AND u.usage_date>=current_date()-INTERVAL 30 DAYS
    AND u.custom_tags['project']='maven_market'
    AND u.custom_tags['environment']=:environment
  GROUP BY ALL
) s
ON t.usage_date=s.usage_date AND t.env=s.env AND t.workload_type=s.workload_type
   AND t.resource_id=s.resource_id AND t.sku_name=s.sku_name
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
