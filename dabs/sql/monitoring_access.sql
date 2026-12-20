-- Real runtime-identity smoke check for permission-filtered billing access.
-- Emits identity and aggregate counts only, never raw account telemetry.
SELECT current_user() AS runtime_identity,
       COUNT(*) AS visible_project_usage_records,
       MAX(usage_date) AS latest_visible_billing_day
FROM system.billing_by_principal.usage
WHERE CAST(workspace_id AS STRING)=:workspace_id
  AND custom_tags['project']='maven_market'
  AND custom_tags['environment']=:environment;
