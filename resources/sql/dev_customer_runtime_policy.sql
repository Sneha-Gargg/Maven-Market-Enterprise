-- Apply in DEV after the administrator's country policies are installed.
-- The service principal can read the rows needed for refresh and verification.
-- All other callers use the existing country rules. The existing masks remain attached.
CREATE FUNCTION IF NOT EXISTS maven_dev.governance.rls_dim_customer_dev_runtime(
  p_country STRING, p_customer_sk BIGINT
)
RETURNS BOOLEAN
RETURN CASE
  WHEN session_user() = 'e231da3c-411f-4e1a-81e7-21eb07daddf2' THEN TRUE
  ELSE maven_dev.governance.rls_dim_customer(p_country, p_customer_sk)
END;

CREATE FUNCTION IF NOT EXISTS maven_dev.governance.rls_country_dev_runtime(p_country STRING)
RETURNS BOOLEAN
RETURN CASE
  WHEN session_user() = 'e231da3c-411f-4e1a-81e7-21eb07daddf2' THEN TRUE
  ELSE maven_dev.governance.rls_country(p_country)
END;

ALTER MATERIALIZED VIEW maven_dev.gold.dim_customer
SET ROW FILTER maven_dev.governance.rls_dim_customer_dev_runtime ON (country, customer_sk);

ALTER MATERIALIZED VIEW maven_dev.gold.agg_customer_loyalty
SET ROW FILTER maven_dev.governance.rls_country_dev_runtime ON (country);

ALTER MATERIALIZED VIEW maven_dev.gold.agg_customer_rfm_segments
SET ROW FILTER maven_dev.governance.rls_country_dev_runtime ON (country);
