-- Run as an authorized metastore/system-table administrator if needed.
-- Named DEV/TEST principals only; preserve all existing grants.
-- Read-only telemetry rights, not catalog ownership or data-write privileges.

GRANT USE CATALOG ON CATALOG system TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT USE SCHEMA ON SCHEMA system.billing TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT USE SCHEMA ON SCHEMA system.lakeflow TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT SELECT ON TABLE system.billing.usage TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT SELECT ON TABLE system.billing.list_prices TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT SELECT ON TABLE system.lakeflow.jobs TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT SELECT ON TABLE system.lakeflow.job_run_timeline TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT SELECT ON TABLE system.lakeflow.job_task_run_timeline TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;
GRANT SELECT ON TABLE system.lakeflow.pipeline_update_timeline TO `e231da3c-411f-4e1a-81e7-21eb07daddf2`;

GRANT USE CATALOG ON CATALOG system TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT USE SCHEMA ON SCHEMA system.billing TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT USE SCHEMA ON SCHEMA system.lakeflow TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT SELECT ON TABLE system.billing.usage TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT SELECT ON TABLE system.billing.list_prices TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT SELECT ON TABLE system.lakeflow.jobs TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT SELECT ON TABLE system.lakeflow.job_run_timeline TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT SELECT ON TABLE system.lakeflow.job_task_run_timeline TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
GRANT SELECT ON TABLE system.lakeflow.pipeline_update_timeline TO `c1abb3fe-0dd5-4cb1-a704-1e995184bb08`;
