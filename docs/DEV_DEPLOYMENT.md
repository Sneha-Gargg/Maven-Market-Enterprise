# DEV deployment record

18 December 2026. Source release: `d4c1097dcdec9c886eb1fbf00330c0ccd07d5c4e` on `dabs-demo`. Workspace: `7405611654917779`. Status: **partial deployment, blocked by the DEV runtime principal's Unity Catalog privileges**. TEST and PROD were not deployed.

Authenticated strict validation and the exact commit's GitHub checks passed. The existing idle pipeline was backed up and bound to the DEV bundle, avoiding a second pipeline competing for its tables. The reviewed plan contained no deletion or replacement. Deployment used the saved plan and `--fail-on-active-runs`.

The first attempt uploaded 40 files and created eight dashboards with their permissions. API 403 errors blocked jobs and the pipeline update because the deployment user lacked Service Principal User on `sp_mm_dev_deployer`.

The owner granted that role to the exact CLI user, and effective use of the DEV principal was verified. Strict validation and source CI were checked again; only documentation differs from the tested source commit. A fresh plan preserved all IDs and zero-run settings. Its application created the smoke-test and unit-test jobs with their ACLs and updated the eight existing dashboard definitions. It then failed with `Principal 'sp_mm_dev_deployer' does not have USE CATALOG on Catalog 'maven_dev'`. The pipeline spec and ACL updates did not apply; dependent refresh/streaming jobs were not created. No job, pipeline update or SQL query was started by this work.

## Existing managed pipeline

`maven_pipeline` is bound to existing pipeline [`a9bc0327-21f9-4c58-887f-08455f8b7744`](https://adb-7405611654917779.19.azuredatabricks.net/pipelines/a9bc0327-21f9-4c58-887f-08455f8b7744), currently named `maven_medallion_pipeline`, state `IDLE`. Its raw API specification exactly matches its pre-deployment backup. Its run identity remains the original external-tenant user, and its latest completed update is still `d3c19b54-b119-4138-a316-3ac73171062e`. Binding does not mean the planned code/configuration update succeeded.

## Created DEV dashboards

These are resource records; dashboard queries were not executed or validated. Opening a dashboard can start its warehouse, so use metadata APIs for verification while preserving trial credit.

| Resource key | Dashboard ID |
| --- | --- |
| `commercial_performance` | `01f1fa853156154f9993c3d780d6de24` |
| `customers_products` | `01f1fa852f7d116f8b550ca5f5d49ac7` |
| `real_time_orders` | `01f1fa852f3d1a40a4c1c52166e631f4` |
| `regional_manager` | `01f1fa85308016e3bba91007044f33ce` |
| `data_quality` | `01f1fa8530c41e6bb37e2ba5edba9114` |
| `platform_operations` | `01f1fa85315711b791c441b5e6d10786` |
| `governance_security` | `01f1fa85305a1ff9823e3bcb7225b168` |
| `cost_monitoring` | `01f1fa853132112f862f0714237b37b5` |

All eight use warehouse `88267ce6d68e6365`, catalog `maven_dev` and viewer credentials. The warehouse remains `STOPPED`, with Auto Stop at 10 minutes; its settings were not changed.

## Created DEV jobs

| Resource key | Job ID | Verified settings |
| --- | --- | --- |
| `smoke_test` | `29877263190265` | Concurrency 0, queue disabled, DEV service-principal run identity |
| `unit_tests` | `274789171950925` | Concurrency 0, queue disabled, DEV service-principal run identity |

Neither job was run. Both have no schedule. `maven_job` and `streaming_job` still have no IDs because their pipeline dependency failed. The workspace active-run inventory is empty.

## Identity permission resolved; catalog access required

The owner granted **Service Principal User** on DEV principal `sp_mm_dev_deployer` (application ID `e231da3c-411f-4e1a-81e7-21eb07daddf2`) to CLI user **`anshmittal1323@gmail.com`**. Effective principal use is now verified. This role permits assigning the DEV run identity; it does not supply data access or start a run.

The Gmail and external-tenant usernames are separate Databricks identities. Preserve the existing grants. No TEST/PROD role grant is required. The remaining request is [DEV_ACCESS.md](DEV_ACCESS.md): project-scoped UC grants to the runtime service principal, applied by a catalog owner. Uploaded code access is already present. The request also explains the published-table ownership change made by migrating the pipeline run identity.

Service-principal roles apply at account level. Manager does not imply User. See [Databricks role documentation](https://docs.databricks.com/aws/en/security/auth/access-control/service-principal-acl). Resource `CAN_MANAGE` does not replace this identity role. No principal role, UC grant or secret ACL was changed to bypass the failure.

## Resume the authorized DEV deployment

Keep existing bundle state and the pipeline binding. After the UC grants are applied and the identity/ownership migration is confirmed, verify effective privileges, validate again and generate a **fresh** plan because the retry changed state. Do not reuse either prior plan.

```powershell
databricks bundle validate -t dev -p maven-dev-deploy --strict
databricks bundle plan -t dev -p maven-dev-deploy --output json > .databricks/predeploy-dev/dev-retry-plan.json
# Review: same dashboard IDs and pipeline ID, no deletes/replacements, job limits zero.
databricks bundle deploy -t dev -p maven-dev-deploy --plan .databricks/predeploy-dev/dev-retry-plan.json --fail-on-active-runs
```

Preserve zero-run limits, disabled queues and PAUSED schedules. Verify live job settings through metadata APIs, the unchanged latest pipeline update and the stopped warehouse. Do not start a job, pipeline update or dashboard query to test deployment. Runtime UC/secret access and source connectivity remain prerequisites before future execution.

## Reversal and recovery

Original pipeline spec/ACL and API evidence are backed up locally under ignored `.databricks/predeploy-dev/`. Retain them and bundle state. Original notebooks were not overwritten; uploaded bundle files occupy a separate `.bundle/.../dev/files` path.

**Do not run `bundle destroy` to undo the attempt:** the existing pipeline is bound and would be a deletion target. Destroy removes managed resources; it is not code rollback. Unbinding removes the management association but does not restore configuration or data.

At this partial state, no applied pipeline configuration needs restoring. If abandonment is requested, separately review removal of the eight created dashboards, two disabled test jobs and uploaded files, and detach the existing pipeline from state while preserving it. Cleanup was not performed because the owner authorized completing DEV deployment.

After a successful future deployment, rollback requires a reviewed prior release or restoration from the pre-adoption backup. It does not undo Delta writes, source offsets, checkpoints or UC grants. No such data changes occurred during this attempt.
