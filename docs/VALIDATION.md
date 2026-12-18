# Validation record

This is the initial paused-release record. Later execution/TEST changes and results are tracked in [EXECUTION.md](EXECUTION.md).

18 December 2026, workspace `7405611654917779`. **DEV deployment completed with all runs disabled.** Source release: `e90258912e356845176506d5ab3b7d8729f992bd` on `dabs-demo`. TEST and PROD remain undeployed.

| Check | Result |
| --- | --- |
| Official CLI/schema | CLI 1.32.0; official JSON schema passes for all YAML |
| Offline invariants | Passed: paths, sync exclusions, widgets, dependencies/task values, inputs, isolation, pause settings, dashboard catalogs and 44 Python files |
| Effective target resources | DEV 1 pipeline/4 jobs/8 dashboards; TEST 1/5/8; PROD 1/4/8 |
| Exact release CI | Both jobs passed: [run 50221581059](https://github.com/Sneha-Gargg/Maven-Market-Enterprise/actions/runs/50221581059) |
| Quality decision tests | 7 passed locally and in CI |
| Exported transformations | 50 passed in CI on Python 3.11, Spark 3.5.3, Java 17 and NumPy 1.26.4 |
| Authenticated strict DEV validation | Exit 0, no warnings |
| Final deployment | Exit 0; last outstanding pipeline ACL applied with its original owner preserved |
| Post-deployment plan | All 26 resource/permission entries unchanged; no remaining changes |
| Four live jobs | Concurrency 0, queue disabled, DEV service-principal run identity; no run history |
| Two live schedules | Daily and 5-minute schedules both PAUSED |
| Pipeline | Existing ID retained, IDLE, triggered serverless configuration, DEV principal run identity |
| Pipeline update history | Same completed pre-deployment update; no new pipeline update |
| Pipeline resource owner/ACL | Original human owner retained; DEV principal and CLI Gmail user CAN_MANAGE |
| Published table metadata | Same 48 table IDs and owning pipeline ID; ownership migrated to approved DEV principal |
| SQL warehouse | STOPPED, existing 10-minute Auto Stop unchanged |
| Compute/query/runtime execution | No job, pipeline update or SQL query started by this work |
| TEST/PROD deployment | Not performed |

Strict validation alone did not establish backend identity or UC permissions. Initial partial attempts exposed those gates; the owner granted the exact CLI user's Service Principal User role and approved UC access/table-ownership migration. Seven additive grant updates applied the reviewed direct-principal privileges. An explicit DEV pipeline owner override resolved the final ACL gate without changing its original resource owner or requesting metastore-admin rights. The offline checker now validates complete merged pipeline definitions while allowing a permissions-only target override.

The owner also granted ALL PRIVILEGES, MANAGE, EXTERNAL USE SCHEMA and READ METADATA on `maven_dev` to `account users`. That broader group access was preserved; direct DEV-principal grants are independent of it. See [DEV_ACCESS.md](DEV_ACCESS.md).

[DEV_DEPLOYMENT.md](DEV_DEPLOYMENT.md) lists resource IDs, pause evidence, prerequisites and reversal constraints. Original spec/ACL, all table owners, permission responses and raw API/deployment evidence remain locally in ignored `.databricks/predeploy-dev/`.

Metadata checks confirmed the DEV catalog, schemas, landing/checkpoint volumes, warehouse, secret scope and expected secret key names. No secret values were fetched. Live source connectivity, compute entitlement/policy/quota, secret-read rights, write-volume access for ingestion jobs, runtime/integration tests, dashboard SQL/viewer security, latency and data-quality results remain untested. Ops tables created by the disabled bootstrap job are not yet present. No live test was run to obtain the successful deployment result.

CI compatibility fixes retained from preparation: NumPy below 2.0, safe dates through `try_to_timestamp(...).cast("date")`, and the CORRECTED parser policy. Earlier failed runs remain in Actions; no failing test was removed or skipped to achieve the passing result.
