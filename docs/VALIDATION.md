# Validation record

Checked on 18 December 2026 for workspace `7405611654917779`. The owner authorized DEV deployment after validation, with jobs disabled and TEST/PROD deferred. The attempt was partially successful; it is not a completed release.

| Check | Result |
| --- | --- |
| Validated code commit | `d4c1097dcdec9c886eb1fbf00330c0ccd07d5c4e`, branch `dabs-demo` |
| Official CLI | 1.32.0; official schema used for offline checks |
| Offline bundle invariants | Passed, including paths, dependencies, task values, environment inputs and dashboard catalogs |
| Effective configurations | DEV: 1 pipeline, 4 jobs, 8 dashboards; TEST: 1/5/8; PROD: 1/4/8 |
| Credit protections | Zero job concurrency, no queue, PAUSED schedules/triggers, triggered non-development pipeline |
| Exact commit CI | Both jobs passed: [run 50203913537](https://github.com/Sneha-Gargg/Maven-Market-Enterprise/actions/runs/50203913537) |
| Quality / transformation tests | 7 / 50 passed; transformations tested on Python 3.11, Spark 3.5.3, Java 17 and NumPy 1.26.4 |
| Authenticated strict DEV validation | Passed, exit 0 with no warnings |
| Reviewed plan | 8 dashboard creates, 4 job creates, 1 existing pipeline update and corresponding ACLs; no delete/replace operations |
| Pipeline adoption | Owning pipeline verified from table properties, backed up and bound to DEV bundle |
| Initial deploy attempt | Exit 1: 40 files uploaded, 8 dashboards and ACLs created; missing Service Principal User role |
| Identity fix and fresh preflight | Exact Gmail user's DEV role verified; strict validation, offline invariants and source commit CI passed again |
| Retry plan | Same resource IDs, no deletes/replacements, all jobs disabled; 9 updates, 9 creates and 8 skips including ACL entries |
| Retry result | Exit 1: 2 test jobs and ACLs created, 8 dashboards updated; pipeline rejected because the DEV principal lacks USE CATALOG |
| Post-retry job inventory | Smoke `29877263190265`, unit `274789171950925`; both concurrency 0, queue disabled, DEV service-principal run identity; neither executed |
| Post-attempt pipeline | IDLE; raw API spec exactly matches backup; latest completed update unchanged |
| Post-attempt warehouse | STOPPED, Auto Stop 10 minutes; settings unchanged |
| Sample table metadata | Bronze transactions, Silver customer SCD2 and Gold sales IDs, owners and owning pipeline IDs unchanged |
| TEST/PROD deployment | Not performed |
| Queries, live runtime tests, pipeline updates | Not executed by this work |

Strict validation does not prove authorization to assign a run identity or its UC data access. The owner resolved the initial assignment gate by granting Service Principal User to the exact CLI Gmail user. The retry exposed the next gate: `sp_mm_dev_deployer` has no effective UC catalog/schema privileges. No UC grants or secret ACLs were changed by this work. [DEV_ACCESS.md](DEV_ACCESS.md) contains the precise owner-applied grant request and explains the published-table ownership migration associated with changing pipeline run identity.

[DEV_DEPLOYMENT.md](DEV_DEPLOYMENT.md) records resource IDs, permission steps, safe retry and reversal constraints. Raw backups/evidence are retained locally under ignored `.databricks/predeploy-dev/`, including the original pipeline spec and ACL. They are not committed.

Metadata checks confirmed the DEV catalog, schemas, landing/checkpoint volumes, warehouse, secret scope and expected secret key names. No secret values were fetched. The DEV principal can manage/read uploaded bundle code through an inherited deployment-directory ACL. Effective UC catalog/schema/landing-volume grants returned empty and the scope ACL did not include it. Source connectivity, compute entitlement/policy/quota, runtime tests, dashboard SQL, viewer security, latency and quality results require appropriate permissions and separately authorized execution. Operations tables created by the disabled bootstrap job are not yet present.

CI resolved compatibility issues in the original export: NumPy is pinned below 2.0 for Spark 3.5 tests, safe dates use `try_to_timestamp(...).cast("date")`, and the CORRECTED parser policy handles fallback formats. Earlier failed runs remain in Actions; no failing test was removed or skipped to obtain the passing result.
