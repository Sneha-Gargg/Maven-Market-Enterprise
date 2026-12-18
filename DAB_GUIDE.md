# Bundle deployment and later operation

The initial paused DEV deployment completed on 18 December 2026. Four jobs, eight dashboards and the adopted existing pipeline are bundle-managed. At that point, all starts were disabled, schedules PAUSED, pipeline IDLE and warehouse STOPPED; no compute had been started. The DEV principal became the run identity and owner of the same 48 published table IDs, while the pipeline resource retained its original human owner. [DEV_DEPLOYMENT.md](docs/DEV_DEPLOYMENT.md) records that release and reversal; [DEV_ACCESS.md](docs/DEV_ACCESS.md) records its grants. The subsequent execution request and current results are tracked below.

The owner then authorized one controlled DEV refresh/table verification and TEST deployment/refresh/integration testing. Both parent runs completed SUCCESS; all 96 medallion objects and TEST integration assertions passed. Additional starts are disabled, schedules paused, job clusters terminated, pipelines idle and the warehouse stopped. [EXECUTION.md](docs/EXECUTION.md) records run links, measured quality rates and cleanup. TEST explicitly shares the existing connection-secret scope because the owner has one Key Vault; Mongo database, topics, catalog and storage remain separate. This exception is opt-in for TEST and does not apply to PROD.

## Azure trial credit protection

All targets explicitly default schedules/triggers to `PAUSED`, with `jobs_max_concurrent_runs: 0` and `pipelines_development: false`. Each job also explicitly sets `max_concurrent_runs: 0` and `queue.enabled: false`. That includes daily refresh, streaming, smoke, unit and TEST integration jobs. According to the Jobs API, zero skips all new runs, including manual starts; it does not cancel an already active run. The pipeline has `continuous: false`; target presets supply non-development behavior without the deprecated resource field.

DEV now uses explicit presets and its existing personal deployment path/name prefix instead of `mode: development`. The pinned CLI's development-mode mutator replaces a zero concurrency preset with four, which would defeat the requested protection. TEST/PROD retain production mode. The explicit presets avoid that override and prevent development compute warm-keeping.

All four deployed jobs were verified with zero concurrency and no queue. These settings cannot stop independent workspace activity or enforce a $200 Azure spending cap. Direct pipeline updates, independent schedules, all-purpose clusters, SQL warehouse activity and storage charges are outside the job pause. In particular, viewing/querying a dashboard can start the existing warehouse. That warehouse was verified stopped with Auto Stop set to 10 minutes; its settings have not been changed here. Storage and other provisioned Azure resources need separate cost review.

When a demo run is explicitly authorized, change only the intended job's `max_concurrent_runs` from 0 to 1 in a reviewed change, keep queueing disabled and schedules paused, and validate that intentional change with `python tools/check_bundle.py --allow-job-runs --schema bundle-schema.json`. The flag only relaxes the local validator; it does not enable or run resources. CI rejects enabled job limits by default, so an intentionally armed release must also explicitly use that validator flag. Deploy/run only after that separate authorization, then restore the limits to 0 when finished. Streaming needs both its wrapper and parent job enabled; leave its schedule paused unless a recurring run is specifically intended.

For these authorized one-time runs, the operator kept Git defaults at zero, briefly armed only the selected parent through the Jobs API, submitted with an idempotency token and one-hour timeout, then immediately restored concurrency zero. After completion its original configured timeout was restored. DEV's infrastructure failure was repaired within the same parent run; another DEV processing run was not submitted. Keep a persisted submission record when using this method.

References: [Jobs zero-run semantics](https://docs.databricks.com/api/jobs/v2/create-job), [bundle presets and overrides](https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes), [pinned CLI development defaults](https://github.com/databricks/cli/blob/v1.32.0/bundle/config/mutator/resourcemutator/apply_target_mode.go), and [SQL warehouse Auto Stop and idle charges](https://learn.microsoft.com/en-us/azure/databricks/compute/sql-warehouse/create#configure-sql-warehouse-settings).

## Sources and scope

The current Python workspace export is the implementation source. The old `capstone (2).zip` contains several earlier bundle revisions and was used for comparison. The two PDFs describe architecture, requirements and eventual release evidence. The owner's initial preparation-only request was followed by DEV deployment authorization and then explicit authorization for controlled DEV/TEST execution and integration testing. Only those requested stages were executed. PROD deployment and other document-directed demonstrations/provisioning remain outside scope.

Relevant requirements: 82-87 (orchestration), 108-114 and 132-137 (Git, bundles, testing and release), 138-142 (operations), 153-156 (quality). DEV/TEST functional execution evidence is linked above. Production promotion, viewer-persona security checks and sustained performance/SLO evidence remain separate work.

## Resources

| Resource key | Purpose |
| --- | --- |
| `maven_pipeline` | Triggered ADVANCED serverless medallion pipeline, 10 Python notebooks, published operations event log |
| `maven_job` | Preflight, ops bootstrap, conditional Mongo extraction, Kafka drain, pipeline, reconciliation, metrics, quality condition, reject/smoke branches |
| `streaming_job` | Paused 5-minute wrapper calling the same job with `refresh_mode=stream` |
| `smoke_test` | Read-only check of 48 objects, nonempty sales, SCD2 uniqueness and trusted product prices |
| `unit_tests` | Existing transformation tests on Jobs compute |
| `integration_tests` | TEST only; read-only O1001 fixture and quarantine checks |
| `commercial_performance`, `customers_products`, `real_time_orders`, `regional_manager` | Business dashboards 01-04 |
| `data_quality`, `platform_operations`, `governance_security`, `cost_monitoring` | Operations/governance dashboards 05-08 |

## Environments and inputs

All targets use workspace `7405611654917779` and confirmed warehouse `88267ce6d68e6365`. DEV/TEST/PROD have separate catalogs, volume paths and bundle state directories. All targets now use the supplied environment service principal for workflow `run_as`. The production branch guard is `dabs-demo`, as requested.

| Setting | DEV | TEST | PROD |
| --- | --- | --- | --- |
| Catalog | `maven_dev` | `maven_test` | `maven_prod` |
| Secret scope | `kv-pysparksurvivors3` | Same existing scope, explicit TEST opt-in | Required input |
| Mongo database | `maven_market` | `maven_market_test`, guarded initialization | Required input |
| Order topic | `online-orders` | `online-orders-test` | Required input |
| Inventory topic | `inventory-events` | `inventory-events-test` | Required input |
| Workflow service principal | `sp_mm_dev_deployer` | `sp_mm_test_deployer` | `sp_mm_prod_deployer` |

| Environment | Supplied application ID |
| --- | --- |
| DEV | `e231da3c-411f-4e1a-81e7-21eb07daddf2` |
| TEST | `c1abb3fe-0dd5-4cb1-a704-1e995184bb08` |
| PROD | `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8` |

Their workspace assignment and IDs were supplied by the owner. Names ending in `deployer` do not themselves grant runtime access. CLI deployment authentication is separate from `run_as`: application IDs alone do not authenticate or grant privileges. The owner granted the CLI Gmail user Service Principal User on DEV and TEST, and approved the required UC access. Direct grants, resource ACLs, READ on the existing secret scope and CAN_USE on the restricted Jobs policy were applied for the authorized runs; no service-principal credentials or secret values were created. Both environments exercised Mongo/Kafka connectivity successfully. The owner's broader DEV `account users` grant was preserved; see [DEV_ACCESS.md](docs/DEV_ACCESS.md). Future source/identity/compute changes require their own access review.

Authenticated metadata checks confirmed catalogs, schemas, volumes, secret scope/key names, warehouse and existing owning pipeline. Live results are recorded separately. Preflight rejects reuse of DEV database/topic names in TEST/PROD; the shared connection scope requires the explicit TEST flag. Configure approved `notification_emails` before enabling any schedule; the default is an empty list.

TEST's reviewed fixture destinations are configured in the bundle and guarded by its initializer. PROD still requires actual source inputs through environment variables, `--var`, or an ignored `.databricks/bundle/<target>/variable-overrides.json`. Example PROD override shape:

```json
{
  "secret_scope": "<existing-prod-scope>",
  "mongo_db": "<existing-prod-database>",
  "topic_orders": "<existing-prod-order-topic>",
  "topic_inventory": "<existing-prod-inventory-topic>",
  "notification_emails": ["<approved-recipient>"]
}
```

The placeholders are explanatory; replace them with provisioned identifiers. Never place credentials in code, YAML or override files.

Schema names `bronze`, `silver`, `gold`, `landing` and `ops` are current notebook contracts. Changing the pipeline's `schema` field alone cannot rename fully qualified definitions. DEV's personal prefix/state path isolates resource names/state, not data in the shared `maven_dev` catalog.

## Prerequisites

1. Authenticate a deployment identity to the supplied workspace. DEV uses profile `maven-dev-deploy`, signed in as `anshmittal1323@gmail.com`; its Service Principal User role and the DEV runtime principal's UC access are verified. Production identities and privileges require their own review.
2. Confirm serverless Lakeflow entitlement. Jobs use short-lived dedicated single-node compute for the current Spark Kafka reader and Mongo extraction. Policy `0003266E449FB261` restricts this workspace's capstone Jobs to DBR 16.4 and one `Standard_D4ds_v7` node with zero workers. The DEV/TEST principals have CAN_USE on that policy. Its definition is saved in [docs/runtime/single-node-job-policy.json](docs/runtime/single-node-job-policy.json). Runtime/node overrides must match a reviewed policy; confirm Azure quota/availability before execution.
3. Provision catalogs, schemas and governed volumes separately. The manual bootstrap currently names storage account `pysparksurvivors3`, container `capstone`, credential `custom_storage`; verify these with the platform administrator. This bundle does not provision Azure infrastructure or execute bootstrap.
4. Deliberately populate file feeds and initial Mongo/Kafka data. The job never invokes synthetic generators, resets or collection/topic cleanup. TEST integration requires E1001/O1001 and quarantine fixtures already present.
5. Provision environment-specific source systems and secret scopes. Required keys: `mongodb-connectionstring`, `kafka-bootstrap`, `kafka-api-key`, `kafka-api-secret`. Verify Atlas/Confluent network connectivity from Jobs compute.
6. Verify that the supplied deployment identities have resource-management and run-as assignment rights. Runtime identities need catalog/schema, table creation, volume read/write, secret-read and compute rights. Verify separate TEST/PROD entitlements through the administrator, not the scheduled workflow.
7. Confirm warehouse, dashboard and Unity Catalog access for viewers. All dashboards use `embed_credentials: false`. Test actual regional viewers and PII personas. Operations/governance dashboards need separately approved system-table access.
8. Identify the pipeline currently owning the environment's tables before any deployment. DEV table properties confirmed pipeline `a9bc0327-21f9-4c58-887f-08455f8b7744`, which is already bound to the bundle. Preserve that binding when retrying; a new pipeline cannot independently manage another pipeline's tables. Identify TEST/PROD owners separately before adopting those environments.
9. Set up peer review and production approval controls when release automation is requested. The checked-in workflow requires no Databricks credentials and performs offline checks/local tests only.

Manual governance, bootstrap, destructive reset and generator scripts are preserved in Git but excluded from bundle sync and job DAGs. The legacy Bronze/Silver verification notebooks are also excluded. In particular, the Silver verifier replaces operations tables/views with incompatible schemas; do not run it against bundle-managed ops tables. `ops/integration.py` supplies read-only fixture checks instead.

## Validation

Offline checks, with no workspace access:

```powershell
databricks bundle schema > bundle-schema.json
python tools/check_bundle.py --schema bundle-schema.json
python -m unittest discover -s checks -v
```

After authentication and actual target values are available, strict CLI validation is read-only:

```powershell
databricks auth login --host https://adb-7405611654917779.19.azuredatabricks.net --profile maven-new
databricks bundle validate -t dev -p maven-new --strict
databricks bundle validate -t test -p maven-new --strict
databricks bundle validate -t prod -p maven-new --strict
```

The offline checker uses the official CLI schema and checks Python syntax, source paths, sync exclusions, widget names, dependencies, emitted task values, environment isolation, dashboard catalogs and paused schedules. It cannot establish live permissions, compute availability, source connectivity, table ownership or dashboard SQL correctness.

## Adoption and deployment

DEV adoption and deployment are complete. Reuse the existing state and binding for future reviewed updates; do not bind a second pipeline or use `bundle destroy` to retry. The original pipeline resource owner is explicitly preserved in DEV permissions, independently of its service-principal run identity. Changing the UC pipeline's resource owner would require metastore-admin rights; those rights were not requested or granted.

For a future authorized target, first review the live pipeline configuration. If adopting its existing pipeline, compare its libraries, catalog and event-log settings, then bind its verified ID as part of that adoption:

```powershell
databricks bundle deployment bind maven_pipeline <verified-existing-pipeline-id> -t dev -p maven-new
```

Otherwise choose an approved empty environment without a competing table owner. Do not import old workspace state or IDs. Only after strict validation and deployment authorization:

```powershell
databricks bundle deploy -t dev -p maven-new
databricks bundle run -t dev maven_job -p maven-new
databricks bundle run -t dev unit_tests -p maven-new
databricks bundle run -t dev smoke_test -p maven-new
```

The run commands above remain disabled while job limits are zero; follow the deliberate enablement procedure in the credit-protection section only after authorization. For TEST, provide its isolated source settings and verify the configured runtime identity, then validate before any approved deployment/run. PROD requires peer review and an approved commit from `dabs-demo`. No workflow performs these commands, and no repository protection/approval setting is claimed to have been configured.

Job execution is currently disabled with concurrency zero. If intentionally enabled later, keep each selected job's concurrency at one and queueing disabled. Daily refresh and streaming ticks call the same `maven_job`, so a tick during an active refresh is skipped. Enable schedules separately only after a controlled successful run and failure recipients are configured. The five-minute cadence alone does not establish the five-minute end-to-end SLO; measure startup, drain and pipeline durations first.

## Design adaptations and operating limits

- The blueprint proposes separate batch/streaming pipelines and prefers serverless compute. The current export has one cross-dependent graph. This bundle retains one pipeline owner, serializes both refresh modes, uses a serverless pipeline and configurable classic Jobs compute. A separate continuous stream needs a later table-ownership/dependency refactor.
- Kafka is drained to ADLS JSON with metadata and persistent checkpoints; Bronze reads those files through Auto Loader. It is not the direct Kafka-in-DLT design described in the old README. Mongo always uses `extract_only`, with collection append/overwrite disabled.
- Dashboard SQL uses two-part `schema.table` references and `dataset_catalog: ${var.catalog}`. Old workspace IDs in operations/cost SQL are replaced with the supplied workspace ID. The Data Quality rule dataset reads the governed run-level evaluations and pipeline metrics instead of displaying an old pipeline UUID and fixed DEV label. All targets intentionally use the same host; changing host later also requires updating those workspace filters.
- The collector uses the exact event table, current workspace, parent job ID and pipeline ID. Retries replace only the current run's evaluations. Timeline slices are aggregated by run/task. Billing uses effective USD list prices; missing prices remain unknown. Restricted telemetry is reported, not fabricated.
- `evaluate_quality` requires a completed pipeline update from the current job run, positive and consistent expectation counts, at least 99% passed evaluations, no critical-rule failure, and six successful rows for the specific reconciliation ID. Missing/stale telemetry fails closed. Its emitted decision drives the job condition; the collector's legacy advisory pass-rate value is not the condition.
- Gold is materialized before downstream checks. A failed gate marks workflow acceptance as failed and stops the success branch; it does not retract Gold or pause dashboard readers. Atomic publication needs a separate serving/promotion design. Injected source defects above 1% may correctly fail the 99% gate.
- Business rules are retained. A shared safe-date parser replaces `try_to_date`, which is unavailable on the selected Spark 3.5/DBR 16.4 baseline, with `try_to_timestamp(...).cast("date")` for the supplied file date formats. Existing valid/invalid-date tests verify those paths. Other adapters fix Mongo task dependency installation, test discovery, ops run scoping, and dashboard environment selection. No old IPYNB paths, fake environment secret scopes, resource IDs or deployment state were reused.
- Pipeline, Jobs compute and local tests explicitly use `spark.sql.legacy.timeParserPolicy=CORRECTED` and UTC. This lets fallback date patterns return NULL for nonmatching formats instead of Spark 3.5 raising a cross-version parser exception.

For a later failed run, inspect the failed task and specific update event log, fix the cause, and use Repair run for failed/downstream tasks. Retain Kafka and Auto Loader checkpoints; `starting_offsets=earliest` affects only a new Kafka checkpoint. Do not reset state or full-refresh as routine repair. Event-log visibility can lag; investigate before repairing a telemetry task.

Code rollback means validating and redeploying a reviewed known-good commit after approval. It does not restore Delta contents, Kafka offsets, Mongo watermarks or UC grants. The pre-adoption DEV spec/ACL are backed up locally. Plan table-specific data/schema recovery separately; `bundle destroy` would also delete the bound existing pipeline and is not a rollback procedure.

## Official references checked

[Bundle configuration](https://docs.databricks.com/aws/en/dev-tools/bundles/settings), [resource fields and dashboard credentials](https://docs.databricks.com/aws/en/dev-tools/bundles/resources), [dashboard catalog semantics](https://docs.databricks.com/api/lakeview/v1/dashboard), and [CLI 1.32.0](https://github.com/databricks/cli/releases/tag/v1.32.0). The YAML uses cloud-neutral bundle fields with an Azure workspace and Azure Jobs node type.

Date compatibility references: [Databricks try_to_date (17.2+)](https://docs.databricks.com/aws/en/sql/language-manual/functions/try_to_date) and [Spark try_to_timestamp](https://spark.apache.org/docs/3.5.9/api/python/reference/pyspark.sql/api/pyspark.sql.functions.try_to_timestamp.html).
