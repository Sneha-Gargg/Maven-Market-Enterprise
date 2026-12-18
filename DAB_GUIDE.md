# Bundle preparation and later operation

Configuration prepared for `dabs-demo`. No Databricks resources deployed, bound, updated or executed. Both schedules remain paused. Future commands below are instructions for an approved release, not a record that they ran.

## Sources and scope

The current Python workspace export is the implementation source. The old `capstone (2).zip` contains several earlier bundle revisions and was used for comparison. The two supplied PDFs describe the architecture, requirements and eventual release evidence. The owner's current request authorizes preparation and saving code only, and takes precedence over document instructions to deploy, run demonstrations or provision infrastructure.

Relevant requirements: 82-87 (orchestration), 108-114 and 132-137 (Git, bundles, testing and release), 138-142 (operations), 153-156 (quality). Configuration is supplied here; live execution, permissions, approvals and evidence for those requirements remain later work.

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

All targets use workspace `7405611654917779` and confirmed warehouse `88267ce6d68e6365`. DEV/TEST/PROD have separate catalogs, volume paths and bundle state directories. DEV runs as the authenticated user. TEST and PROD require explicitly supplied runtime service principals. The production branch guard is `dabs-demo`, as requested.

| Setting | DEV | TEST | PROD |
| --- | --- | --- | --- |
| Catalog | `maven_dev` | `maven_test` | `maven_prod` |
| Secret scope | `kv-pysparksurvivors3` | Required input | Required input |
| Mongo database | `maven_market` | Required input | Required input |
| Order topic | `online-orders` | Required input | Required input |
| Inventory topic | `inventory-events` | Required input | Required input |
| Runtime SP application ID | Unused; current user | Required input | Required input |

DEV settings come from the current export and have not been verified through an authenticated API. Preflight rejects reuse of these DEV source names in TEST/PROD. Configure approved `notification_emails` before enabling any schedule; the default is an empty list.

Use environment variables, `--var`, or an ignored `.databricks/bundle/<target>/variable-overrides.json` to provide actual values. Example TEST override shape:

```json
{
  "runtime_sp": "<test-application-id>",
  "secret_scope": "<existing-test-scope>",
  "mongo_db": "<existing-test-database>",
  "topic_orders": "<existing-test-order-topic>",
  "topic_inventory": "<existing-test-inventory-topic>",
  "notification_emails": ["<approved-recipient>"]
}
```

The placeholders are explanatory; replace them with provisioned identifiers. Never place credentials in code, YAML or override files.

Schema names `bronze`, `silver`, `gold`, `landing` and `ops` are current notebook contracts. Changing the pipeline's `schema` field alone cannot rename fully qualified definitions. Development mode isolates resource names/state, not data in the shared `maven_dev` catalog.

## Prerequisites

1. Authenticate a deployment identity to the supplied workspace. No usable local Databricks profile was available during preparation.
2. Confirm serverless Lakeflow entitlement. Jobs use short-lived dedicated single-node compute for the current Spark Kafka reader and Mongo extraction. `job_runtime=16.4.x-scala2.12` and `job_node_type=Standard_D4ds_v5` are overridable defaults; confirm runtime, node availability, cluster policy and quota. Compute was not tested live.
3. Provision catalogs, schemas and governed volumes separately. The manual bootstrap currently names storage account `pysparksurvivors3`, container `capstone`, credential `custom_storage`; verify these with the platform administrator. This bundle does not provision Azure infrastructure or execute bootstrap.
4. Deliberately populate file feeds and initial Mongo/Kafka data. The job never invokes synthetic generators, resets or collection/topic cleanup. TEST integration requires E1001/O1001 and quarantine fixtures already present.
5. Provision environment-specific source systems and secret scopes. Required keys: `mongodb-connectionstring`, `kafka-bootstrap`, `kafka-api-key`, `kafka-api-secret`. Verify Atlas/Confluent network connectivity from Jobs compute.
6. Grant the deployment identity resource-management and run-as assignment rights. Grant runtime identities catalog/schema, table creation, volume read/write, secret-read and compute rights. Give TEST and PROD separate service principals and entitlements. Configure these through the administrator, not the scheduled workflow.
7. Confirm warehouse, dashboard and Unity Catalog access for viewers. All dashboards use `embed_credentials: false`. Test actual regional viewers and PII personas. Operations/governance dashboards need separately approved system-table access.
8. Identify the pipeline currently owning the environment's tables before any deployment. Existing pipeline IDs were not in the export and were not guessed. A new pipeline cannot independently manage another pipeline's tables.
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

## Future adoption and deployment, after authorization

First review the live pipeline configuration. If the owner chooses to adopt that pipeline, compare its libraries, catalog and event-log settings, then bind its verified ID as part of the approved adoption:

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

For TEST, provide its isolated source settings and runtime ID, then validate, deploy and run the main, unit, integration and smoke jobs. PROD requires peer review and an approved commit from `dabs-demo`. No workflow performs these commands, and no repository protection/approval setting is claimed to have been configured.

Enable schedules separately after a controlled successful run and failure recipients are configured. Daily refresh and streaming ticks call the same `maven_job`, with concurrency one and queueing disabled, preventing simultaneous writes to a shared Kafka checkpoint or pipeline. A tick during an active refresh is skipped. The five-minute cadence alone does not establish the five-minute end-to-end SLO; measure startup, drain and pipeline durations first.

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

Code rollback means validating and redeploying a reviewed known-good commit after approval. It does not restore Delta contents, Kafka offsets, Mongo watermarks or UC grants. Plan table-specific data/schema recovery separately; `bundle destroy` is not a rollback procedure.

## Official references checked

[Bundle configuration](https://docs.databricks.com/aws/en/dev-tools/bundles/settings), [resource fields and dashboard credentials](https://docs.databricks.com/aws/en/dev-tools/bundles/resources), [dashboard catalog semantics](https://docs.databricks.com/api/lakeview/v1/dashboard), and [CLI 1.32.0](https://github.com/databricks/cli/releases/tag/v1.32.0). The YAML uses cloud-neutral bundle fields with an Azure workspace and Azure Jobs node type.

Date compatibility references: [Databricks try_to_date (17.2+)](https://docs.databricks.com/aws/en/sql/language-manual/functions/try_to_date) and [Spark try_to_timestamp](https://spark.apache.org/docs/3.5.9/api/python/reference/pyspark.sql/api/pyspark.sql.functions.try_to_timestamp.html).
