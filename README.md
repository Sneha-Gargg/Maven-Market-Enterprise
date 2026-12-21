# Maven Market Enterprise Lakehouse

An Azure Databricks retail analytics project built around Unity Catalog, Delta Lake, Lakeflow Declarative Pipelines, Databricks Asset Bundles, and AI/BI dashboards. It brings historical point-of-sale data, MongoDB customer/product records, batch JSON, and Kafka order and inventory events into a governed Bronze, Silver, and Gold model.

The active bundle branch is **newupdated.feature**. The root README is project-maintained documentation. Databricks deployment resources are declared in **databricks.yml** and the YAML files under **resources/**.

## Architecture

~~~mermaid
flowchart LR
    POS[POS CSV and batch JSON] --> Landing[Unity Catalog landing volumes]
    Mongo[MongoDB Atlas] -->|extract only| Landing
    Kafka[Confluent Kafka] -->|available now drain| Landing
    Landing --> Bronze[Bronze: source-faithful Delta]
    Bronze --> Silver[Silver: typed, deduplicated, quality checked]
    Silver --> Gold[Gold: dimensions, facts and aggregates]
    Gold --> Reconcile[Reconciliation and data quality gate]
    Reconcile -->|pass| Snapshot[Atomic approved Gold snapshot]
    Reconcile -->|fail| Hold[Keep previous approved snapshot]
    Snapshot --> Views[Governed approved Gold views]
    Views --> Dashboards[AI/BI dashboards]
~~~

### Data layers

- **Landing** holds governed raw and synthetic inputs in Unity Catalog volumes. The bundle parameterizes catalogs and paths by environment.
- **Bronze** uses Auto Loader for landed files and Lakeflow streaming tables for Kafka-derived data. It retains source metadata and rescued data for investigation.
- **Silver** standardizes dimensions and facts, parses nested order JSON, deduplicates events, tracks customer history with SCD Type 2, and records rejected records in the silver.quarantine_bad_records table.
- **Gold** contains conformed dimensions, sales/returns/order/inventory facts, KPI aggregates, customer RFM segments, and product affinity results.
- **Operations** captures pipeline events, reconciliation outcomes, data quality results, job/task run metrics, and scoped cost estimates.

### Approved dashboard publication

The master job evaluates the current run and Lakeflow update in every target before publishing. The release gate requires:

1. A complete, non-stale set of current-run metrics.
2. At least a 99% data-quality pass rate.
3. Zero critical rule failures.
4. All four required source-to-Gold reconciliations to pass, with absolute unexplained variance below 0.01.

On a pass, the job writes the 16 dashboard source datasets together to the target's `ops.master_dashboard_snapshot` in one Delta overwrite. Dashboard-facing `gold.v_approved_*` views read from that snapshot and retain the configured row filters and financial masks. On a failed or missing gate, the hold path fails the run and leaves the prior approved snapshot in place.

DEV and PROD business dashboards and the TEST Sales & Profit, Customer Analytics, and Real-Time Orders dashboards read the approved views. The TEST Regional Manager dashboard uses its separately governed regional views. Set `dashboard_gold_prefix: v_approved_` only after a target's first gated run has provisioned its reporting views and published a snapshot. Viewer roles read through individual data permissions and need access to the views used by their dashboards.

## Workflows

### Master refresh

The existing maven_refresh bundle job is the daily batch and quality workflow. In DEV its dependency order is:

1. Preflight checks the workspace, target catalog, required landing inputs, and live source settings.
2. Unit tests run.
3. MongoDB extraction runs in extract_only mode.
4. Kafka is drained to ADLS using available_now.
5. The medallion Lakeflow pipeline updates Bronze, Silver, and Gold.
6. Operations tables and governed Gold objects are refreshed and verified.
7. Integration tests and source-to-Gold reconciliation run.
8. Metrics and run evidence are collected, including the current update's quality gate inputs.
9. Scoped cost collection and smoke/system checks run.
10. The 99% condition chooses approved publication or the hold-and-fail path.

Synthetic data generation stays in the manual setup/seeding notebooks. The master refresh does not reseed source systems.

### Independent live streaming workflow

DEV also defines a separate maven_live_streaming workflow and maven_live_kafka Lakeflow pipeline. The job drains Kafka, updates its streaming pipeline, checks quality and freshness, then publishes or retains the prior approved live snapshot. Its five-minute schedule is **paused**. The streaming pipeline and daily master are separate workflows; the master does not automatically start the five-minute job.

The [latest independent DEV streaming run](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/580092426108365/run/753333339516065) passed 949 of 967 record checks (**98.14%**) and held publication. Rejections included malformed JSON, missing order IDs, and invalid item quantities or prices. That run recorded freshness beyond the five-minute SLO.

## Environments and current configuration

| Target | Catalog | Runtime identity | Current source behavior |
| --- | --- | --- | --- |
| DEV | maven_dev | DEV deployer service principal | MongoDB extraction and Kafka drain are configured with the existing DEV database and topics. Live landings are written under the DEV landing volume. |
| TEST | maven_test | TEST deployer service principal | Bundle target is defined. It currently uses available landed inputs; environment-specific MongoDB and Kafka live-source names have not been provisioned in the bundle. |
| PROD | maven_prod | PROD deployer service principal | Bundle target is defined. It currently uses available landed inputs; environment-specific MongoDB and Kafka live-source names have not been provisioned in the bundle. |

The DEV bundle values are in databricks.yml. The MongoDB notebook writes extracted records below maven_dev.landing.synthetic_files/mongo_customers and mongo_products. The Kafka-to-ADLS notebook writes order and inventory files below kafka_online_orders and kafka_inventory_events, with checkpoints below maven_dev.landing._checkpoints/kafka_to_adls/. The medallion pipeline reads the catalog's configured landing volume.

TEST and PROD must receive their own Mongo database, Kafka topics, Key Vault-backed scope bindings, landing paths, and checkpoint locations before the same live-source behavior is enabled there. Do not point those targets at the DEV database or topics.

The daily master is configured for 7:00 a.m. IST. The master, five-minute streaming workflow, and SQL alert schedules are paused. Manual runs still start compute and can consume Azure credits. The single-node policies and immediate pipeline shutdown limit idle compute. The cost alert uses estimated list prices.

## Tests and verification

Tests live under test/:

- test/unit_test/ checks transformation, parsing, seeding utility, and release-gate logic.
- test/integration_test/ checks data contracts and source-to-Gold reconciliation.
- test/smoke_test/ checks the deployed workspace and dashboard-facing outputs. It invokes test/system_test/system_checks.py for system-level checks.
- test/system_test/ contains the reusable system assertions called by the smoke task.

The DEV master job runs unit, integration, smoke, and system checks as part of its DAG. TEST/PROD execution and live-source integration should be recorded separately; a target's presence in databricks.yml does not by itself prove that the target has been deployed or passed its tests.

The South West TEST persona was previously checked by the user: the Regional Manager dashboard showed South West rows only and hid profit. This is a viewer-level TEST observation; the DEV run's governance task is not a substitute for repeating persona checks in every target.

## Latest DEV run

The latest full DEV master run recorded for this README is [run 512603683390401](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/186323462572210/run/512603683390401), on 20 December 2026 UTC. It ended with SUCCESS. All 14 required final task outcomes passed: preflight, unit tests, Mongo extraction, Kafka drain, the medallion update, operations bootstrap, governance verification, integration tests, metrics collection, runtime evidence, scoped cost collection, smoke/system checks, the quality gate, and approved Gold publication. The false gate branch was excluded.

That run followed a preflight repair after the DEV service principal lacked the needed landing/checkpoint volume privileges. The permissions were applied and the same run was repaired; no second run was started for the repair.

The Kafka drain task succeeded, but no new Kafka records were available to land during that run. The job therefore proves that the configured drain, pipeline, tests, gate, and dashboard publication completed. It does **not** prove that a newly produced Kafka event became visible on a dashboard. To capture that evidence, produce a known event, run the workflow, and verify its event time through to the approved dashboard dataset.

## Repository map

~~~
.
├── databricks.yml                 # Bundle entry point and DEV/TEST/PROD targets
├── resources/                     # Jobs, pipelines, dashboards, alerts, compute policies,
│   ├── jobs.yml                   # and operational/gate notebooks and SQL
│   ├── pipelines.yml
│   ├── live_streaming.yml
│   └── notebooks/ and sql/
├── src/
│   ├── bronze/                    # Auto Loader and Kafka ingestion
│   ├── silver/                    # Standardization, CDC, JSON parsing and quarantine
│   ├── gold/                      # Star schema, aggregates and reconciliation
│   ├── ops/                       # Operational metrics collection
│   └── setup/                     # Bootstrap and manual source seeding/extraction
├── dashboard/                     # Source AI/BI dashboard definitions
├── governance/                    # Unity Catalog policy and persona examples
└── test/
    ├── unit_test/
    ├── integration_test/
    ├── smoke_test/
    └── system_test/
~~~

resources/source_manifest.json fingerprints the supplied project archive and its source files. The maintained root README is deliberately treated as a documentation overlay by resources/prepare_bundle.py; this lets the project README evolve without changing the archived src or invalidating the recorded unit-test source version. The README is excluded from workspace file sync.

## Validate, deploy, and run

Prerequisites are a configured Databricks CLI profile for the workspace, access to the selected target's service principal and Unity Catalog objects, and the existing project catalogs, schemas, volumes, secret scope, and warehouse.

From the repository root:

~~~powershell
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle summary -t dev
databricks bundle run maven_refresh -t dev
~~~

Use -t test or -t prod only after confirming that target's access grants and landed inputs. Deploying a bundle updates Databricks resources; running a job starts compute. Review the target and schedules before deploying so a paused schedule stays paused.

## Operations and recovery

- Job and pipeline failure notifications are configured in the bundle.
- SQL alerts are defined for job/pipeline health, data quality, quarantine, freshness, and estimated daily cost. Their schedules are paused, so they need to be deliberately enabled before periodic alert evaluation is expected.
- Resource tags include project, environment, owner, cost center, developer, branch, management source, and workflow role.
- A failed quality gate preserves the previous approved dashboard snapshot. Inspect the failed task and current pipeline event log, fix the cause, and use Repair Run where possible so successful upstream tasks are not needlessly repeated.
- To roll back job or pipeline definitions, redeploy the known-good Git revision for the same bundle target. Data recovery is separate: use Delta history/restore for managed Delta tables where appropriate, and replay or refresh pipeline state only after assessing checkpoint and downstream effects.

## Known limitations and follow-up

1. TEST and PROD each use their own landed inputs. Separate MongoDB databases and Kafka topics have yet to be provisioned for those targets.
2. The latest DEV run had no new Kafka event to trace through Gold to a dashboard.
3. Master, five-minute streaming, and SQL-alert schedules are paused. No periodic refresh or alert evaluation should be expected until they are enabled.
4. A five-minute trigger interval is not proof of five-minute event-to-dashboard freshness. Measure event time through to queryable approved output during a live demo.
5. The cost threshold is based on captured public list prices and scoped Databricks usage. It excludes separate Azure charges and cannot stop spend.
6. The first gated runs passed in [TEST](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/383671616336212/run/203328964720790) and [PROD](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/70319650891858/run/998507626366408). Both reported **99.34%** data quality and four successful financial reconciliations.
