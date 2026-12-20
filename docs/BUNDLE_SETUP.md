# DAB deployment and verification runbook

This bundle belongs to **`newupdated.feature`** in `Sneha-Gargg/Maven-Market-Enterprise`, for workspace `7405611654917779` at `https://adb-7405611654917779.19.azuredatabricks.net`.

All 45 supplied ZIP files remain unchanged, including every `src` file, original tests, README, governance scripts and dashboard exports. `dabs/source_manifest.json` records their SHA-256 hashes and source commit `6100a7c4d0e2bf873e1f48237b74f9c38e2d4a08`. Added DAB helpers/configuration live outside `src`.

## Resources and execution order

Bundle name: `maven_market_updated`. Its stable deployment roots are `/Workspace/Users/anshmittal1323@gmail.com/.bundle/maven_market_updated/{dev|test|prod}`. The previous `maven_market_enterprise` / `dabs-demo` deployment is separate; its old jobs remain disabled/paused and are not an execution dependency.

| Resource key | Purpose |
| --- | --- |
| `maven_medallion` | The ten unchanged medallion notebooks; triggered pipeline, one four-core on-demand node, published event log. |
| `maven_job_compute` | DBR 17.3, single-node ephemeral Jobs policy, one active cluster per runtime principal, no autoscaling or instance pools. |
| `maven_pipeline_compute` | Separate Lakeflow-only (`cluster_type=dlt`) policy. Enables pipeline startup for the runtime principal without unrestricted cluster-creation entitlement. The managed pipeline runtime is not pinned to the Jobs runtime. |
| `maven_refresh` | Preflight -> unchanged source unit suite -> pipeline update -> ops bootstrap -> original Bronze/Silver verification -> original Gold reconciliation/restore demo -> row counts -> source telemetry collector -> DAB runtime adapter/public-price cache -> scoped SQL cost collection -> smoke. TEST also runs deterministic integration assertions. |
| `maven_ingest_once` | Mongo extraction and bounded Kafka `available_now` drain. One transient retry, no source overwrite. |
| `maven_seed_sources` | Four supplied seeders; no cleanup/bootstrap notebook. Requires explicit source-write confirmation; Kafka producer bounded to 15 seconds. |
| `maven_unit_tests` | Original Python test suite, with a launcher that supplies the actual workspace file root/module paths. |
| `maven_smoke_test` | Independent read-only medallion contract checks. |
| `maven_observability` | Operations bootstrap, collector and current-resource telemetry adapter; recurring schedule PAUSED. |
| `maven_integration_tests` | TEST-only re-verification of already populated tables, including O1001 counts 1/2/3, quantity 3, gross 320 and nonempty quarantine. Does not run the pipeline again. |
| Eight dashboards | Canonical requirement names, viewer credentials; generated environment/workspace/pipeline bindings. Returns Analysis is a page in Sales & Profit. |
| Six SQL alerts | Runtime failures, DQ/reconciliation, streaming freshness, quarantine, dashboard data freshness and estimated cost. Every SQL-alert schedule is PAUSED. |

The Gold source verifier intentionally creates/changes a managed scratch clone in `ops` for its existing RESTORE demonstration and creates a semantic view. Therefore the full verification workflow is not read-only. It does not delete landing/raw files or reset pipeline checkpoints. Unit, integration and quality assertion failures are not suppressed.

## Existing DEV pipeline migration

DEV is bound to the newly run native **`maven_medallion_pipeline`**, ID **`8495d97b-046e-4893-a7b5-c451b7b46fe4`**. Binding preserves its ID, table ownership association and published event-log name. Deployment points it to this branch's unchanged uploaded notebooks; it never creates a competing DEV pipeline over the same tables.

The existing pipeline ACL owner `kishorbankar481972@gmail.com` is explicitly preserved in the DEV target. The runtime identity is `sp_mm_dev_deployer`, not that owner. This avoids a metastore-admin-only owner transfer during DAB permission reconciliation. Runtime identities and resource ACL ownership are separate settings. The pipeline's displayed name gets the DEV bundle prefix; use its persistent ID when following prior links.

For a first deployment into this same workspace when state has not yet been bound:

```powershell
databricks bundle deployment bind maven_medallion 8495d97b-046e-4893-a7b5-c451b7b46fe4 -t dev -p maven-dev-deploy --auto-approve
```

Do not repeat binding after remote state already records the resource. Do not unbind/delete its tables or use full refresh merely to make deployment succeed.

## Prepare, validate, deploy and run

Use Databricks CLI 1.32.0 and Python 3.11 or later. In this local project the CLI executable is in the parent workspace's `.tools/databricks` folder; the commands below assume it is on PATH.

```powershell
python -m pip install -r requirements-bundle.txt
python tools/prepare_bundle.py
New-Item -ItemType Directory -Path reports -Force
databricks bundle schema > reports/bundle-schema.json
python tools/check_bundle.py --schema reports/bundle-schema.json

databricks bundle validate -t dev -p maven-dev-deploy
databricks bundle plan -t dev -p maven-dev-deploy
databricks bundle deploy -t dev -p maven-dev-deploy --auto-approve
databricks bundle run -t dev -p maven-dev-deploy maven_refresh

# After DEV passes, stage TEST inputs if needed, then deploy/run TEST.
databricks bundle validate -t test -p maven-dev-deploy
databricks bundle plan -t test -p maven-dev-deploy
databricks bundle deploy -t test -p maven-dev-deploy --auto-approve
databricks bundle run -t test -p maven-dev-deploy maven_refresh
```

All recurring schedules stay **PAUSED**, all job queues are disabled, and maximum concurrent runs is **1** so a manual run actually executes. The previous value 0 skipped all new runs. Pipeline continuous/development compute is disabled. Task/job timeouts are finite; deterministic verification/seeding does not retry automatically. The master workflow is bounded to 90 minutes. Its preflight/unit cluster and downstream validation cluster have separate keys, so a Jobs node need not sit idle throughout the pipeline update. Both are single-node: source units use Dedicated access mode, while downstream verifiers use Standard access mode because the supplied Gold notebook executes `DESCRIBE HISTORY` on a streaming table. The bounded Jobs policy permits only these two governed modes. Pipeline idle shutdown delay is explicitly zero. Deployment alone does not start the pipeline, Jobs compute or SQL warehouse. Direct pipeline starts and opening dashboards can still start compute.

These controls reduce idle consumption; they are not an Azure spending cap. Stop the SQL warehouse after manual checks, and confirm ephemeral job/pipeline clusters terminate. Do not unpause schedules as part of a routine deployment. PROD is defined/validatable but is not deployed by this DEV/TEST request.

## TEST integration data

The current TEST verification uses a **captured landing snapshot**. `tools/stage_test_inputs.py` reads DEV's 12 synthetic landing folders and creates byte-identical files under `maven_test.landing.synthetic_files`. It never writes DEV, original raw archives, checkpoints, MongoDB or Kafka. Spark metadata is excluded so TEST establishes its own independent ingestion state. Two additional TEST-only files exercise duplicate event IDs, an unknown optional field, malformed/missing JSON, invalid quantities and empty/null arrays; their hashes/case inventory are recorded separately. On resume, existing TEST files must hash-identically match; unrelated/different target data causes a hard stop.

```powershell
# Plan only; no remote writes.
python tools/stage_test_inputs.py --profile maven-dev-deploy --evidence-dir reports/test-fixture
# Explicit staging; creates only missing TEST directories/files.
python tools/stage_test_inputs.py --profile maven-dev-deploy --evidence-dir reports/test-fixture --apply
```

The deploying/operator identity needs read access to the captured DEV landing files and write access to TEST landing. The TEST runtime principal keeps its own-catalog rights; it is not granted DEV data access for this staging. The file manifest records provenance/hashes. Original Kafka topic metadata is retained to make the snapshot's origin honest.

The staging tool also captures the original seeder's `transactions_schema_evo.csv` and `kafka_rescued_data_demo.json` into TEST's inactive `test_drops` folder. The TEST master first loads the baseline, then a short single-node fixture task records that `loyalty_tier` was absent and releases these two files into TEST's watched folders. A second incremental update of the **same TEST pipeline** loads both evolved transaction IDs and the malformed Kafka envelope. The unchanged Bronze verifier then runs both optional demo gates with `YES`; final integration checks verify their actual rows and the captured baseline. Its temporary fixture cluster is not reused after the staging task, so it can terminate before the second pipeline update. Fixed names and hash comparisons make a repeated run idempotent. DEV/PROD keep these optional demonstration gates `NO` and receive no demo writes; all ordinary source verification gates still execute.

This run proves landed-file Auto Loader/JSON ingestion through Bronze/Silver/Gold and quarantine/reconciliation behavior in isolated TEST tables. It **does not** prove independent TEST MongoDB/Kafka connectivity. TEST source seeding/extraction requires provisioned `maven_market_test`, `online-orders-test`, `inventory-events-test`, TEST raw reference files and permitted source credentials. The shared Key Vault scope is owner-approved; sharing a scope does not create those external sources. The bundle must not silently fall back to DEV databases/topics.

Dirty data is intentionally part of integration testing: the existing seeded fixture contains malformed/invalid input, and successful verification means valid outputs pass, duplicates do not multiply facts, rejected records reach quarantine, PII is redacted, and O1001 still produces the expected result. Quarantined records are not the same unit as failed rule evaluations.

## Runtime identities and prerequisites

| Target | Catalog | Runtime service-principal application ID |
| --- | --- | --- |
| DEV | `maven_dev` | `e231da3c-411f-4e1a-81e7-21eb07daddf2` |
| TEST | `maven_test` | `c1abb3fe-0dd5-4cb1-a704-1e995184bb08` |
| PROD | `maven_prod` | `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8` |

Local deployment uses authenticated CLI user `anshmittal1323@gmail.com`, profile `maven-dev-deploy`. CI uses noninteractive OAuth M2M from protected GitHub environment secrets. The deploying identity needs Service Principal User on each selected run identity, access to the stable bundle root, and resource/policy management rights. Deployment is not the same as the runtime identity.

Catalogs, schemas, governed volumes, external locations/storage credentials and the shared secret scope `kv-pysparksurvivors3` already exist and are not recreated or redirected by this bundle. Runtime principals need USE CATALOG/SCHEMA, SELECT/MODIFY/CREATE TABLE/CREATE MATERIALIZED VIEW as relevant, appropriate landing/checkpoint volume rights, workspace file access, CAN_USE on the compute policy, and READ on the secret scope for source jobs. Monitoring uses the own-catalog published event log, Jobs API, permission-filtered billing usage and a public Azure price snapshot; it needs warehouse CAN_USE. Broad unfiltered system-table grants are optional for the original collector and are not required for the DAB fallback. PROD prerequisites remain a separate owner check.

DBR 17.3 is required for the supplied `try_to_date` expressions. The Lakeflow pipeline selects its runtime with `channel=CURRENT`; a Jobs `spark_version` does not change that managed runtime. See [SETUP_PATHS.md](SETUP_PATHS.md) for unchanged notebook widget values and existing storage paths.

## Dashboard deployment copies

`prepare_bundle.py` verifies the original source hashes, generates ignored per-catalog JSON copies, and generates `.generated/dashboard-resources.yml` from `dabs/dashboard_settings.yml`. Inline serialized dashboard values let DAB resolve the actual pipeline resource ID during deployment. Only catalog/workspace/pipeline/environment bindings are adapted; original exports remain unchanged. This removes the obsolete DQ pipeline ID and two old workspace IDs from deployed definitions.

Names are Sales & Profit, Customer Analytics, Real-Time Orders, Regional Manager, Data Quality, Jobs & Declarative Pipelines Monitoring, Governance & Security, and Cost & Operations, with target prefixes. Viewer credentials remain enabled (`embed_credentials: false`). The bundle does not create account personas or bypass missing RLS/masks. Correct deployment is not proof that every dashboard metric, widget or viewer requirement is satisfied; those require separate SQL/UI/persona evidence and any source corrections must be approved separately.

## Alerts, tags and CI/CD

See [MONITORING_AND_ALERTS.md](MONITORING_AND_ALERTS.md) for thresholds, units, recipients, telemetry latency and the distinction between configured and active alerts. The screenshot's attribution tags are applied to supported Jobs, pipeline and compute resources with this developer/target and workload-specific roles.

The offline validation workflow runs on pushes/PRs and checks unchanged source hashes, official CLI schema, widget wiring, task dependencies, isolation, tagged compute and paused schedules. The deployment workflow supports manual dispatch guarded by `MM_ENABLE_DEPLOYMENTS=true`; optional `execute_once` runs the DEV/TEST master workflow (including original units and smoke/integration). Its default is false to protect trial credits. It also implements automated TEST deploy/run on pushes to this branch, guarded by a separate `MM_ENABLE_TEST_CI=true` opt-in. Leave that variable unset/false while protecting trial credits; a push alone then runs offline checks only. PROD uses the GitHub `production` environment; configure required reviewers there before promotion. Merely including a workflow file does not prove that secrets, reviewer rules, protected branches or cloud CI have been configured/executed.

Required environment secrets: `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`. Configure them in the selected GitHub environment; never commit their values. Release artifacts record the deployment plan, verification log, bundle summary, validation schema and Git commit. The automatic TEST path uses the same protected TEST environment, source-integrity checks and orchestrator; it is configured in code but must be enabled and authenticated before it can be demonstrated. PROD dispatch also requires the separate `MM_ENABLE_PROD_DEPLOYMENTS=true` repository variable; keep it false for this DEV/TEST release. No automatic PROD deployment or execution is triggered by a push. See [CI_CD_SETUP.md](CI_CD_SETUP.md) for branch protection, credential permissions, GitHub plan/default-branch prerequisites and the required end-to-end evidence.

## Rollback and recovery

Review `bundle plan` before deploying. A normal redeploy should be idempotent and must not delete catalogs, volumes or pipeline tables. Preserve the DEV pipeline binding and owner override.

To roll back code/configuration, deploy a reviewed known-good **newupdated.feature bundle** commit to the same target and stable root. Do not redeploy the retired `dabs-demo` definitions over current tables. Redeploying does not undo table writes, source seeding, checkpoints, grants or ADLS changes. Data recovery is a separate, scoped Delta/backup/replay operation; rehearse it in TEST. Do not use `bundle destroy` to reset data, particularly for the bound DEV pipeline. Keep release/run/update IDs and source-integrity evidence with the deployment record.
