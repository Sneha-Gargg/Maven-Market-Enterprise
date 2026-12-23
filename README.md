# Maven Market Enterprise Lakehouse

Maven Market is a retail analytics platform on Azure Databricks. It combines store sales files, MongoDB customer and product records, and Kafka order and inventory events into governed data for AI/BI dashboards.

A quality gate checks every master job run. Only data that passes reaches the approved views behind the business dashboards.

| Area | Technology |
| --- | --- |
| Storage and governance | Delta Lake, Unity Catalog, Azure Data Lake Storage |
| Ingestion | Auto Loader, MongoDB Atlas, Confluent Kafka |
| Transformation | Lakeflow Declarative Pipelines, PySpark, SQL |
| Orchestration | Lakeflow Jobs |
| Deployment | Declarative Automation Bundles (formerly Databricks Asset Bundles), GitHub Actions |
| Reporting | Databricks AI/BI dashboards and SQL alerts |

**Contents:** [Status](#current-status) · [Architecture](#architecture) · [Quality gate](#quality-gate-and-publication) · [Workflows](#workflows) · [Dashboards](#dashboards) · [Governance](#governance-and-security) · [Environments](#environments) · [CI/CD](#cicd) · [Run it](#validate-deploy-and-run) · [Tests](#tests) · [Repository](#repository-map) · [Operations](#operations-and-recovery) · [Limitations](#known-limitations)

## Current status

Latest successful master runs as of 23 December 2026:

| Target | Run | Tasks passed | Data quality | Critical failures | Reconciliations passed |
| --- | --- | --- | --- | --- | --- |
| DEV | [1091622956417771](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/186323462572210/run/1091622956417771) | 14 of 14 | 99.15% | 0 | 4 of 4 |
| TEST | [458515743888482](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/383671616336212/run/458515743888482) | 12 of 12 | 99.33% | 0 | 4 of 4 |
| PROD | [374814042959614](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/70319650891858/run/374814042959614) | 12 of 12 | 99.38% | 0 | 4 of 4 |

Unexplained financial variance was 0.00 in all three runs. Run links require access to the Databricks workspace.

- `main` is the active branch. The first release tag is `maven-market-v1.0.0`.
- The dashboard fixes merged after that release (#20 and #21) are not yet in the deployed bundle dashboards.
- All job and alert schedules are paused to control cost.

## Architecture

~~~mermaid
flowchart LR
    POS[POS CSV and batch JSON] --> Landing[Unity Catalog landing volumes]
    Mongo[MongoDB Atlas] -->|extract, DEV| Landing
    Kafka[Confluent Kafka] -->|drain, DEV| Landing
    Landing --> Bronze[Bronze: source data]
    Bronze --> Silver[Silver: cleaned and checked]
    Silver --> Gold[Gold: facts, dimensions, aggregates]
    Gold --> Gate{Quality gate}
    Gate -->|pass| Snapshot[Approved snapshot]
    Gate -->|fail| Hold[Keep previous snapshot]
    Snapshot --> Views[Governed approved views]
    Views --> Dashboards[Business dashboards]
~~~

| Layer | Purpose |
| --- | --- |
| Landing | Holds incoming files in Unity Catalog volumes. |
| Bronze | Loads files with Auto Loader. Keeps source metadata and rescued data for investigation. |
| Silver | Standardizes types, parses order JSON, removes duplicates and tracks customer history with SCD Type 2. Rejected records go to `silver.quarantine_bad_records`. |
| Gold | Provides dimensions, sales, returns, order and inventory facts, aggregates, RFM customer segments and product affinity. |
| Operations (`ops`) | Stores pipeline events, quality results, reconciliations, run metrics and cost estimates. |

## Quality gate and publication

The master job publishes only when all of these are true:

1. The metrics are complete and belong to the current run.
2. At least 99% of data quality checks pass.
3. No critical rule fails.
4. All four source-to-Gold reconciliations pass, with unexplained variance below 0.01.

**On a pass,** 16 datasets are written together to `ops.master_dashboard_snapshot`. The `gold.v_approved_*` views read from this snapshot and keep the configured row filters and financial masks.

**On a failure,** the job run fails and the previous approved snapshot stays in place.

## Workflows

### Master job: `maven_refresh`

| Step | Task | What it does |
| --- | --- | --- |
| 1 | `preflight` | Checks the workspace, catalog, landing files and settings. |
| 2 | `unit_tests` | Runs the unit tests. |
| 3 | `extract_mongodb` | Extracts customers and products. **DEV only.** |
| 4 | `drain_kafka` | Lands available Kafka events. **DEV only.** |
| 5 | `medallion` | Updates Bronze, Silver and Gold. |
| 6 | `bootstrap_ops` | Prepares operations tables, Gold policies and the semantic sales view. |
| 7 | `verify_gold_governance` | Checks that filters and masks are attached. |
| 8 | `integration_tests` | Checks data contracts and reconciles sources to Gold. |
| 9 | `collect_metrics` | Records quality results. |
| 10 | `runtime_evidence` | Records run results and evaluates the gate inputs. |
| 11 | `collect_scoped_cost` | Records estimated project cost. |
| 12 | `smoke_tests` | Runs smoke and system checks. |
| 13 | `check_dq_pass_rate_gate` | Stops the run if the gate has not passed. |
| 14 | `publish_approved_gold` | Publishes the approved snapshot. |

The schedule is 7:00 a.m. IST and is paused. The job does not generate test data. Data generation is a separate manual step in `src/setup/seeding_scripts/`.

### Live streaming job: `maven_live_streaming`

This DEV-only job reads Kafka, updates its own pipeline, checks quality and freshness, then publishes or keeps the previous live snapshot. Its five-minute schedule is paused, and the master job does not start it.

The [latest run](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/580092426108365/run/753333339516065), on 20 December 2026, passed 949 of 967 record checks (98.14%). This is below the 99% gate, so nothing was published.

## Dashboards

| Dashboard | What it answers |
| --- | --- |
| 01 Sales and Profit | How do revenue, profit, margin and growth compare by region, store and product? |
| 02 Customer and Product Analytics | Who buys, how much do they spend, and do they return? |
| 03 Real Time Orders | What is happening with online orders, inventory and promotions? |
| 04 Regional Manager | How is each region performing? Row filters limit managers to their region. |
| 05 Data Quality | Which rules failed, what was quarantined, and do the totals reconcile? |
| 06 Jobs and Pipelines Monitoring | Which jobs and pipelines succeeded, failed or slowed down? |
| 07 Governance and Security | Who has access, which tables have policies, and what do the audit logs show? |
| 08 Maven Cost Monitoring | Which workloads cost the most, and did spend exceed the daily threshold? |
| 09 Returns Analysis | What is returned, why, and which products matter most? |

Reading the dashboards:

- The source files in `dashboard/` open directly against DEV. The bundle deploys dashboards 01 to 08. Dashboard 09 is available only from the Git folder.
- Data changes when a job publishes. Refresh the dashboard to load it.
- The live order cards in 03 show 0 until the live streaming job publishes orders.
- Dashboard 06 does not include event logs from the live streaming pipeline.
- Costs in 08 are estimates at list price. They exclude separate Azure charges.

### Changing a dashboard

CI compares dashboards 01 to 08 with reviewed file hashes. When you change one:

1. Update its file in `dashboard/`.
2. Update its hash under `REVIEWED_HASHES` in `resources/prepare_bundle.py`. The keys use the original file names, so match by number. Dashboards 04 and 07 have no entry yet, so add one using the name in `resources/source_manifest.json`.
3. Run `python resources/prepare_bundle.py` to regenerate `resources/dashboards.yml`.
4. Commit all changed files together.

Do not edit `resources/dashboards.yml` by hand.

## Governance and security

- **Access:** account groups control access for administrators, engineers, analysts, executives and regional managers.
- **Row filters:** regional managers see their own region, and customer data is filtered by country.
- **Column masks:** customer contact details, product cost and profit are hidden from users without permission.
- **Job identities:** each target runs as its own service principal.
- **Secrets:** DEV source credentials come from a Key Vault-backed secret scope. GitHub deployments use short-lived OIDC logins. CI scans the source, governance and bundle files for secrets.

The setup and persona demonstration notebooks are in `governance/`. An administrator runs them separately from the bundle.

> [!IMPORTANT]
> Filters and masks must recognize each target's job service principal. Otherwise, the job can read zero rows or masked values. After changing governance, run the master job and check `verify_gold_governance` before releasing.

## Environments

| Target | Catalog | Bundle mode | Deployed by | Source data |
| --- | --- | --- | --- | --- |
| DEV | `maven_dev` | development | Bundle CLI | Landed files, MongoDB and Kafka |
| TEST | `maven_test` | production | GitHub Actions | Landed files |
| PROD | `maven_prod` | production | GitHub Actions | Landed files |

All targets share one Databricks workspace. They are separated by catalog, service principal and deployment path. Do not connect TEST or PROD to the DEV MongoDB database or Kafka topics.

## CI/CD

~~~mermaid
flowchart LR
    PR[Pull request] --> Validate[Validate bundle]
    Validate --> Main[Merge to main]
    Main --> Tag[Release tag]
    Tag --> Test[Deploy and run TEST]
    Test --> Approval[Reviewer approval]
    Approval --> Prod[Deploy and run PROD]
~~~

| Workflow | Purpose |
| --- | --- |
| `validate-bundle.yml` | Scans for secrets, checks generated dashboards, runs unit tests, and validates the DEV and TEST bundles. |
| `deploy-paused-bundle.yml` | Controls promotion from TEST to PROD. |
| `deploy-target.yml` | Plans, deploys, checks and runs one target, then saves the reports. |

- A `maven-market-v*` tag starts a release when the repository variable `MM_ENABLE_PROD_DEPLOYMENTS` is `true`.
- A push to `main` deploys to TEST only when `MM_ENABLE_TEST_CI` is `true`.
- A deployment stops if its plan would create, delete or replace a resource.
- PROD requires independent reviewers in the GitHub `production` environment.

## Validate, deploy and run

You need Databricks CLI 1.32.0 or later (below 2.0.0), Python 3.11, a configured CLI profile, and access to the target's catalog, service principal, secret scope and SQL warehouse.

From the repository root:

~~~powershell
python resources/prepare_bundle.py
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run maven_refresh -t dev
~~~

Use this for DEV. Release TEST and PROD through GitHub Actions. Running a job starts compute and can add Azure charges, even when its schedule is paused.

## Tests

| Folder | What it checks |
| --- | --- |
| `test/unit_test/` | Transformations, parsing, seeding helpers and release rules |
| `test/integration_test/` | Data contracts and source-to-Gold reconciliation |
| `test/smoke_test/` | Deployed tables and reporting outputs |
| `test/system_test/` | System checks used by the smoke tests |

Unit tests run in CI and in the master job. The other tests run in the master job against the selected target.

## Repository map

~~~text
.
├── .github/workflows/      CI/CD workflows
├── databricks.yml          Bundle entry point, variables and targets
├── resources/              Jobs, pipelines, compute, alerts and dashboards
│   ├── notebooks/          Checks, evidence and publication
│   └── sql/                Cost, live publication and policy SQL
├── src/
│   ├── bronze/             File and Kafka ingestion
│   ├── silver/             Cleaning, history and quarantine
│   ├── gold/               Facts, dimensions, aggregates and RFM/affinity
│   ├── ops/                Metrics, benchmarks and quarantine replay
│   └── setup/              Bootstrap, data generation and extraction
├── dashboard/              Nine dashboard source files
├── governance/             Policy setup and persona demonstration
├── test/                   Unit, integration, smoke and system tests
└── docs/                   Design documents and runbook
~~~

## Documentation

- [Business problem and architectural decisions](<docs/01 Business Problem Architectural Decisions and Platform Standards.pdf>)
- [Platform architecture and source-to-target diagrams](<docs/02 Platform Architecture and Source to Target Diagrams.pdf>)
- [Data contracts, data dictionary and metric definitions](<docs/03 Data Contracts Complete Data Dictionary and Metric Definitions.pdf>)
- [Cost model, performance and Well-Architected review](<docs/04 FinOps Cost Model Performance and Well Architected Review.pdf>)
- [Basket affinity and dynamic RFM](<docs/05 Retail Decision Intelligence Basket Affinity and Dynamic RFM.pdf>)
- [Genie, Lakehouse Monitoring and Delta Sharing](<docs/06 Extended Databricks Capabilities Genie Lakehouse Monitoring and Delta Sharing.pdf>)
- [Architecture and engineering dossier](<docs/Maven Market Enterprise Architecture and Engineering Dossier.pdf>)
- [Operations and architecture runbook](docs/OPERATIONS_AND_ARCHITECTURE_RUNBOOK.md)

## Operations and recovery

- **Failed quality gate:** the previous approved data stays available. Find the failed rule in dashboard 05, fix the cause, then use **Repair run** or start a new run.
- **Failed task:** open the run from dashboard 06. **Repair run** repeats only the failed and dependent tasks.
- **Bad deployment:** redeploy a known-good Git revision. This restores definitions, not data.
- **Bad data:** use Delta history or restore where appropriate. Check pipeline checkpoints and downstream tables first.
- **Alerts:** six SQL alerts cover job or pipeline failures, data quality, streaming freshness, quarantine, dashboard freshness and daily cost. Their schedules are paused.

## Known limitations

1. TEST and PROD use landed files. They do not have their own MongoDB databases or Kafka topics.
2. The live streaming job has not passed its quality gate, so five-minute event-to-dashboard freshness is unproven.
3. With schedules paused, data refreshes only after a manual or release run, and alerts do not evaluate.
4. Unity Catalog setup and governance notebooks run outside the bundle. Verify TEST and PROD policies before the next release.
5. All environments share one workspace, and the bundle is stored under a user folder. A shared deployment folder would be more robust.
6. The daily cost threshold ($5) sends notifications only when its alert is enabled. It cannot stop spending.
