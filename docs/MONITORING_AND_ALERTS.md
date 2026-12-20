# Monitoring and alerts

These definitions belong to `newupdated.feature`, workspace `7405611654917779`, bundle `maven_market_updated`.
They add operational configuration without changing any supplied `src` notebook or transformation.

## What the bundle manages

| Category | Mechanism | State after deployment |
| --- | --- | --- |
| Job failure | Native `email_notifications.on_failure` on every bundle job | Enabled for explicitly started runs |
| Pipeline failure | Native update/fatal-update/flow failure notifications | Enabled for explicitly started updates |
| Failed jobs/pipelines | SQL alert over governed run metrics and the published event log | Schedule PAUSED |
| Data quality | SQL alert for pass rate below 99%, critical failures, missing evaluations or unexplained reconciliation variance >= 0.01 | Schedule PAUSED |
| Streaming freshness | SQL alert for two successive observed samples above 300 seconds; absent/stale monitoring is explicit | Schedule PAUSED |
| Quarantine | SQL alert for distinct active quarantine records above `quarantine_record_threshold` (default 0) | Schedule PAUSED |
| Dashboard data freshness | SQL alert when a completed pipeline/quality snapshot is missing or older than 900 seconds | Schedule PAUSED |
| Cost | SQL alert for tagged, estimated Databricks daily list-price usage above USD 5, or missing price coverage | Schedule PAUSED |

The paused SQL schedules do **not** provide active ongoing detection. Enable them only for a funded monitoring/demo window. Their queries use warehouse `88267ce6d68e6365`; an unpaused evaluation can start the warehouse. Native failure notifications do not require a separate polling warehouse.

The dashboard freshness alert monitors the data and its quality snapshot. It does not certify every visual, browser auto-refresh, cached result or viewer permission. A scheduled dashboard refresh is separate; none is enabled by this bundle. A dashboard subscription is a report-delivery feature, not a universal visual-error alert.

The quarantine threshold is a review threshold. Intentional TEST defects are expected to produce quarantined rows; this is different from a critical rule failure or an overall pass-rate breach. SQL alerts notify the configured owner and notify again on recovery. The default recipient is `anshmittal1323@gmail.com`; override `notification_emails` and `alert_subscriptions` in environment-specific bundle variables for other recipients.

Cost uses signed billing usage quantities from `system.billing_by_principal.usage`, a deployment snapshot of public Azure USD list prices, current workspace, `project=maven_market` and the selected environment tag. It excludes separately billed Azure VMs/storage/network and contracted discounts. Zero available billing rows mean **NO_USAGE_OR_DELAYED_TELEMETRY**, not proof of zero spend. USD 5 is an editable demonstration threshold, not the Azure trial balance or a hard spending cap. Storage and other Azure services can incur costs even when Databricks compute is stopped.

## Telemetry and cadence

`maven_observability` bootstraps the supplied operations tables, executes the unchanged collector, then runs `dabs/notebooks/runtime_evidence.py`. Its 15-minute schedule is PAUSED. The adapter chooses pipeline states by event timestamp rather than lexical `MAX(state)` and captures current bundle job runs through the Jobs API. It changes operations metrics only.

The published event log is `${catalog}.ops.event_log_maven_medallion_pipeline`. Each pipeline has its own catalog and actual resource ID. It contains update IDs, update progress, flow progress and emitted expectations. `ops.dq_rule_results` and `ops.dq_quarantine` keep evaluation counts and distinct rejected records separate; `ops.reconciliation_results` stores the supplied financial checks. A zero evaluation denominator remains missing telemetry.

Current runs are recorded as running until an authoritative terminal result exists. The adapter does not label its own unfinished parent job successful. A later collection updates the terminal state. System tables can lag behind the Jobs API/published log; native failure notifications provide immediate resource-level detection. The source collector also contains custom audit proxies; do not describe all its rows as native Lakeflow expectation evaluations.

The unchanged source's daily-status view is a simplified 07:00 comparison and does not model every paused trigger or a resource-specific missed-run grace period. Do not treat its `MISSED_OR_NOT_STARTED` label as an incident while trial schedules are intentionally paused. Full missed-schedule/persona/incident-recovery demonstrations require separate evidence.

Runtime principals need SELECT on their own operations/event-log and Silver/Gold inputs, CAN_USE on the existing warehouse, and the default access to permission-filtered system views. Jobs API and the published event log avoid a requirement for broad `system.lakeflow` grants. A SQL task on the warehouse joins the filtered usage view to `ops.dabs_list_price_snapshot`; the unchanged source collector can skip inaccessible direct system tables. Refresh `dabs/data/azure_list_prices.json` from public list-price metadata before it is 30 days old; the cost alert reports stale/missing price coverage. The optional administrator grant script is only needed to enable the source collector's direct unfiltered-system-table path, not the DAB fallback. A system-table restriction must be reported as unavailable telemetry, never replaced with a fabricated successful result. SQL alert query execution and notification delivery are distinct checks.

## Attribution tags

Jobs, pipeline and compute carry `cost_center=retail_analytics`, `dev=anshmittal1323`, `environment=<target>`, `managed_by=dab`, `owner=data_engineers`, `project=maven_market`, `branch=newupdated.feature`, and a workload-specific `workflow_role`.

The `dev` tag identifies the developer, as in the supplied screenshot; `environment` identifies DEV/TEST/PROD. `workflow_role` distinguishes master orchestration, pipeline, source seeding/ingestion, unit/integration/smoke tests and observability. `owner` is an attribution label; it does not create a Databricks group or grant permissions. Unsupported tag fields are not added to dashboard/SQL-alert resources; those resources are identified by target names and bundle folders.

The permission-filtered views require a compatible SQL warehouse/runtime. The bundle uses the existing serverless SQL warehouse for that task rather than querying these views on DBR 17.3 Jobs compute. Actual task execution must verify access; metadata existence alone is not a functional pass. Billing days are UTC.

Refresh the public price snapshot with `python tools/refresh_price_snapshot.py` using an authorized metadata-reader profile and the CLI on PATH. `--check` is offline. Commit the refreshed snapshot before deployment; offline bundle checks reject snapshots older than 30 days. This operation may start the SQL warehouse but does not retrieve/export account IDs or billing usage.
