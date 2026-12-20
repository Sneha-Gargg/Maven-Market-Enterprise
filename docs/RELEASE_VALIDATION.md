# DEV/TEST DAB release validation — 20 December 2026

Status: **configuration deployed; end-to-end execution is still incomplete**. This record distinguishes actual successful checks from pending work. It does not certify the complete capstone's dashboard/persona/governance requirements.

## Configuration and source integrity

- Branch: `newupdated.feature`; workspace: `7405611654917779`.
- All 45 supplied ZIP files retain their original SHA-256 hashes, including every `src` notebook, the supplied tests and original dashboard exports.
- Offline official-CLI-schema, widget/task-graph, isolation, tag, bounded-compute and paused-trigger checks pass for DEV, TEST and PROD. The Databricks CLI validates all three targets. PROD has not been deployed or executed.
- DEV and TEST definitions are deployed. DEV reuses pipeline `8495d97b-046e-4893-a7b5-c451b7b46fe4`; TEST has separate pipeline `7e975b0d-0f84-47fd-8ee5-7fa7c1106be0`.
- Each deployed environment has one triggered pipeline, two bounded compute policies, eight dashboard definitions and six PAUSED SQL alerts. DEV has six Jobs; TEST has seven because its independent integration rerun job is optional. The master already includes final smoke/integration checks, so independent test jobs need not also execute.

## Execution evidence

| Check | DEV | TEST |
| --- | --- | --- |
| Preflight and unchanged source unit tests | PASS in master run `825967083316839` | Pending master execution |
| Normal incremental medallion update | COMPLETED: `6c20bfc9-7bc9-4b21-8841-b5f2a57f9183` | Not yet executed |
| Expected medallion table existence | 48/48 present, verified through UC metadata | 0/48 before first execution |
| Unchanged Bronze verification | PASS after correcting the optional demo parameters | Pending; both optional demo gates remain enabled |
| Unchanged Silver verification | PASS | Pending |
| Gold/reconciliation/RESTORE verification | Initial Dedicated-compute attempt rejected streaming-table `DESCRIBE HISTORY`; Standard single-node mode is deployed. Retry could not start because Azure regional quota was occupied. | Pending |
| Row counts, full telemetry/cost collector and final smoke/integration | Pending downstream of Gold | Pending |
| Scoped SQL monitoring access as runtime service principal | PASS: run `810416281903488` | PASS: run `1019058913231646` |
| Alert query execution and deployed dashboard query smoke | Pending populated operations telemetry | Pending pipeline execution |

The DEV master is [run 825967083316839](https://adb-7405611654917779.19.azuredatabricks.net/jobs/186323462572210/runs/825967083316839?o=7405611654917779). Passed tasks are preserved when repairing failures; successful units and pipeline updates are not repeated just to resume downstream verification. The latest attempted repair was `577237686111578`, which failed during compute creation with `AZURE_QUOTA_EXCEEDED_EXCEPTION`: limit 4 cores, current usage 4, additional required 4. The separate operator-managed `trainingcluster` was running; it was not stopped without approval.

The SQL access smokes use `system.billing_by_principal.usage` as the respective runtime principal. Their zero visible usage rows indicate no available/delayed telemetry, not proof of zero charges. No broad unfiltered system grants were successfully applied. The unchanged collector can retain its own permission fallbacks; the DAB adapter uses the published pipeline event log, Jobs API and public Azure list-price cache, with scoped SQL usage collection on the warehouse.

## TEST fixture and recovery evidence

TEST contains a captured, hash-verified snapshot of 21 DEV landed files (10,808,480 bytes) in twelve independent TEST folders. Two TEST-only edge-case files add duplicate events, optional JSON fields, malformed/missing JSON, invalid quantities and empty/null arrays. Two original source-generated demonstration files are staged in TEST's inactive `test_drops` folder. The TEST master records the baseline schema, releases the demo files, then updates the **same TEST pipeline** incrementally before verifying evolved/rescued rows. Existing files must match hashes; staging does not overwrite unrelated target data.

This proves landed-file ingestion only after the TEST master succeeds. Independent TEST MongoDB/Kafka connectivity and TEST seeding/extraction are not yet demonstrated or silently redirected to DEV. Raw archives are not changed by this staging.

The user-approved DEV checkpoint recovery retained managed backups `maven_dev.ops.dabs_recovery_20261220_customers_scd2` (10,281 rows) and `maven_dev.ops.dabs_recovery_20261220_inventory_events` (872 rows). Both backups must remain. The older inventory events are retained in the backup because they are absent from current inputs; the active table was rebuilt from current inputs as explicitly approved.

## Remaining external and release checks

1. Free the trial subscription's four-core quota, resume DEV Gold and downstream tasks, and save a successful master result. Then execute the TEST master and verify all original verifiers, deterministic acceptance checks and table counts.
2. Run the six deployed alert queries in each populated environment and smoke-check dashboard query bindings. Keep all SQL-alert schedules PAUSED. Configuration of a recipient is not proof of delivered email; no delivery claim is made.
3. Confirm tag/run-as/paused settings and terminate DAB compute after verification. The pre-existing Gold schemas inherit Predictive Optimization `ENABLE` from the metastore; paused workflow schedules do not disable that separate maintenance setting. It has not been changed by the bundle. The supplied Gold verifier attempts to enable it as a project requirement.
4. Configure and verify GitHub environments/secrets/protection, default-branch workflow availability and an actual Actions release run as described in `CI_CD_SETUP.md`. The connected GitHub API currently returns 404 for repository metadata, so repository settings and cloud CI results cannot be certified through that connection. Git-based branch publishing is separate.
5. Runtime principals were given broad workspace-admin/compute entitlements by the owner. Least-privilege/persona testing is not proven by successful deployment, and those owner-supplied memberships were not revoked.

No PROD workload is authorized by this DEV/TEST release. Neither bundle deployment nor paused schedules establish a hard Azure spending cap.
