# DEV and TEST execution results

**Completed successfully on 18 December 2026.** The owner authorized DEV deployment, one DEV refresh with table verification, TEST deployment, and one TEST refresh with integration testing. PROD remains undeployed.

| Environment | Controlled run | Result | Verified medallion objects | Expectation pass rate | Critical failures |
| --- | --- | --- | --- | --- | --- |
| DEV | [124194390405517](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/951827335574476/run/124194390405517) | SUCCESS | 48 | 99.9987% | 0 |
| TEST | [728099896029688](https://adb-7405611654917779.19.azuredatabricks.net/?o=7405611654917779#job/404664645995238/run/728099896029688) | SUCCESS | 48 | 99.9980% | 0 |

Each environment has 12 Bronze, 15 Silver and 21 Gold objects. Metadata verified all 96 names, their environment-specific pipeline IDs and service-principal owners. Runtime smoke assertions passed: all objects exist, sales are nonempty, customer SCD2 has at most one active version per customer, and trusted product prices are present and positive. Gold reconciliation and the fail-closed quality gates passed in both environments.

## TEST integration acceptance

Task `integration_acceptance`, run `69361478579928`, completed SUCCESS inside the TEST refresh using the same job cluster. It executed the checked-in read-only integration notebook and verified, separately in Silver and Gold:

- `O1001`: one header, two order lines and three promotion rows.
- Total quantity 3 and gross order value 320 within the 0.01 tolerance.
- Nonempty Silver quarantine data, confirming the invalid-record path was exercised.

The standalone TEST integration job remains available and disabled; a second cluster/run was not needed for these assertions. Fixture preparation, preflight, Mongo extraction, Kafka draining, pipeline update, reconciliation, metrics collection, quality gate and smoke tasks all completed successfully before acceptance.

## Pipeline updates and resources

| Environment | Pipeline ID | Completed update |
| --- | --- | --- |
| DEV | `a9bc0327-21f9-4c58-887f-08455f8b7744` | `a22d80bf-aa0b-4d9c-8163-f5e5a2f336da` |
| TEST | `e26a96b3-fa8f-4c79-b608-acc8db531ba7` | `3f75f869-6092-4c44-a70a-1b46cfc02320` |

DEV retains its existing pipeline resource owner and all pre-existing medallion table IDs. Its run identity/table owner is `sp_mm_dev_deployer`. TEST has its own newly created pipeline and uses `sp_mm_test_deployer`. Runtime grants remain scoped as recorded in [DEV_ACCESS.md](DEV_ACCESS.md) and [TEST_ACCESS.md](TEST_ACCESS.md); the owner-applied broader human/group grants were preserved.

TEST job IDs: refresh `404664645995238`, streaming wrapper `447280419703136`, smoke `343293791947390`, unit `90167986524213`, standalone integration `908977158018525`. Dashboard IDs and raw evidence are retained locally in ignored `.databricks/predeploy-test/test_summary.json`.

## One Key Vault and separate TEST data

The owner's sole scope, `kv-pysparksurvivors3`, supplies connection credentials to both principals through READ-only scope ACLs. TEST explicitly opts into this shared scope. Database `maven_market_test`, topics `online-orders-test` / `inventory-events-test`, catalog `maven_test`, and physical landing/checkpoint storage remain separate from DEV. PROD has no shared-scope opt-in.

Existing synthetic reference files were copied into TEST's empty landing volume without overwriting or modifying DEV files. The guarded TEST-only initializer used stable document IDs, preserved unowned data, initialized its own Mongo fixtures/topics, and delivered exactly two bounded Kafka fixture messages. Its completion marker prevents repeating fixture generation. No collection/topic was cleared and no continuous producer was started. Secret values were used inside Databricks tasks and were not exposed in chat or committed to Git.

## Infrastructure correction and source release

DEV's first infrastructure attempt failed before notebook/data processing because `Standard_D4ds_v5` was unavailable in Central US. Repair `732993883577445` continued under the same parent run `124194390405517` using `Standard_D4ds_v7`; only the successful repair processed data. DEV's executed source was `3237cc5`; its paused metadata/files were subsequently aligned to the final source release without another data-processing run.

Final source release: `8acf6ac67b5badb54e5373f59818f776d9b088e8` on `dabs-demo`. [CI run 50243494026](https://github.com/Sneha-Gargg/Maven-Market-Enterprise/actions/runs/50243494026) passed both jobs, including 50 transformation tests and 13 quality/fixture safety checks. Strict TEST validation also verified its complete fourteen-task refresh DAG. DEV/TEST bundle files use restricted deployment folders, and the original DEV pipeline owner is explicitly preserved.

Policy `0003266E449FB261` allows job compute only: one four-core v7 node, zero workers, DBR 16.4, dedicated identity. Both controlled refreshes used an idempotent submission and a one-hour temporary timeout. Additional starts were disabled immediately after submission; the original 10,800-second configured timeouts were restored after completion.

## Confirmed protected end state

- All nine deployed jobs: `max_concurrent_runs: 0`, queueing disabled.
- All four daily/streaming schedules: PAUSED.
- No active job runs; both pipelines IDLE with completed updates.
- DEV job cluster `1218-064001-5n9hi4lc` and TEST cluster `1218-065846-0xqhis9o`: TERMINATED. The failed v5 cluster is also TERMINATED.
- Warehouse `88267ce6d68e6365`: STOPPED, existing 10-minute Auto Stop unchanged. It was not started for these tests.
- PROD was not deployed or executed.

The pause controls new processing, not storage charges or an Azure spending cap. Functional acceptance passed; continuous scheduling, load/SLO benchmarks and regional/PII viewer-persona testing were not performed.

## Evidence and reversal

Stored run exports provide the actual expectation pass rates above; API snapshots record task outcomes, table ownership and cleanup. Raw evidence, original settings, state and idempotency records remain locally under ignored `.databricks/predeploy-dev/` and `.databricks/predeploy-test/`; they are not authentication credentials or Git artifacts.

Code/configuration rollback does not undo these completed data writes, CDC history, Kafka/Mongo watermarks, checkpoints, grants or table ownership changes. Preserve the original DEV pipeline backup/binding. Review Delta/source recovery separately before undoing data. TEST Mongo fixtures/topics, copied files, UC objects, scope ACLs and the compute policy are not removed by deleting bundle jobs/dashboards. See [the initial DEV adoption/reversal record](DEV_DEPLOYMENT.md); no cleanup that deletes project data was executed.
