# Controlled DEV and TEST execution

The owner subsequently authorized: deploy DEV, execute one DEV refresh and verify tables, then deploy TEST and execute one refresh with integration testing. PROD remains outside scope. Schedules stay PAUSED and each job's zero-run limit is restored immediately after submission. Each controlled parent run is capped at one hour; normal configured timeouts are restored after completion.

## DEV

Parent run: `124194390405517`, job `951827335574476`. Its first infrastructure attempt could not allocate `Standard_D4ds_v5` in Central US; no notebook or pipeline data processing ran in that attempt. The restricted Jobs policy and bundle were updated to the same-size `Standard_D4ds_v7` family previously used in the workspace. Repair `732993883577445` continues within the same parent run. Results are pending.

Policy `0003266E449FB261` permits job compute only: one four-core v7 node, zero workers, DBR 16.4, dedicated identity. The DEV and TEST principals have CAN_USE. READ access to the existing Key Vault-backed scope was granted for the authorized runs; tools did not fetch secret values.

## TEST setup

The owner confirmed only one Key Vault/scope exists. TEST therefore explicitly opts into the existing `kv-pysparksurvivors3` connection-secret scope. Its data namespaces remain separate: Mongo `maven_market_test`, topics `online-orders-test` and `inventory-events-test`, catalog `maven_test`, and physical storage under `landing/test`/`uc-test`. PROD has no shared-scope opt-in.

The owner granted the TEST service-principal User role and granted catalog authority to the CLI Gmail account. The reviewed nine-object grants were then applied directly to `sp_mm_test_deployer`. See [TEST_ACCESS.md](TEST_ACCESS.md). Existing synthetic reference files were copied into TEST's previously empty landing volume without overwriting or modifying DEV files.

TEST's refresh adds a guarded fixture-preparation task before preflight. It initializes only the named TEST Mongo database and topics, preserves existing unowned data, uses stable document/event IDs, and writes a completion marker. It publishes exactly two bounded Kafka fixture messages; it does not start a producer loop or clear any collection/topic. Subsequent TEST refreshes skip fixture generation once its marker exists. TEST's integration assertions run after smoke checks on the same job cluster, avoiding a separate integration cluster. The standalone integration job remains available and disabled.

Local checks currently pass: seven quality-gate tests and six fixture/merge safety tests. Live TEST deployment, source connectivity, execution and results remain pending.

## Evidence and cleanup

Run state, logs, original job timeouts and idempotency tokens are retained under ignored `.databricks/predeploy-dev/`. These tokens identify one-time API submissions and are not authentication credentials. Restore original job timeouts after runs terminate, confirm all concurrency limits are zero, both environment schedules are paused, job clusters terminate and the unused SQL warehouse remains stopped. Record actual table counts, quality/reconciliation results and integration assertions after execution; deployment or CI alone does not establish those results.
