# TEST execution access

Status: the owner granted catalog authority to the CLI Gmail account; the reviewed grants below were applied directly to the TEST principal. Its refresh and integration checks completed successfully. Both principals have READ on the existing shared Key Vault scope and CAN_USE on the restricted single-node policy. See [EXECUTION.md](EXECUTION.md) for run evidence and the restored pause/compute state.

For the authorized TEST deployment, one refresh and integration testing, grant only service principal **sp_mm_test_deployer**, application ID **c1abb3fe-0dd5-4cb1-a704-1e995184bb08**, the following access. The catalog and volumes already exist. The CLI Gmail user currently has metadata-read rights only on TEST, so its catalog owner must apply these grants.

| Object | Privileges |
| --- | --- |
| Catalog `maven_test` | USE CATALOG |
| Schemas `maven_test.bronze`, `maven_test.silver`, `maven_test.gold` | USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW, SELECT, MODIFY |
| Schema `maven_test.ops` | USE SCHEMA, CREATE TABLE, SELECT, MODIFY |
| Schema `maven_test.landing` | USE SCHEMA |
| Volume `maven_test.landing.synthetic_files` | READ VOLUME, WRITE VOLUME |
| Volume `maven_test.landing._checkpoints` | READ VOLUME, WRITE VOLUME |
| Volume `maven_test.landing.raw_files` | READ VOLUME |

Use Catalog Explorer > the named object > Permissions > Grant, and select the exact TEST principal above. Preserve existing grants. Apply these to the individual TEST principal; the broad account-users group does not need this access. Permission pages do not start compute or execute SQL.

Additive CLI bodies are in `docs/test-access/`. An authorized catalog owner can use `databricks grants update catalog maven_test --json "@docs/test-access/catalog.json" -p <owner-profile>` and equivalent schema/volume commands with the matching JSON file. Existing grants are preserved.

The operator will separately give the TEST principal READ on the existing shared Key Vault-backed scope and CAN_USE on the restricted single-node Jobs policy. No new Key Vault is required. TEST uses its own database/topics and physical landing/checkpoint paths. The existing DEV service-principal role/grants are independent of TEST.
