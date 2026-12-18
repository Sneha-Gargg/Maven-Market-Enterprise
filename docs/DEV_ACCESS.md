# DEV pipeline access record

This records access for the initial paused deployment. Later authorized execution added READ on the shared connection-secret scope and CAN_USE on the restricted Jobs policy; both DEV and TEST runs passed. See [EXECUTION.md](EXECUTION.md) for the current results and protected end state.

Approved and applied on 18 December 2026. `anshmittal1323@gmail.com` has Service Principal User on `sp_mm_dev_deployer`. The owner confirmed the following UC grants and published-table ownership migration. Seven additive metadata API updates applied the reviewed privileges directly to the DEV principal; no SQL or compute was started.

The owner-applied catalog grant also gave the broad `account users` group ALL PRIVILEGES, MANAGE, EXTERNAL USE SCHEMA and READ METADATA on `maven_dev`, inherited by its schemas/objects. This exceeds the principal-specific request below and was preserved. Direct DEV-principal grants are present independently; DEV ingestion's volume-write access currently also uses that inherited grant. Before narrowing the group grant, review explicit runtime/viewer rights, including READ/WRITE on landing/checkpoint volumes. No group grant was revoked during this work.

Grantee: **`sp_mm_dev_deployer`**, application ID **`e231da3c-411f-4e1a-81e7-21eb07daddf2`**. These grants belong to the service principal, not the human deployment user. Scope is the existing DEV project only.

## Requested grants

| Existing object | Add these privileges |
| --- | --- |
| Catalog `maven_dev` | USE CATALOG |
| Schema `maven_dev.bronze` | USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW, SELECT, MODIFY |
| Schema `maven_dev.silver` | USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW, SELECT, MODIFY |
| Schema `maven_dev.gold` | USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW, SELECT, MODIFY |
| Schema `maven_dev.ops` | USE SCHEMA, CREATE TABLE, SELECT, MODIFY |
| Schema `maven_dev.landing` | USE SCHEMA |
| Volume `maven_dev.landing.synthetic_files` | READ VOLUME |

Usage and creation privileges allow publishing the current streaming-table/materialized-view graph; SELECT and MODIFY cover existing project tables used or updated by the adopted pipeline. Schema grants inherit to current and future tables in that schema. The landing volume is read-only for this request. All schemas already exist, so CREATE SCHEMA is unnecessary. This request does not include metastore administration, MANAGE, ALL PRIVILEGES, TEST/PROD access or source credentials.

The authorized run-identity migration reassigned all 48 published tables to the DEV principal; their table IDs and owning pipeline ID were verified unchanged. The pipeline resource itself retains its original human owner. Original table owners and pipeline configuration are backed up in ignored `.databricks/predeploy-dev/`. Reversal needs a reviewed restoration of the run identity/ownership as well as code/configuration; redeploying source alone does not reverse grants.

At completion of the initial deployment, the four jobs were disabled, both schedules PAUSED, pipeline IDLE and warehouse STOPPED, with no runtime execution yet. Subsequent controlled DEV/TEST runs succeeded and returned to that protected state, with nine total deployed jobs and four paused schedules. See the execution record for current evidence.

## Reference: apply through Catalog Explorer

The grants above are already applied. For later reviewed changes, use the catalog/schema owner or another identity allowed to grant privileges. The original owner is `anshmittal1323_gmail.com#ext#@anshmittal1323gmail.onmicrosoft.com`. Before the owner's group grant, the CLI Gmail user had metadata-read access only; afterward its inherited MANAGE right permitted the approved direct grants.

1. Open **Catalog**, select `maven_dev`, then **Permissions > Grant**. Select the DEV service principal by the application ID above and add USE CATALOG.
2. For each schema in the table, open that schema's **Permissions > Grant**, select the same principal, and add exactly its listed privileges.
3. Under `maven_dev > landing > Volumes > synthetic_files`, grant READ VOLUME to the same principal.
4. Preserve existing grants. Confirm completion and the intended transfer of the pipeline's published-table ownership before deployment is retried.

Permission pages use metadata operations. Do not open table sample data, execute SQL or start compute to apply this request.

## CLI alternative for an authorized catalog owner

The checked-in JSON bodies are additive. They neither revoke existing grants nor execute SQL. Authenticate a separate profile named `maven-dev-catalog-owner` as an identity permitted to manage these objects; keep the deployment profile `maven-dev-deploy` unchanged. From the repository root:

```powershell
databricks grants update catalog maven_dev --json "@docs/dev-access/catalog.json" -p maven-dev-catalog-owner
databricks grants update schema maven_dev.bronze --json "@docs/dev-access/pipeline-schema.json" -p maven-dev-catalog-owner
databricks grants update schema maven_dev.silver --json "@docs/dev-access/pipeline-schema.json" -p maven-dev-catalog-owner
databricks grants update schema maven_dev.gold --json "@docs/dev-access/pipeline-schema.json" -p maven-dev-catalog-owner
databricks grants update schema maven_dev.ops --json "@docs/dev-access/ops-schema.json" -p maven-dev-catalog-owner
databricks grants update schema maven_dev.landing --json "@docs/dev-access/landing-schema.json" -p maven-dev-catalog-owner
databricks grants update volume maven_dev.landing.synthetic_files --json "@docs/dev-access/landing-volume.json" -p maven-dev-catalog-owner
```

These grant bodies were applied once with the approved deployment profile through additive metadata API calls after its grant authority became available. The example owner-profile commands are retained as a reference. UC grants are not bundle-managed resources. Table ownership changed through the pipeline run-identity update, not a separate table-alteration script.

Effective privileges, resource IDs, zero-run settings and unchanged pipeline update history were verified. The completed DEV deployment used `--fail-on-active-runs`; a fresh post-deployment plan reports all 26 resource/permission entries unchanged.

This is the pipeline adoption access request. Later job execution still needs a separate review of secret-read access, Kafka/Mongo connectivity, write access to landing/checkpoint volumes, compute permissions and optional system-table telemetry. Those are not authorized or tested by applying this request.

References: [pipeline run-identity requirements and ownership effects](https://learn.microsoft.com/en-us/azure/databricks/ldp/configure-pipeline#set-the-run-as-user), [Unity Catalog pipeline requirements](https://learn.microsoft.com/en-us/azure/databricks/ldp/unity-catalog#requirements), [additive grants CLI](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/reference/grants-commands#databricks-grants-update).
