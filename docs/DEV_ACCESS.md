# DEV pipeline access request

The deployment identity role is now fixed: `anshmittal1323@gmail.com` has Service Principal User on `sp_mm_dev_deployer`. The next deployment API gate is Unity Catalog: the runtime principal has no effective privileges on the DEV catalog or its project schemas. Databricks rejected the pipeline update with `Principal 'sp_mm_dev_deployer' does not have USE CATALOG on Catalog 'maven_dev'`.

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

Changing the existing pipeline's run identity to this service principal also reassigns the ownership of its published Unity Catalog tables to that principal. This is part of the requested pipeline identity migration, even while updates remain stopped. Original table owners and the pipeline configuration are backed up in ignored `.databricks/predeploy-dev/`. Reversing this migration needs a reviewed restoration of the run identity/ownership as well as code/configuration; redeploying source alone does not reverse grants.

The two created jobs remain disabled (`max_concurrent_runs: 0`, queue disabled), the pipeline is still IDLE with its original spec, and the warehouse is STOPPED. Applying grants does not run them. The bundle will keep all job starts disabled and both schedules PAUSED after deployment.

## Apply through Catalog Explorer

Sign in as the catalog/schema owner or another identity allowed to grant these privileges. The recorded owner is `anshmittal1323_gmail.com#ext#@anshmittal1323gmail.onmicrosoft.com`; the CLI's Gmail user currently has metadata-read access only.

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

These commands have not been executed by this work. The current deployment user's privileges are insufficient to grant this access. The bundle does not automatically manage UC grants or transfer ownership through a separate script.

Once applied, re-read effective privileges, regenerate the deployment plan from the partial state, preserve existing resource IDs, and apply DEV only with `--fail-on-active-runs`. Verify settings and unchanged update/run history through metadata APIs.

This is the pipeline adoption access request. Later job execution still needs a separate review of secret-read access, Kafka/Mongo connectivity, write access to landing/checkpoint volumes, compute permissions and optional system-table telemetry. Those are not authorized or tested by applying this request.

References: [pipeline run-identity requirements and ownership effects](https://learn.microsoft.com/en-us/azure/databricks/ldp/configure-pipeline#set-the-run-as-user), [Unity Catalog pipeline requirements](https://learn.microsoft.com/en-us/azure/databricks/ldp/unity-catalog#requirements), [additive grants CLI](https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/reference/grants-commands#databricks-grants-update).
