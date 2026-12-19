# DAB setup for the unchanged updated source

Source: `newupdated.feature`, base commit `6100a7c4d0e2bf873e1f48237b74f9c38e2d4a08`, matching all 45 files in `Maven-Market-Enterprise-updated.feature (1).zip`. The SHA-256 manifest in `dabs/source_manifest.json` verifies this constraint. The original README, native `.ipynb` notebooks, transformations, tests, governance scripts and dashboard exports are unchanged.

Read [setup path values](SETUP_PATHS.md) and the [catalog reset report](RESET_2026-12-20.md) before any later execution.

## Resources

| Resource key | Purpose |
| --- | --- |
| `maven_medallion` | One triggered serverless pipeline with the ten supplied Bronze/Silver/Gold definition notebooks, a published ops event log, and environment-specific landing configuration. |
| `maven_job_compute` | One on-demand single-node Jobs policy per target; no autoscaling/pools, one active policy cluster per runtime principal. |
| `maven_refresh` | Validate already-landed inputs; update the pipeline; run the supplied ops bootstrap, Bronze/Silver verifiers, Gold reconciliation, row counts, smoke checks and metrics collection. No source seeding or external-source extraction. |
| `maven_ingest_once` | Extract MongoDB changes, then drain Kafka with `available_now`. Writes landing files and checkpoint state. No pipeline update. |
| `maven_seed_sources` | Run the four supplied seeding notebooks with explicit widget values, a 15-second Kafka producer and bounded Kafka drain. No cleanup notebook or environment bootstrap. |
| `maven_unit_tests` | Execute the supplied `test/unit_test` suite on DBR 17.3 through an added launcher with explicit working directory and module paths. |
| `maven_smoke_test` | Read-only checks for 48 medallion objects and representative nonempty tables. |
| `maven_integration_tests` | TEST-only verification of existing tables: supplied verifiers/reconciliation plus O1001 header/line/promotion counts 1/2/3, quantity 3, gross 320 in Silver/Gold, and a nonempty quarantine. Does not create fixtures or update the pipeline. |
| Eight dashboards | Viewer-identity dashboards generated from the supplied exports, bound to the selected catalog and current workspace ID. |

The added unit launcher handles the supplied runner/conftest working-directory assumptions without changing them. It does not replace transformation logic or test assertions. The Gold verifier itself creates a managed scratch clone for its existing time-travel/RESTORE demonstration; verification workflows are therefore not entirely read-only. Governance/persona notebooks remain manual references and are excluded from runtime uploads.

## Paused state and credit control

All Jobs use `max_concurrent_runs: 0`, `queue.enabled: false`, finite timeouts and zero automatic task retries. Both scheduled workflows are explicitly `PAUSED`. Target presets preserve those values. DEV deliberately omits `mode: development`, which can override zero concurrency. Pipeline `continuous` is false and development compute is disabled through presets.

The ingestion and seeding workflows also default `confirm_source_writes=NO`; their preflight fails before a source-writing task can run unless a later operator explicitly supplies `YES`. Neither workflow is authorized to execute as part of this preparation. Existing source code can clear or overwrite generated files in its normal execution, including Kafka landing/checkpoint paths; review the source and obtain approval for those storage changes before enabling it.

Deployment alone is separate from execution. The bundle does not manage catalogs, schemas, volumes, secret scopes, storage credentials, external locations or the existing SQL warehouse. It does not start a job or pipeline update. Directly starting a pipeline or opening a dashboard can still start compute outside the paused Jobs. These settings are execution controls, not an Azure subscription spending cap.

## Prepare and validate

Use Databricks CLI 1.32.0 and Python 3.11 or later:

```powershell
python -m pip install -r requirements-bundle.txt
python tools/prepare_bundle.py
databricks bundle schema > reports/bundle-schema.json
python tools/check_bundle.py --schema reports/bundle-schema.json
databricks bundle validate -t dev -p maven-dev-deploy
databricks bundle validate -t test -p maven-dev-deploy
databricks bundle validate -t prod -p maven-dev-deploy
```

Create `reports` before redirecting the CLI schema into it, or use another existing output directory. The offline checker verifies source hashes, the official CLI schema, widget names, task dependencies, target isolation, bounded Kafka options and paused compute defaults. It makes no workspace calls.

`prepare_bundle.py` writes only ignored `.generated/dashboards/{catalog}` files. It replaces the source dashboard catalog identifier and two stale workspace IDs in copies; it leaves all original export bytes unchanged. `dataset_catalog` alone cannot override fully qualified `maven_dev` SQL references. Re-run preparation after a fresh checkout and before any validate/deploy command. The CLI reads the generated dashboard copies, even though they are excluded from workspace file sync.

CLI validation verifies configuration and path resolution, not source SQL execution, actual data quality, dashboard rendering, runtime permissions or service connectivity. Unit, integration and governance/persona tests have not been executed for this new bundle. TEST integration requires the seeders' O1001 fixture and intentional dirty-data fixtures to have been populated by a separately approved operation.

## Runtime, identities and prerequisites

The notebook SQL uses `try_to_date`, which requires Databricks Runtime 17.2 or later. Jobs use `17.3.x-scala2.13`; the old policy fixed to DBR 16.4 is not reused. The new policy resource requires the CLI's direct deployment engine. The managed Lakeflow runtime is selected by its `CURRENT` channel, not the Jobs `spark_version`; confirm the channel supports the source functions before the first approved update.

The workspace host is `https://adb-7405611654917779.19.azuredatabricks.net`, ID `7405611654917779`. Dashboards reference the existing stopped warehouse `88267ce6d68e6365`.

| Target | Runtime service-principal application ID |
| --- | --- |
| DEV | `e231da3c-411f-4e1a-81e7-21eb07daddf2` |
| TEST | `c1abb3fe-0dd5-4cb1-a704-1e995184bb08` |
| PROD | `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8` |

The deploying identity is the authenticated CLI/CI identity. It needs Service Principal User on the selected runtime principal, permission to manage bundle resources/policies and write the stable bundle root. Runtime principals need their own catalog/schema/table/volume rights, secret-scope READ, workspace-file access and compute-policy CAN_USE. Ops collectors additionally use system tables when available. Existing grants were preserved; PROD runtime prerequisites remain unverified. No credentials or secret values belong in these files.

All targets use the owner-approved shared `kv-pysparksurvivors3` scope while isolating catalog/volume, MongoDB and Kafka names. The PROD database/topic names are configuration for later provisioning, not proof that those services exist.

## Later deployment and rollback

No new bundle deployment or execution was performed during this preparation. When deployment is explicitly requested later, re-run validation, review `databricks bundle plan -t <target>`, and deploy only the requested target. Its Jobs remain disabled after deployment. Do not enable schedules or change concurrency during a routine deploy.

The validation workflow runs offline on pushes/PRs. The separate deployment workflow requires manual dispatch, `MM_ENABLE_DEPLOYMENTS=true`, and environment-specific authentication. Configure GitHub's `production` environment required reviewers before allowing PROD. The workflow does not execute jobs, seed data or invoke a pipeline update.

Use a known Git commit to roll back bundle definitions and redeploy the same target. Data/checkpoint rollback is a separate operation; redeploying code does not undo seeding or pipeline writes. Do not use `bundle destroy` as a data reset or casually destroy a pipeline that owns published tables.
