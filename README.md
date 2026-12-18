# Maven Market Enterprise - DABs

**DEV is deployed; controlled execution is in progress under the owner's follow-up request.** The DEV refresh is being repaired after an Azure VM capacity failure; TEST deployment and integration execution are being prepared. Schedules remain paused and new-run limits return to zero immediately after each authorized submission. PROD remains undeployed. See [current execution evidence](docs/EXECUTION.md) and [the initial paused deployment/reversal record](docs/DEV_DEPLOYMENT.md). Code is saved on `dabs-demo`; CI performs offline validation and local Spark tests only.

**Azure $200 trial protection:** all jobs now have `max_concurrent_runs: 0` and queueing disabled, so new job runs are configured to be skipped, including manual starts. Every target defaults triggers to `PAUSED`. The pipeline is triggered-only with non-development target presets. DEV uses explicit presets instead of development mode, which would override the zero-run limit in the pinned CLI. The checker rejects accidental re-enabling by default.

These settings are applied to DEV; they are not an Azure spending cap. All four deployed jobs were verified with zero concurrency and queueing disabled. Direct pipeline updates, independent schedules and opening dashboards on the SQL warehouse are outside this pause; Azure storage can also incur charges separately. The warehouse's existing 10-minute Auto Stop was verified and its settings were unchanged.

The bundle uses the current workspace's Python export. Its original project overview is retained in [docs/project-overview-export.md](docs/project-overview-export.md).

| Configuration | Value |
| --- | --- |
| Workspace | `https://adb-7405611654917779.19.azuredatabricks.net` |
| SQL warehouse | `88267ce6d68e6365` - Serverless Starter Warehouse |
| CLI | `1.32.0` used for schema checking; allowed range `>= 1.32.0, < 2.0.0` |
| Environments | `dev` / `maven_dev`, `test` / `maven_test`, `prod` / `maven_prod` |
| DEV secret scope | `kv-pysparksurvivors3`, from the current export |
| Daily schedule | 05:30 Asia/Kolkata, **PAUSED** |
| Streaming tick | Every 5 minutes, **PAUSED** |
| All new job starts | **Disabled** (`max_concurrent_runs: 0`) |
| Workflow identities | Supplied DEV/TEST/PROD service principals configured in `databricks.yml` |

The pipeline manages 12 Bronze, 15 Silver and 21 Gold objects. The main job extracts Mongo without seeding, drains Kafka to ADLS using persistent checkpoints, updates the pipeline, reconciles Gold, collects operations metrics, evaluates quality, and runs a smoke check. The streaming wrapper invokes the same serialized job and skips Mongo extraction.

```mermaid
flowchart LR
  A[CSV and amendment files] --> L[Governed ADLS landing]
  M[MongoDB extract only] --> L
  K[Confluent Kafka] --> D[Checkpointed availableNow drain]
  D --> L
  L --> B[Auto Loader Bronze]
  B --> S[Silver quality and SCD2]
  S --> G[Gold star schema]
  G --> Q[Reconcile and quality gate]
  Q --> O[Ops telemetry and smoke checks]
  G --> BI[8 dashboards with viewer identity]
```

The quality decision requires at least 99% passed pipeline evaluations, no critical failures, a completed update from the current run, and successful reconciliation. Missing telemetry fails the gate. Gold materializes before this downstream gate; it reports run acceptance and does not provide an atomic publication barrier for readers.

Check the files locally without workspace access:

```powershell
python -m pip install PyYAML==6.0.2 jsonschema==4.23.0 regex==2024.11.6
databricks bundle schema > bundle-schema.json
python tools/check_bundle.py --schema bundle-schema.json
python -m unittest discover -s checks -v
```

Transformation tests additionally need Java, Python 3.11 and [requirements-ci.txt](requirements-ci.txt). The validation workflow supplies that environment.

Read [DAB_GUIDE.md](DAB_GUIDE.md) for required TEST/PROD inputs, resource keys, authentication, existing-pipeline ownership and later deployment. [docs/VALIDATION.md](docs/VALIDATION.md) records checks and their limits. There is no deployment workflow.
