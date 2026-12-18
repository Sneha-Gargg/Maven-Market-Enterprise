# Maven Market Enterprise - DABs

Prepared for workspace `7405611654917779` on branch `dabs-demo`. **Nothing has been deployed or run in Databricks.** Both schedules are paused. GitHub Actions performs offline validation and local Spark tests only.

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
