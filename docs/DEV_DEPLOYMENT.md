# DEV deployment record

This records the initial paused release. A later request authorized controlled DEV/TEST runs; see [EXECUTION.md](EXECUTION.md) for subsequent run history and results.

**Complete, with all job runs disabled.** Deployed on 18 December 2026 to workspace `7405611654917779` from release `e90258912e356845176506d5ab3b7d8729f992bd`, branch `dabs-demo`. TEST and PROD were not deployed.

The final deploy exited 0. A fresh post-deployment plan reports all 26 resource/permission entries unchanged: four jobs, eight dashboards, one adopted pipeline and their ACLs. Authenticated strict validation passed without warnings. Both CI jobs passed for this exact release: [run 50221581059](https://github.com/Sneha-Gargg/Maven-Market-Enterprise/actions/runs/50221581059).

No job, pipeline update or SQL query was started by this work. No compute was started to validate deployment. Runtime/source connectivity, live data-quality results and dashboard SQL remain untested.

## Deployed resources and pause verification

| Resource key | ID | Verified state |
| --- | --- | --- |
| `maven_pipeline` | `a9bc0327-21f9-4c58-887f-08455f8b7744` | Existing ID retained, IDLE, triggered serverless configuration |
| `maven_job` | `951827335574476` | Concurrency 0, queue disabled, daily schedule PAUSED |
| `streaming_job` | `507708021437136` | Concurrency 0, queue disabled, 5-minute schedule PAUSED |
| `smoke_test` | `29877263190265` | Concurrency 0, queue disabled, no schedule |
| `unit_tests` | `274789171950925` | Concurrency 0, queue disabled, no schedule |

All four jobs use `sp_mm_dev_deployer` (`e231da3c-411f-4e1a-81e7-21eb07daddf2`) as their run identity. Each job has no run history. The refresh task references the existing pipeline ID; the streaming wrapper references the deployed refresh job ID. The workspace active-job-run inventory is empty.

The pipeline has the same run identity, `continuous: false`, and non-development target presets. Its latest update remains the pre-deployment completed update `d3c19b54-b119-4138-a316-3ac73171062e`. The original pipeline resource owner, `anshmittal1323_gmail.com#ext#@anshmittal1323gmail.onmicrosoft.com`, is explicitly preserved in DEV configuration. The DEV principal and CLI Gmail user have CAN_MANAGE on that resource. Preserving this owner avoids requiring metastore-admin privileges merely to adopt the pipeline.

The authorized run-identity migration reassigned the 48 published tables to the DEV principal. All 48 table IDs and their owning pipeline ID were verified unchanged. This was a metadata ownership change; no pipeline data-processing update was run.

## Dashboards

| Resource key | Dashboard ID |
| --- | --- |
| `commercial_performance` | `01f1fa853156154f9993c3d780d6de24` |
| `customers_products` | `01f1fa852f7d116f8b550ca5f5d49ac7` |
| `real_time_orders` | `01f1fa852f3d1a40a4c1c52166e631f4` |
| `regional_manager` | `01f1fa85308016e3bba91007044f33ce` |
| `data_quality` | `01f1fa8530c41e6bb37e2ba5edba9114` |
| `platform_operations` | `01f1fa85315711b791c441b5e6d10786` |
| `governance_security` | `01f1fa85305a1ff9823e3bcb7225b168` |
| `cost_monitoring` | `01f1fa853132112f862f0714237b37b5` |

All eight use catalog `maven_dev`, viewer credentials and warehouse `88267ce6d68e6365`. The warehouse is STOPPED with its existing 10-minute Auto Stop; its settings were unchanged. Dashboard queries were not executed. Opening/querying a dashboard can start that warehouse, independently of the job pause.

## Access and remaining execution prerequisites

The owner granted Service Principal User to CLI user `anshmittal1323@gmail.com` and approved the principal's UC grants and table-ownership migration. Seven additive metadata API updates applied the reviewed principal-specific grants. Uploaded bundle code is accessible to that principal. [DEV_ACCESS.md](DEV_ACCESS.md) records the privileges and the broader owner-applied `account users` catalog grant, which was preserved.

Before any future execution, separately review secret-read access, write access to landing/checkpoint volumes, compute entitlement/policy/quota, Mongo/Kafka connectivity, notification recipients and telemetry access. The ops bootstrap and all live tests remain unexecuted. The pause is not an Azure spending cap; independent compute, direct pipeline starts, warehouse queries and storage have separate costs.

## Future changes

Preserve bundle state and the existing pipeline binding. For a later reviewed release, validate, generate and review a fresh DEV plan, then deploy with `--fail-on-active-runs`. Keep all zero concurrency limits, disabled queues and PAUSED schedules unless a separate run is explicitly authorized. Deployment is manual; GitHub Actions validates code and runs local Spark tests only.

## Reversal and recovery

Original pipeline spec/ACL, all 48 original table owners, pre-grant permission responses and deployment evidence are retained locally under ignored `.databricks/predeploy-dev/`. Raw evidence is not committed to Git. Original workspace notebooks were not overwritten; bundle files occupy a separate `.bundle/.../dev/files` path.

**Do not use `bundle destroy` as rollback:** it would delete the bound pre-existing pipeline as well as the created jobs/dashboards. Unbinding only removes the management association; it does not restore settings or ownership.

For a future code regression, this release is the first fully deployed bundle baseline. Review and redeploy a known-good commit after validation and plan review. Code rollback does not undo Delta writes, source offsets, checkpoints, UC grants or ownership changes.

To undo this adoption, have an authorized owner review restoration of the pre-adoption pipeline specification, run identity, table ownership and ACL from the backups. Verify those restorations before detaching the existing pipeline from bundle state. Separately review removal of only the four created jobs, eight created dashboards and uploaded bundle files. Review direct-principal and owner-applied group grants independently; deleting bundle resources does not revoke them. No reversal or cleanup was executed during this deployment.
