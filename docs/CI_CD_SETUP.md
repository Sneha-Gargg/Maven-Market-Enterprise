# GitHub CI/CD setup for newupdated.feature

The workflow files are implemented in this branch. Repository settings, OAuth credentials, environment protection and an actual GitHub Actions run remain external setup/evidence until verified by the repository owner.

## What runs

| Event | Behaviour | Azure compute |
| --- | --- | --- |
| Push to `newupdated.feature` or a supported pull request | `validate-bundle.yml` checks all 45 supplied file hashes, the pinned CLI schema, task/widget wiring, isolation, tags and paused schedules. | None. |
| Manual deployment dispatch | `deploy-paused-bundle.yml` validates/plans/deploys the selected target only when `MM_ENABLE_DEPLOYMENTS=true`. DEV/TEST may run the complete master workflow once when `execute_once=true`. | Deployment does not start compute; an explicit execution does. |
| Push with `MM_ENABLE_TEST_CI=true` | Deploys TEST and executes its master workflow, including original unit/verifier notebooks and integration/smoke checks. | Uses compute on every eligible push. Leave disabled for the trial account. |
| Manual PROD dispatch | Also requires `MM_ENABLE_PROD_DEPLOYMENTS=true` and the protected `production` environment. This workflow does not execute PROD. | No workload execution. |

All deployment paths are restricted to `refs/heads/newupdated.feature`. Cloud deployment workflows share one workspace-level concurrency group, so GitHub does not execute DEV and TEST deployments/runs concurrently against the four-core trial quota. No cloud workflow runs from a pull request. Recurring Databricks job and SQL-alert schedules remain PAUSED after every deployment.

## One-time repository configuration

1. Enable GitHub Actions for this repository. Protect `newupdated.feature` with review rules and require the offline validation check before merging changes. Do not require a disabled cloud deployment job as a mandatory merge check.
2. Create GitHub environments `dev`, `test` and `production`. Restrict their deployment branch to `newupdated.feature`. Configure required reviewers for `production` and prevent self-review where the repository plan supports it. An environment name in YAML does **not** configure these protections by itself.
3. Create an OAuth M2M credential for the intended Databricks deployment identity. Store its application ID as `DATABRICKS_CLIENT_ID` and its OAuth secret as `DATABRICKS_CLIENT_SECRET` in the selected GitHub environment. These are GitHub Secrets, never repository files or chat messages. The existing runtime/deployer principals are DEV `e231da3c-411f-4e1a-81e7-21eb07daddf2`, TEST `c1abb3fe-0dd5-4cb1-a704-1e995184bb08` and PROD `2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8`. Authentication and deployment rights must still be tested from the runner; local browser OAuth is not used by Actions.
4. Grant the deployment identity access to this workspace, its stable bundle root and existing bundle resources, plus the right to use the selected runtime identity. Runtime catalog/volume/secret/warehouse/compute-policy rights are described in `BUNDLE_SETUP.md`. Preserve the existing DEV pipeline ID and its owner override; do not import the retired bundle state into this bundle.
5. Set **repository variables** `MM_ENABLE_DEPLOYMENTS=true`, `MM_ENABLE_TEST_CI=false` and `MM_ENABLE_PROD_DEPLOYMENTS=false`. The enablement variables are read before a job starts; define them at repository level. Leave both cloud opt-ins false until their prerequisites are complete.
6. GitHub's manual Run workflow interface requires the workflow definition on the repository's default branch. If this is not `newupdated.feature`, the owner must arrange an approved default-branch workflow registration/copy before manual dispatch. Do not change the default branch or merge source code merely to make the button appear. Keep DAB implementation and selected deployment checkout on `newupdated.feature`.

Environment secrets and reviewer features depend on repository visibility and GitHub plan. In particular, required environment reviewers are only available for public repositories on Free/Pro/Team. If the current plan cannot enforce the required production approval, leave PROD deployment disabled until an equivalent approved release control is in place. See [GitHub environment documentation](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments) and [manual dispatch requirements](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow).

## Demonstrate one release

1. Push a reviewed DAB-only commit to this branch and save the green offline check URL and commit SHA.
2. Dispatch DEV with `execute_once=false`; inspect the saved deployment plan and resource summary. Then dispatch DEV with `execute_once=true` when compute is available. All unchanged source units/verifiers and final smoke must pass.
3. Ensure the approved TEST landing snapshot and inactive demonstration files have been staged using `tools/stage_test_inputs.py`. TEST runtime reads only its own catalog/volumes. The workflow does not silently read DEV sources or provision TEST MongoDB/Kafka.
4. Dispatch TEST with `execute_once=true`. The master creates a baseline, releases two TEST demo files, performs a second incremental update of the **same** TEST pipeline, and executes the source verifiers and final integration/smoke checks. Independent test jobs need not also run after a successful master run.
5. Retain the Actions URL, commit SHA, `deployment-plan.txt`, `verification-run.log`, bundle summary, Databricks run/update IDs and table/acceptance evidence. The pinned CLI returns a failure when the master fails; log capture preserves that exit status.
6. Confirm all recurring schedules remain PAUSED and ephemeral compute has terminated. Stop the SQL warehouse after verification. This trial subscription has a four-core regional quota: run classic Jobs/pipeline phases sequentially and stop other interactive compute before execution.

PROD promotion is a separate release decision after DEV and TEST are green. Promote the reviewed commit without modifying `src`; satisfy its environment approvals and catalog/runtime prerequisites, review the PROD plan, and explicitly enable its deployment gate only for the approved release. Data rollback is separate from a code/configuration redeploy; see `BUNDLE_SETUP.md`.
