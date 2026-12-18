# Validation record

Prepared on 18 December 2026 for the supplied Azure Databricks workspace. This record concerns code preparation only.

Credit-protection update: every job is now configured with zero concurrent runs and no queue; all target trigger presets and schedules are paused; pipeline continuous/development modes are both false. The three owner-supplied environment service principals are configured as workflow run identities. The current YAML and offline invariants passed the official CLI 1.32.0 schema check. These settings were not applied to the live workspace and no running resource was stopped.

| Check | Result |
| --- | --- |
| Official CLI | Version 1.32.0 downloaded from its official release; schema exported locally |
| Official JSON schema against all bundle YAML | Passed |
| DEV effective configuration | 1 pipeline, 4 jobs, 8 dashboards |
| TEST effective configuration | 1 pipeline, 5 jobs, 8 dashboards |
| PROD effective configuration | 1 pipeline, 4 jobs, 8 dashboards |
| Source paths, sync rules, widget names, dependencies and task values | Passed |
| Environment catalogs/state and required TEST/PROD inputs | Passed static checks |
| Paused schedules, zero-run/no-queue protection, supplied identities and validation-only workflow | Passed current static checks |
| Python syntax | All 44 Python files passed parsing at the initial verification |
| Quality decision | 7 local tests passed |
| GitHub offline bundle/quality checks | Passed on code commit `022446d55839c11df8da92289e95241b09b537b6` |
| Exported transformation suite | 50 passed in GitHub Actions; 46.11 seconds |
| Authenticated strict DEV bundle validation | Blocked by absent Databricks authentication; no successful live validation claimed |
| Databricks deploy/run/bind or source/security changes | Not performed |

The first CLI attempt identified a misplaced parameter, which was corrected before the complete official-schema check passed. Authentication is still required to resolve the current user and validate live workspace properties.

The earlier successful [validation-only GitHub run](https://github.com/Sneha-Gargg/Maven-Market-Enterprise/actions/runs/50196831120) tested code commit `022446d55839c11df8da92289e95241b09b537b6`. It passed both jobs: official-schema/configuration checks with the seven quality tests, and all 50 exported transformation tests on Python 3.11, Spark 3.5.3, Java 17 and NumPy 1.26.4. The credit-protection update changes configuration, the offline checker and documentation; the transformations and quality decision are unchanged. Live Databricks runtime/integration tests remain future checks.

CI found and helped resolve three compatibility issues: Spark 3.5's testing imports need NumPy below 2.0, `try_to_date` is unavailable on the selected baseline, and fallback single-digit date patterns need the explicit CORRECTED parser policy. Earlier failed runs remain in Actions as evidence; no failing test was removed or skipped to achieve the passing result.

Not verified live: compute entitlement/policy/quota, runtime identities, source/secret connectivity, existing pipeline ownership, warehouse access, UC policies, dashboard SQL and latency. No old workspace deployment state was imported.
