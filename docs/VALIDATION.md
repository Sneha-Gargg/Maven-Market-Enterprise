# Validation record

Prepared on 18 December 2026 for the supplied Azure Databricks workspace. This record concerns code preparation only.

| Check | Result |
| --- | --- |
| Official CLI | Version 1.32.0 downloaded from its official release; schema exported locally |
| Official JSON schema against all bundle YAML | Passed |
| DEV effective configuration | 1 pipeline, 4 jobs, 8 dashboards |
| TEST effective configuration | 1 pipeline, 5 jobs, 8 dashboards |
| PROD effective configuration | 1 pipeline, 4 jobs, 8 dashboards |
| Source paths, sync rules, widget names, dependencies and task values | Passed |
| Environment catalogs/state and required TEST/PROD inputs | Passed static checks |
| Paused schedules and validation-only workflow | Passed static checks |
| Python syntax | All 44 Python files passed parsing at the initial verification |
| Quality decision | 7 local tests passed |
| Authenticated strict DEV bundle validation | Blocked by absent Databricks authentication; no successful live validation claimed |
| Databricks deploy/run/bind or source/security changes | Not performed |

The first CLI attempt identified a misplaced parameter, which was corrected before the complete official-schema check passed. Authentication is still required to resolve the current user and validate live workspace properties.

The GitHub workflow runs the existing transformation suite on Python 3.11, Spark 3.5.3 and Java 17. Windows Python 3.13 does not have PySpark installed. Results will be recorded after the branch workflow finishes. Live Databricks runtime/integration tests remain future checks.

Not verified live: compute entitlement/policy/quota, runtime identities, source/secret connectivity, existing pipeline ownership, warehouse access, UC policies, dashboard SQL and latency. No old workspace deployment state was imported.
