# Maven Market Enterprise Lakehouse — Operations, Architecture & DR Runbook

This runbook codifies production SLAs/SLOs, RPO/RTO disaster recovery procedures, daily operational health checks, Databricks Well-Architected Lakehouse alignment, known architectural trade-offs, and Delta Sharing governance (**Requirements B116, M120–M124**).

---

## 1. Service Level Objectives (SLOs) & Service Level Agreements (SLAs) — Req M120

| Workload / Surface | Target Schedule / Cadence | Operational SLO | Business SLA & Enforcement Mechanism |
| :--- | :--- | :--- | :--- |
| **Daily Batch Master (`maven_refresh`)** | `07:00 AM` `Asia/Kolkata` (`0 0 7 * * ?`) | Pipeline + tests + reconciliation complete within 45 minutes (`timeout_seconds: 5400`) | Approved Gold views (`gold.v_approved_*`) refreshed by `08:00 AM IST`; tracked via `ops.vw_daily_schedule_status` and `maven_runtime_failure` alert. |
| **Near-Real-Time Streaming (`maven_live_streaming`)** | Every 5 minutes (`0 0/5 * * * ?`, paused when idle for FinOps) | End-to-end event-time lag $\le 300$ seconds (5 min) | Monitored in `ops.stream_health`; `maven_stream_freshness` SQL Alert triggers on 2 consecutive SLO breaches or 30-min telemetry stall. |
| **Data Quality & Financial Reconciliation Gate** | Evaluated on every batch & streaming run | Pass Rate $\ge 99.0\%$, `critical_failures == 0`, 4/4 reconciliations $< \$0.01$ unexplained variance | Hard release gate (`check_dq_pass_rate_gate`): failing runs execute `hold_previous_gold`, preserving the last known-good `ops.master_dashboard_snapshot`. |
| **Dashboard Freshness & Cost FinOps** | Checked at 15-min intervals when unpaused | Dashboard snapshot age $\le 900$ seconds post-run; Critical Gold slice query $< 20\text{s}$; daily scoped compute $\le \$5.00$ USD list-price estimate | Enforced via `maven_dashboard_freshness` and `maven_daily_cost_budget` SQL Alerts + SingleNode cluster policies & `0s` pipeline shutdown delay. |

---

## 2. Disaster Recovery, RPO/RTO Targets & Incident Runbooks — Reqs M121–M122

### Recovery Objectives

* **Recovery Point Objective (RPO):**
  * **Batch POS & MongoDB Master Data:** `0 hours` data loss relative to landed ADLS Gen2 Unity Catalog Volumes (`raw_files` is read-only immutable; ADLS Gen2 storage redundancy retains raw files, MongoDB watermark JSONs, and Auto Loader RocksDB/file checkpoints).
  * **Kafka Online Orders & Inventory Streams:** $\le 5\text{ minutes}$ (durable Confluent Kafka topic retention + ADLS checkpoint offsets enable replay without double-counting via event-ID deduplication and watermarking).
* **Recovery Time Objective (RTO):**
  * **Dashboard Rollback / Corrupt Publish Protection:** $< 5\text{ minutes}$ (atomic `RESTORE TABLE {catalog}.ops.master_dashboard_snapshot TO VERSION AS OF <v>`).
  * **Failed Task / Transient Compute Fault:** $< 20\text{ minutes}$ via Lakeflow Job **Repair Run** (re-executes only failed downstream tasks without repeating upstream ingestion).
  * **Bad Code Deployment Rollback:** $< 10\text{ minutes}$ via `git revert` + `databricks bundle deploy -t <target>` through CI/CD.

### Daily Operational Health Checks & Escalation Path — Req M121

1. **08:05 AM IST Morning Check:** Confirm `maven_refresh` status is `SUCCEEDED` on the **Jobs Monitoring** dashboard (`ops.vw_daily_schedule_status`) and verify `pass_rate >= 99.0%` on the **Data Quality Dashboard** (`ops.vw_dq_kpis`).
2. **Streaming Lag Check:** When `maven_live_streaming` is unpaused, verify `event_lag_seconds <= 300` in `ops.stream_health` and confirm zero unhandled `_rescued_data` spikes.
3. **FinOps Budget Check:** Inspect daily DBU consumption on the **Cost / Operations** dashboard against the `$5.00/day` budget threshold.
4. **Escalation Matrix:**
   * **Severity 1 (Prod SLA Breach / Security Policy Failure):** On-call Data Engineer (`maven_engineers`) $\rightarrow$ Platform Admin (`maven_admins`, 15-min response) $\rightarrow$ Executive Sponsor (`maven_executives`, 30-min stakeholder notice).
   * **Severity 2 (Quarantine Spike / Non-Blocking DQ Warning):** Triage within 2 hours by Data Steward using `ops.dq_quarantine` without exposing raw PII.

### Step-by-Step Incident Playbooks

#### Playbook A: Quality Gate Hold (`check_dq_pass_rate_gate == false`)
1. **Impact:** Business dashboards remain protected—`hold_previous_gold` leaves `ops.master_dashboard_snapshot` untouched and fails the job run deliberately to notify `on_failure` recipients.
2. **Triage:** Query `{catalog}.ops.vw_dq_kpis`, `{catalog}.ops.dq_quarantine WHERE NOT reprocessed_flag`, and `{catalog}.ops.reconciliation_results ORDER BY run_ts DESC`.
3. **Remediate & Replay:** Fix the upstream poison payload or remediate quarantined records (`src/ops/04_delta_lifecycle_and_quarantine_replay.py`), then trigger **Repair Run** on `maven_refresh`.

#### Playbook B: Corrupt Gold Snapshot or Accidental Data Mutation
1. **Inspect Delta commit history:**
   ```sql
   DESCRIBE HISTORY maven_prod.ops.master_dashboard_snapshot LIMIT 10;