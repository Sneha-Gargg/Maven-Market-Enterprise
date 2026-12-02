# Maven Market — Enterprise Secure Real-Time Retail Lakehouse

> **Current Phase:** Phase 1 — Platform Foundation & Batch Ingestion Setup

## 1. Problem Statement

Maven Market is a multinational grocery and retail enterprise with transactional, operational, and real-time data fragmented across multiple systems and formats:

* **POS Exports (CSV):** Historical sales transactions, returns, stores, regions, and calendar data.
* **Master Data (MongoDB Atlas):** Customer and product master records.
* **Streaming & Semi-Structured Events (Confluent Kafka & Batch JSON):** Real-time online order events, store inventory/restock updates, and order amendments containing nested JSON objects, arrays of line items, and arrays of arrays for promotion groups.

This fragmentation causes data silos, delayed reporting, inconsistent business metrics, weak protection of PII/financial data, and manual compliance tracking. Our goal is to build a unified, governed, secure, and observable **Medallion Lakehouse on Azure Databricks**.

---

## 2. Our Approach

We are building a single, cohesive data platform rather than disconnected notebooks:

* **Medallion Architecture (`Bronze` → `Silver` → `Gold`):**
  * **Bronze:** Append-only raw Delta tables preserving source fidelity with technical metadata (`_ingest_ts`, `_source_file`, `_source_system`, offsets, and `_rescued_data`).
  * **Silver:** Cleansed, typed, deduplicated tables with enforceable Data Quality expectations, quarantine twin tables (`q_*`), 5-function nested JSON parsing (`schema_of_json`, `get_json_object`, `from_json`, `explode_outer`, `flatten`), and SCD Type 2 historical tracking for Customers.
  * **Gold:** Business-ready Star Schema (`fact_sales`, `fact_returns`, `fact_online_orders`, conformed dimensions) and pre-aggregated summary tables (`agg_*`) feeding role-based AI/BI dashboards.
* **Compute Strategy:**
  * **All-Purpose Cluster:** Used for interactive development, data profiling, ad-hoc testing, and notebook runs wherever possible (configured with auto-termination to protect Azure Free credits).
  * **Lakeflow & SQL:** Lakeflow Declarative Pipelines, Lakeflow Jobs, and SQL Warehouses for scheduled workflows, streaming, and AI/BI dashboards.
* **Synthetic Data:** Where required datasets or columns are not present in the base CSVs (promotions, product categories, synthetic PII emails/phones, batch JSON amendments, MongoDB/Kafka feeds), we generate deterministic synthetic data tied to the real `customer_id`, `product_id`, and `store_id` keys so joins and reconciliations remain accurate.
* **Governance & Security:** Unity Catalog with isolated environment catalogs, least-privilege RBAC, dynamic Row-Level Security (RLS), dynamic Column Masking, Access Connector Managed Identity for ADLS Gen2, and Azure Key Vault-backed secret scopes (zero hard-coded credentials).
* **DevOps:** Trunk-based Git workflow (feature branches + PR reviews), Declarative Automation Bundles (DABs) for `DEV`/`TEST`/`PROD`, and automated CI/CD.

---

## 3. Completed Setup (So Far)

* **ADLS Gen2 (`pysparksurvivors1`):**
  * Provisioned storage account with Hierarchical Namespace enabled and configured RBAC permissions.
  * Created container `capstone` with environment directories:
    * `capstone/landing/{dev, test, prod}` (raw incoming files)
    * `capstone/uc-dev`, `capstone/uc-test`, `capstone/uc-prod` (Unity Catalog managed storage roots)
* **Azure Databricks & Unity Catalog:**
  * Launched workspace, removed default catalog dependency, and configured Storage Credentials + External Locations backed by Managed Identity.
  * Created isolated environment catalogs for `dev`, `test`, and `prod`.
* **GitHub Integration:**
  * Linked team GitHub accounts and connected this repository to Databricks Git folders.

---

## 4. Planned Repository Structure

```text
maven-lakehouse/
├── databricks.yml                 # DABs configuration (dev / test / prod targets)
├── resources/                     # Pipeline, Job, and Dashboard YAML definitions
├── src/
│   ├── maven/                     # Reusable Python package (config, DQ rules, transforms, schemas)
│   ├── pipelines/                 # Lakeflow Declarative Pipelines (batch & streaming)
│   └── jobs/                      # Orchestration tasks (validation, DQ checks, reconciliation)
├── sql/                           # Bootstrap DDL (schemas, volumes, grants, RLS/mask UDFs)
├── seeds/                         # Version-controlled reference CSVs (promotions, mappings)
├── tools/                         # Synthetic data generators
├── tests/                         # Unit, integration, and smoke tests
├── docs/                          # Architecture diagrams, metric glossary, runbook
└── .github/workflows/             # CI/CD workflows