# Maven Market — Enterprise Secure Real-Time Retail Lakehouse

> **Current Phase:** Phase 3 — End-to-End Medallion Pipeline Built (`Bronze` → `Silver` → `Gold`); Governance, AI/BI & DABs Up Next

## 1. Problem Statement

Maven Market is a multinational grocery and retail enterprise with transactional, operational, and real-time data fragmented across multiple systems and formats:

* **POS Exports (CSV):** Historical sales transactions, returns, stores, regions, promotions, product family mappings, and calendar data.

* **Master Data (MongoDB Atlas):** Customer and product master records with nested attributes (`loyalty`, `address`, `pricing`, `attributes`).

* **Streaming & Semi-Structured Events (Confluent Cloud Kafka & Batch JSON):** Real-time online order events (`online-orders`), store inventory/restock updates (`inventory-events`), and batch order amendments (`order_amendments`) containing nested JSON objects, arrays of line items, and arrays of arrays for promotion groups.

This fragmentation causes data silos, delayed reporting, inconsistent business metrics, weak protection of PII/financial data, and manual compliance tracking. Our goal is to build a unified, governed, secure, and observable **Medallion Lakehouse on Azure Databricks**.

## 2. Architecture & Approach

We are building a single, cohesive data platform using **Lakeflow Declarative Pipelines (DLT)** and **Unity Catalog Managed Tables**:

* **Medallion Architecture (`Bronze` → `Silver` → `Gold`):**

  * **Bronze (12 Tables):** Append-only raw Delta tables preserving source fidelity with technical metadata (`_ingest_ts`, `_source_file`, `_source_system`, `_batch_id`, Kafka offsets, and `_rescued_data`).

  * **Silver (15 Tables):** Cleansed, typed, deduplicated tables with enforceable DLT Data Quality expectations (`@dlt.expect_all_or_drop`), a centralized quarantine table (`silver.quarantine_bad_records`), nested JSON parsing (`from_json`, `posexplode_outer`, `explode_outer(flatten(...))`), watermarked streaming deduplication (`inventory_events`), and declarative SCD Type 2 tracking (`silver.customers_scd2` via `dlt.apply_changes`).

  * **Gold (21 Tables):** Business-ready Star Schema (6 conformed dimensions, 5 fact tables + `bridge_order_promotions` to prevent revenue fan-out), 7 pre-aggregated KPI tables (`agg_*`), and 2 innovation tables (`agg_product_affinity` Market Basket Analysis and `agg_customer_rfm_segments` RFM Segmentation).

* **Environment Parameterization:**

  * All environment seeding and verification notebooks accept a `catalog` widget (defaulting to `maven_dev`), and DLT pipelines read `landing_path` and `batch_id` from pipeline configuration—enabling zero-code-change promotion across `maven_dev`, `maven_test`, and `maven_prod`.

* **Compute & Orchestration Strategy:**

  * **All-Purpose Cluster:** Used for interactive development, data profiling, synthetic data generation, and ad-hoc verification (with auto-termination enabled).

  * **Lakeflow & SQL:** Lakeflow Declarative Pipelines (DLT), Lakeflow Jobs (`DLT` → `04_gold_verify_and_reconcile.py`), and SQL Warehouses for scheduled workflows, streaming, and AI/BI dashboards.

* **Governance, Security & Observability:**

  * Unity Catalog with isolated environment catalogs (`maven_dev`, `maven_test`, `maven_prod`), Managed Tables, least-privilege RBAC, dynamic Row-Level Security (RLS) on `sales_region`, dynamic Column Masking on customer PII (`first_name`, `last_name`, `email`), `FINANCIAL` tagging on `dim_product.cost`, Access Connector Managed Identity for ADLS Gen2, Azure Key Vault-backed secret scope (`kv-pysparksurvivors`), published DLT Event Logs (`ops.dlt_event_log`), and automated reconciliation logging (`ops.reconciliation_results`).

* **DevOps:** Trunk-based Git workflow (short-lived feature branches + PR reviews into `main`), Databricks Asset Bundles (DABs) for `DEV`/`TEST`/`PROD`, and automated CI/CD.

## 3. Progress & Completed Milestones

### Platform, Environment & Seeding (`env/`) — Completed

* **ADLS Gen2 (`pysparksurvivors1`):** Provisioned Hierarchical Namespace storage with `capstone/landing/{dev, test, prod}` (human-readable raw & synthetic volumes) and `capstone/uc-{dev, test, prod}` (Unity Catalog managed storage roots).

* **Unity Catalog (`env/bootstrap/00-bootstrap.py`):** Provisioned `maven_dev`, `maven_test`, and `maven_prod` catalogs with `landing`, `bronze`, `silver`, `gold`, `ops`, and `governance` schemas plus External/Managed Volumes.

* **Parameterized Data Generators & External Feeds (`env/seeding_scripts/`):**

  * `generate_adls_synthetic.py`: Deterministic 2024–2026 POS transactions, aligned returns, calendar, promotions, product family mappings, batch JSON order amendments (including Section T acceptance test `E1001` and edge-case defects), and `test_drops/transactions_schema_evo.csv`.

  * `seed_and_extract_mongo.py` & `mongo_incremental_demo.py`: MongoDB Atlas (`maven_market`) seeding with ~3% DQ defect injection and watermark-based incremental `.jsonl` extraction.

  * `generate_kafka_events.py`: Continuous Confluent Cloud producer (`online-orders`, `inventory-events`) synced with MongoDB keys and ~4% injected DQ defects.

### Bronze Layer (`src/bronze/`) — Completed

* `01_bronze_autoloader.py`: Config-driven Auto Loader (`cloudFiles`) ingestion for all 10 batch/extract sources with schema evolution and `_rescued_data`.

* `02_bronze_kafka.py`: Direct Structured Streaming ingestion from Confluent Cloud topics into `bronze.kafka_online_orders` and `bronze.kafka_inventory_events`.

* **Observability:** Enabled Unity Catalog-published DLT Event Logs (`ops.dlt_event_log`).

### Silver Layer (`src/silver/`) — Built (Finalizing Code Review Fixes)

* `01_silver_dimensions.py`: Cleansed `calendar`, `product_family_map`, `regions`, `stores` (enriched with `sales_region`), and `promotions`.

* `02_silver_mongo_master.py`: `customers_scd2` (SCD Type 2 via `dlt.apply_changes`) and `products` (department enrichment + negative-price quarantine).

* `03_silver_batch_facts.py`: Deduplicated `sales_transactions` and `returns`.

* `04_silver_streaming_json.py`: Unified Kafka + Batch JSON orders split into `order_events`, `order_headers`, `order_lines`, and `order_promos`, watermarked `inventory_events`, and centralized `quarantine_bad_records`.

* `05_silver_dq_verification.py`: Standalone SQL verification for row counts, quarantine breakdown, and `O1001` anti-fan-out reconciliation.

### Gold Layer (`src/gold/`) — Built (Finalizing Code Review Fixes)

* `01_gold_dimensions.py`: `dim_date`, `dim_region`, `dim_store`, `dim_product`, `dim_promotion`, and `dim_customer` (SCD Type 2 + seeded `customer_sk = -1` Unknown row).

* `02_gold_facts.py`: `fact_sales` (point-in-time SCD2 join), `fact_returns`, `fact_online_orders` (anti-fan-out discount math), `fact_online_order_lines`, `bridge_order_promotions`, and `fact_inventory_events`.

* `03_gold_aggregates.py`: 7 pre-aggregated KPI tables (`agg_revenue_region_month`, `agg_profit_department_month`, `agg_returns_rate_month`, `agg_top_stores`, `agg_top_products`, `agg_customer_loyalty`, `agg_orders_per_minute`).

* `04_gold_verify_and_reconcile.py`: Standalone parameterized reconciliation notebook logging `PASS`/`FAIL` into `ops.reconciliation_results`.

* `05_gold_innovation.py`: `agg_product_affinity` (Support, Confidence, Lift) and `agg_customer_rfm_segments` (non-PII RFM scoring).

### Up Next

* **Unity Catalog Governance:** RBAC grants, dynamic Row-Level Security (`sales_region`), dynamic Column Masking (customer PII), and `FINANCIAL` column tags.

* **Orchestration, BI & DevOps:** Lakeflow Job (`DLT` → `04_gold_verify_and_reconcile.py`), AI/BI Executive/Operations/Observability dashboards, DABs (`databricks.yml`), and CI/CD promotion to `maven_test` and `maven_prod`.

## 4. Repository Structure

```text
Maven-Lakehouse/
├── README.md
├── databricks.yml                           # (Planned) DABs configuration (dev / test / prod targets)
├── env/
│   ├── bootstrap/
│   │   └── 00-bootstrap.py                  # One-time UC catalogs, schemas, and volumes DDL
│   └── seeding_scripts/
│       ├── generate_adls_synthetic.py       # Parameterized synthetic CSV/JSON landing generator
│       ├── seed_and_extract_mongo.py        # Parameterized MongoDB Atlas seeder & initial extract
│       ├── mongo_incremental_demo.py        # Parameterized watermark-based MongoDB CDC demo
│       └── generate_kafka_events.py         # Interactive Confluent Cloud Kafka producer
├── src/
│   ├── bronze/
│   │   ├── 01_bronze_autoloader.py          # DLT: 10 Auto Loader Bronze tables
│   │   └── 02_bronze_kafka.py               # DLT: 2 Confluent Kafka Bronze streaming tables
│   ├── silver/
│   │   ├── 01_silver_dimensions.py          # DLT: Cleansed reference dimensions
│   │   ├── 02_silver_mongo_master.py        # DLT: customers_scd2 (AUTO CDC) & products
│   │   ├── 03_silver_batch_facts.py         # DLT: sales_transactions & returns
│   │   ├── 04_silver_streaming_json.py      # DLT: Unified orders, inventory_events & quarantine
│   │   └── 05_silver_dq_verification.py     # Standalone Silver DQ & O1001 verification SQL
│   └── gold/
│       ├── 01_gold_dimensions.py            # DLT: 6 conformed Gold dimensions
│       ├── 02_gold_facts.py                 # DLT: 5 Gold facts + bridge_order_promotions
│       ├── 03_gold_aggregates.py            # DLT: 7 KPI summary Materialized Views
│       ├── 04_gold_verify_and_reconcile.py  # Standalone Source-to-Gold reconciliation task
│       └── 05_gold_innovation.py            # DLT: Market Basket Affinity & RFM Segmentation
├── sql/                                     # (Planned) UC RBAC grants, RLS & Column Masking UDFs
├── resources/                               # (Planned) Lakeflow Pipeline, Job & Dashboard YAML
├── docs/                                    # (Planned) Architecture diagrams, metric glossary, runbook
└── .github/workflows/                       # (Planned) CI/CD workflows
```

## Bundle deployments

The bundle lives on `newupdated.feature`. DEV is deployed manually with `databricks bundle deploy -t dev`. The three targets reuse their deployed job, pipeline and dashboard IDs. All recurring Databricks schedules stay paused. GitHub deployment runs execute the master once and use compute credits.

To enable CI/CD, a repository administrator must configure the `test` and `production` environments with their respective `DATABRICKS_CLIENT_ID` variables. Configure Databricks workload identity federation for the repository and the matching environment on each deployment principal. The principals need access to manage their existing bundle deployments. In GitHub, allow the feature branch and release tags for TEST and only release tags for production. Require an independent production reviewer, prevent self-review, and disable administrator bypass.

Enable `MM_ENABLE_TEST_CI` to deploy TEST on branch pushes. With `MM_ENABLE_PROD_DEPLOYMENTS` enabled, publishing a Git tag of the form `maven-market-v1.2.3` validates and runs TEST at that commit. PROD can deploy after TEST passes and a reviewer approves the production environment. The workflow refuses plans that would create or delete existing bundle resources. To roll back bundle definitions, publish a new release tag pointing to a known-good, reviewed commit that includes these workflows. The promotion runs TEST again. Bundle rollback does not roll back table contents or remove catalog policies.

The deployment smoke check verifies the six schemas, three landing volumes, runtime grants and paused master using metadata calls. The master runs the unit, integration, smoke and system tests. A catalog administrator can generate the TEST or PROD Gold policy SQL with `python resources/gold_governance.py <catalog> <runtime-application-id>`. Apply it to the existing Gold objects before the corresponding master run, which verifies the bindings and runtime reads.
