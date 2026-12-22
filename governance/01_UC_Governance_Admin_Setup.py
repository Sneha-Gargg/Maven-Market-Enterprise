# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Notebook 1: Unity Catalog Governance, Security & Audit Setup (Admin Run)
# MAGIC **Run As:** `Sneha Garg` (`maven_admins` — Metastore / Catalog Admin)
# MAGIC
# MAGIC **Capstone Requirements Covered (`M11–M12, M65–M73, A74–A75, M145–M152, M155`):**
# MAGIC 1. **Catalog Lock-Down & Group Ownership:** Revokes broad `account users` grants and assigns catalog ownership to `maven_admins`.
# MAGIC 2. **Least-Privilege RBAC & DEV/TEST/PROD Isolation:** Grants `maven_engineers` build rights in `maven_dev` only (read-only in `maven_test` and `maven_prod`), restricts business personas strictly to approved `gold` objects, and locks down `silver.quarantine_bad_records`.
# MAGIC 3. **Approved & Dynamic Secure Views:** Creates `gold.v_approved_sales_units` (non-financial Analyst view) and `gold.vw_sales_regional` (dynamic regional & profit-restricted view).
# MAGIC 4. **Dynamic Column Masking (`SET MASK`):** Attaches `NULL`-preserving PII masks (`mask_pii_str`) on `gold.dim_customer` and financial masks (`mask_fin_12`, `mask_fin`, `mask_pct`) across cost, profit, and margin columns.
# MAGIC 5. **Default-Deny Row-Level Security (`SET ROW FILTER`):** Attaches `rls_sales_region` across all 10 regional Gold Materialized Views (`FALSE` / 0 rows for unassigned users).
# MAGIC 6. **Sensitive Classification Tags & Live Audit Evidence:** Applies `PII`, `FINANCIAL`, and `PAYMENT` tags, demonstrates `GRANT`/`REVOKE`, and queries `information_schema`, `system.access.table_lineage`, and `system.access.audit`.

# COMMAND ----------

# dbutils.widgets.dropdown("catalog", "maven_dev", ["maven_dev", "maven_test", "maven_prod"])
# CATALOG = dbutils.widgets.get("catalog").strip()

# me_df = spark.sql("""
# SELECT
#   current_user()                          AS executed_by,
#   is_account_group_member('maven_admins') AS is_maven_admin
# """)
# display(me_df)

# is_admin = me_df.collect()[0]["is_maven_admin"]
# if not is_admin:
#     raise PermissionError("STOP: Run Notebook 1 logged in as Sneha (member of 'maven_admins').")

# print(f"[OK] Running Unity Catalog Governance Setup on target catalog: {CATALOG}")


# def run_sql_safe(stmt: str, ignore_substrings=()):
#     """Executes SQL idempotently, optionally ignoring expected harmless messages."""
#     try:
#         return spark.sql(stmt)
#     except Exception as exc:
#         msg = str(exc)
#         if any(sub.upper() in msg.upper() for sub in ignore_substrings):
#             print(f"[SKIP] {stmt.splitlines()[0][:95]} -> {msg.splitlines()[0][:110]}")
#             return None
#         raise


# def alter_gold_object(table_name: str, alter_clause: str):
#     """Applies ALTER MATERIALIZED VIEW first (for Lakeflow DLT MVs), falling back to ALTER TABLE if needed."""
#     fqn = f"{CATALOG}.gold.{table_name}"
#     try:
#         spark.sql(f"ALTER MATERIALIZED VIEW {fqn} {alter_clause}")
#     except Exception as exc:
#         err = str(exc).upper()
#         if "NOT A MATERIALIZED VIEW" in err or "MATERIALIZED_VIEW" in err or "WRONG_COMMAND_FOR_OBJECT_TYPE" in err:
#             spark.sql(f"ALTER TABLE {fqn} {alter_clause}")
#         else:
#             raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Catalog Lock-Down, Ownership & `governance` Schema (`M11–M12, M148`)
# MAGIC Explicitly revokes `ALL PRIVILEGES`, `MANAGE`, `READ METADATA`, and `EXTERNAL USE SCHEMA` from `account users` across `maven_dev`, `maven_test`, and `maven_prod`, and sets catalog ownership to `maven_admins`.

# COMMAND ----------

# for cat in ["maven_dev", "maven_test", "maven_prod"]:
#     spark.sql(f"GRANT ALL PRIVILEGES ON CATALOG {cat} TO `maven_admins`")
#     spark.sql(f"GRANT MANAGE         ON CATALOG {cat} TO `maven_admins`")
#     run_sql_safe(
#         f"ALTER CATALOG {cat} SET OWNER TO `maven_admins`",
#         ignore_substrings=("PERMISSION_DENIED", "INSUFFICIENT_PERMISSIONS"),
#     )

#     for priv in ["ALL PRIVILEGES", "MANAGE", "READ METADATA", "EXTERNAL USE SCHEMA", "USE CATALOG", "BROWSE"]:
#         run_sql_safe(
#             f"REVOKE {priv} ON CATALOG {cat} FROM `account users`",
#             ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",),
#         )

# spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.governance")
# print(f"[OK] Catalogs locked down to RBAC groups and {CATALOG}.governance schema verified.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Least-Privilege RBAC Matrix & Environment Isolation (`M11–M12, M65–M66, M147–M148, M155`)
# MAGIC *Executed **before** creating views so Materialized View owner (`Anuj` in `maven_engineers`) passes Unity Catalog authorization checks.*

# COMMAND ----------

# # 2A. Data Engineers (Anuj): Full build rights in maven_dev ONLY; strictly READ-ONLY in maven_test & maven_prod
# spark.sql("GRANT USE CATALOG ON CATALOG maven_dev TO `maven_engineers`")
# run_sql_safe("GRANT USE SCHEMA   ON SCHEMA maven_dev.landing TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
# run_sql_safe("GRANT READ VOLUME  ON VOLUME maven_dev.landing.synthetic_files TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
# run_sql_safe("GRANT WRITE VOLUME ON VOLUME maven_dev.landing.synthetic_files TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
# run_sql_safe("GRANT READ VOLUME  ON VOLUME maven_dev.landing._checkpoints    TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
# run_sql_safe("GRANT WRITE VOLUME ON VOLUME maven_dev.landing._checkpoints    TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
# run_sql_safe("GRANT READ VOLUME  ON VOLUME maven_dev.landing.raw_files       TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))

# for sch in ["bronze", "silver", "gold", "ops", "governance"]:
#     spark.sql(f"GRANT ALL PRIVILEGES ON SCHEMA maven_dev.{sch} TO `maven_engineers`")

# # TEST & PROD Isolation for Engineers (Read-Only — cannot MODIFY or CREATE TABLE)
# run_sql_safe("GRANT USE CATALOG ON CATALOG maven_test TO `maven_engineers`", ignore_substrings=("CATALOG_NOT_FOUND",))
# run_sql_safe("GRANT USE SCHEMA  ON SCHEMA maven_test.gold TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
# run_sql_safe("GRANT SELECT      ON SCHEMA maven_test.gold TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
# run_sql_safe("REVOKE MODIFY     ON CATALOG maven_test FROM `maven_engineers`", ignore_substrings=(" CATALOG_NOT_FOUND",))
# run_sql_safe("REVOKE CREATE TABLE ON CATALOG maven_test FROM `maven_engineers`", ignore_substrings=("CATALOG_NOT_FOUND",))

# run_sql_safe("GRANT USE CATALOG ON CATALOG maven_prod TO `maven_engineers`", ignore_substrings=("CATALOG_NOT_FOUND",))
# for prod_sch in ["bronze", "silver", "gold", "ops"]:
#     run_sql_safe(f"GRANT USE SCHEMA ON SCHEMA maven_prod.{prod_sch} TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
#     run_sql_safe(f"GRANT SELECT     ON SCHEMA maven_prod.{prod_sch} TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
#     run_sql_safe(f"REVOKE MODIFY    ON SCHEMA maven_prod.{prod_sch} FROM `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
#     run_sql_safe(f"REVOKE CREATE TABLE ON SCHEMA maven_prod.{prod_sch} FROM `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))

# # 2B. Executives: Read access to Gold & Ops across all regions (no Bronze/Silver)
# spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `maven_executives`")
# spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `maven_executives`")
# spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.ops TO `maven_executives`")
# spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `maven_executives`")
# spark.sql(f"GRANT SELECT      ON SCHEMA {CATALOG}.gold TO `maven_executives`")
# spark.sql(f"GRANT SELECT      ON SCHEMA {CATALOG}.ops TO `maven_executives`")
# spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `maven_executives`")
# spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `maven_executives`")
# spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `maven_executives`")

# # 2C. Analysts: Approved non-financial Gold datasets ONLY (denied Bronze, Silver & raw fact_sales)
# spark.sql(f"REVOKE SELECT ON SCHEMA {CATALOG}.gold FROM `maven_analysts`")
# spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `maven_analysts`")
# spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `maven_analysts`")
# spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `maven_analysts`")
# spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `maven_analysts`")
# spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `maven_analysts`")
# spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `maven_analysts`")

# ANALYST_APPROVED_TABLES = [
#     "dim_customer",
#     "dim_date",
#     "dim_region",
#     "dim_store",
#     "dim_promotion",
#     "fact_inventory_events",
#     "agg_product_affinity",
#     "agg_customer_loyalty",
#     "agg_customer_rfm_segments",
#     "agg_returns_rate_month",
#     "agg_orders_per_minute",
# ]
# for tbl in ANALYST_APPROVED_TABLES:
#     spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.gold.{tbl} TO `maven_analysts`")

# # 2D. Authorized PII Compliance Readers (Ansh / Kriti): Customer dimension ONLY
# spark.sql(f"REVOKE SELECT ON SCHEMA {CATALOG}.gold FROM `maven_pii`")
# spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `maven_pii`")
# spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `maven_pii`")
# spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `maven_pii`")
# spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `maven_pii`")
# spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `maven_pii`")
# spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `maven_pii`")
# spark.sql(f"GRANT SELECT      ON TABLE {CATALOG}.gold.dim_customer TO `maven_pii`")

# # 2E. Regional Managers: Gold access dynamically restricted by RLS (denied Bronze & Silver)
# REGIONAL_GROUPS = [
#     "maven_region_north_west",
#     "maven_region_south_west",
#     "maven_region_central_west",
#     "maven_region_mexico",
#     "maven_region_canada",
# ]
# for r_grp in REGIONAL_GROUPS:
#     spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `{r_grp}`")
#     spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `{r_grp}`")
#     spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{r_grp}`")
#     spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `{r_grp}`")
#     spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `{r_grp}`")
#     spark.sql(f"GRANT SELECT      ON SCHEMA {CATALOG}.gold TO `{r_grp}`")
#     spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `{r_grp}`")

# # 2F. Unassigned Workspace User (Riddhi): Granted SELECT on fact_sales to prove Default-Deny RLS returns 0 rows (M150)
# UNASSIGNED_USER = "riddhi@sgargg902gmail.onmicrosoft.com"
# run_sql_safe(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
# run_sql_safe(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
# run_sql_safe(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
# run_sql_safe(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
# run_sql_safe(f"GRANT SELECT      ON TABLE {CATALOG}.gold.fact_sales TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))

# # 2G. Quarantine Table Protection: Strictly restricted to Admins & Engineers (M155)
# run_sql_safe(f"REVOKE SELECT ON TABLE {CATALOG}.silver.quarantine_bad_records FROM `account users`", ignore_substrings=("TABLE_OR_VIEW_NOT_FOUND",))
# run_sql_safe(f"GRANT SELECT  ON TABLE {CATALOG}.silver.quarantine_bad_records TO `maven_admins`", ignore_substrings=("TABLE_OR_VIEW_NOT_FOUND",))
# run_sql_safe(f"GRANT SELECT  ON TABLE {CATALOG}.silver.quarantine_bad_records TO `maven_engineers`", ignore_substrings=("TABLE_OR_VIEW_NOT_FOUND",))

# print("[OK] Least-privilege RBAC grants and DEV/TEST/PROD isolation applied.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Approved Non-Financial View & Dynamic Secure Regional View (`M66, M69, A75`)

# COMMAND ----------

# spark.sql(f"""
# CREATE OR REPLACE VIEW {CATALOG}.gold.v_approved_sales_units
# COMMENT 'Approved non-financial POS unit sales view for maven_analysts (hides revenue, cost, and profit).'
# AS
# SELECT
#   fs.transaction_id,
#   fs.date_key,
#   fs.store_sk,
#   fs.customer_sk,
#   p.product_id,
#   p.brand,
#   p.name AS product_name,
#   p.department,
#   fs.sales_region,
#   fs.channel,
#   fs.promo_code,
#   fs.quantity AS units_sold
# FROM {CATALOG}.gold.fact_sales fs
# JOIN {CATALOG}.gold.dim_product p
#   ON fs.product_sk = p.product_sk
# """)

# spark.sql(f"GRANT SELECT ON VIEW {CATALOG}.gold.v_approved_sales_units TO `maven_analysts`")

# spark.sql(f"""
# CREATE OR REPLACE VIEW {CATALOG}.gold.vw_sales_regional
# COMMENT 'Dynamic secure view filtering sales_region and redacting gross_profit for non-executive personas (A75).'
# AS
# SELECT
#   fs.transaction_id,
#   fs.date_key,
#   fs.store_sk,
#   fs.product_sk,
#   fs.sales_region,
#   fs.channel,
#   fs.quantity,
#   fs.net_sales,
#   CASE
#     WHEN is_account_group_member('maven_admins')
#       OR is_account_group_member('maven_engineers')
#       OR is_account_group_member('maven_executives')
#     THEN fs.gross_profit
#     ELSE NULL
#   END AS gross_profit
# FROM {CATALOG}.gold.fact_sales fs
# WHERE is_account_group_member('maven_admins')
#    OR is_account_group_member('maven_engineers')
#    OR is_account_group_member('maven_executives')
#    OR (fs.sales_region = 'North West'   AND is_account_group_member('maven_region_north_west'))
#    OR (fs.sales_region = 'South West'   AND is_account_group_member('maven_region_south_west'))
#    OR (fs.sales_region = 'Central West' AND is_account_group_member('maven_region_central_west'))
#    OR (fs.sales_region LIKE 'Mexico%'   AND is_account_group_member('maven_region_mexico'))
#    OR (fs.sales_region LIKE 'Canada%'   AND is_account_group_member('maven_region_canada'))
# """)

# print(f"[OK] Created {CATALOG}.gold.v_approved_sales_units and {CATALOG}.gold.vw_sales_regional.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Dynamic Column Masking UDFs & `SET MASK` Policies (`M68, M69, M149`)
# MAGIC * **`mask_pii_str`:** Unmasks customer PII **only** for `maven_admins` and `maven_pii`; preserves `NULL` (`WHEN val IS NULL THEN NULL`); masks all other roles (including `maven_engineers`) to `'MASKED'`.
# MAGIC * **`mask_fin_12` / `mask_fin` / `mask_pct`:** Exposes sensitive cost, gross profit, and profit margin % **only** to `maven_admins`, `maven_engineers`, and `maven_executives`; returns `NULL` for Regional Managers and Analysts.

# COMMAND ----------

# spark.sql(f"""
# CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pii_str(val STRING)
# RETURNS STRING
# COMMENT 'NULL-preserving customer PII mask: cleartext for maven_admins & maven_pii; MASKED otherwise.'
# RETURN CASE
#   WHEN is_account_group_member('maven_admins')
#     OR is_account_group_member('maven_pii') THEN val
#   WHEN val IS NULL THEN NULL
#   ELSE 'MASKED'
# END
# """)

# spark.sql(f"""
# CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_fin_12(val DECIMAL(12,2))
# RETURNS DECIMAL(12,2)
# COMMENT 'Masks DECIMAL(12,2) product cost to NULL for non-finance/executive personas.'
# RETURN CASE
#   WHEN is_account_group_member('maven_admins')
#     OR is_account_group_member('maven_engineers')
#     OR is_account_group_member('maven_executives') THEN val
#   ELSE NULL
# END
# """)

# spark.sql(f"""
# CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_fin(val DECIMAL(18,2))
# RETURNS DECIMAL(18,2)
# COMMENT 'Masks DECIMAL(18,2) cost_amount and gross_profit to NULL for non-finance/executive personas.'
# RETURN CASE
#   WHEN is_account_group_member('maven_admins')
#     OR is_account_group_member('maven_engineers')
#     OR is_account_group_member('maven_executives') THEN val
#   ELSE NULL
# END
# """)

# spark.sql(f"""
# CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pct(val DECIMAL(6,2))
# RETURNS DECIMAL(6,2)
# COMMENT 'Masks DECIMAL(6,2) profit margin percentages to NULL for non-finance/executive personas.'
# RETURN CASE
#   WHEN is_account_group_member('maven_admins')
#     OR is_account_group_member('maven_engineers')
#     OR is_account_group_member('maven_executives') THEN val
#   ELSE NULL
# END
# """)

# PII_MASKS = [
#     ("dim_customer", "first_name", "mask_pii_str"),
#     ("dim_customer", "last_name",  "mask_pii_str"),
#     ("dim_customer", "email",      "mask_pii_str"),
#     ("dim_customer", "phone",      "mask_pii_str"),
# ]

# FINANCIAL_MASKS = [
#     ("dim_product",                 "cost",              "mask_fin_12"),
#     ("fact_sales",                  "cost_amount",       "mask_fin"),
#     ("fact_sales",                  "gross_profit",      "mask_fin"),
#     ("fact_sales",                  "profit_margin_pct", "mask_pct"),
#     ("fact_returns",                "returned_cost",     "mask_fin"),
#     ("agg_revenue_region_month",    "cost_amount",       "mask_fin"),
#     ("agg_revenue_region_month",    "gross_profit",      "mask_fin"),
#     ("agg_revenue_region_month",    "margin_pct",        "mask_pct"),
#     ("agg_profit_department_month", "cost_amount",       "mask_fin"),
#     ("agg_profit_department_month", "gross_profit",      "mask_fin"),
#     ("agg_profit_department_month", "margin_pct",        "mask_pct"),
#     ("agg_top_stores",              "gross_profit",      "mask_fin"),
#     ("agg_top_products",            "gross_profit",      "mask_fin"),
# ]

# for tbl, col, fn in PII_MASKS + FINANCIAL_MASKS:
#     alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.{fn}")

# # Optional margin_pct masks if present on agg_top_stores / agg_top_products
# for opt_tbl in ["agg_top_stores", "agg_top_products"]:
#     cols = [c.name.lower() for c in spark.catalog.listColumns(f"{CATALOG}.gold.{opt_tbl}")]
#     if "margin_pct" in cols:
#         alter_gold_object(opt_tbl, f"ALTER COLUMN margin_pct SET MASK {CATALOG}.governance.mask_pct")

# print(f"[OK] Attached PII and Financial column masks across {CATALOG}.gold.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Default-Deny Dynamic Row-Level Security (`M67, M70, M150`)
# MAGIC Evaluates `sales_region` dynamically per query viewer and defaults to `FALSE` (0 rows) for unassigned users.

# COMMAND ----------

# spark.sql(f"""
# CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_sales_region(region STRING)
# RETURNS BOOLEAN
# COMMENT 'Default-deny regional row filter: all regions for admins/engineers/executives/analysts; scoped region for regional managers; FALSE otherwise.'
# RETURN (
#   is_account_group_member('maven_admins')
#   OR is_account_group_member('maven_engineers')
#   OR is_account_group_member('maven_executives')
#   OR is_account_group_member('maven_analysts')
#   OR (region = 'North West'   AND is_account_group_member('maven_region_north_west'))
#   OR (region = 'South West'   AND is_account_group_member('maven_region_south_west'))
#   OR (region = 'Central West' AND is_account_group_member('maven_region_central_west'))
#   OR (region LIKE 'Mexico%'   AND is_account_group_member('maven_region_mexico'))
#   OR (region LIKE 'Canada%'   AND is_account_group_member('maven_region_canada'))
# )
# """)

# RLS_GOLD_TABLES = [
#     "dim_region",
#     "dim_store",
#     "fact_sales",
#     "fact_returns",
#     "fact_online_orders",
#     "fact_inventory_events",
#     "agg_revenue_region_month",
#     "agg_returns_rate_month",
#     "agg_top_stores",
#     "agg_orders_per_minute",
# ]

# for tbl in RLS_GOLD_TABLES:
#     alter_gold_object(tbl, f"SET ROW FILTER {CATALOG}.governance.rls_sales_region ON (sales_region)")

# print(f"[OK] Attached default-deny RLS filter to {len(RLS_GOLD_TABLES)} regional Gold tables.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Sensitive Column Classification Tags (`M73, A74, M146`)
# MAGIC
# MAGIC | Policy Approach | Mechanism | Governance Trade-Off |
# MAGIC | :--- | :--- | :--- |
# MAGIC | **Table-Level `SET ROW FILTER` / `SET MASK`** | Binds SQL UDF directly to table/column | Enforced across SQL, Notebooks, AI/BI & Genie; requires per-table DDL |
# MAGIC | **Dynamic Secure View (`vw_sales_regional`)** | `CASE WHEN` + `WHERE is_account_group_member()` | Ideal for custom joins/projections without altering base Materialized Views |
# MAGIC | **Tag-Based ABAC (`CREATE POLICY` on Governed Tags)** | Schema/Catalog policy matching `classification = PII / FINANCIAL` | Centralized separation-of-duties; auto-protects newly created tagged columns |

# COMMAND ----------

# COLUMN_TAGS = [
#     ("dim_customer",       "first_name",        "PII"),
#     ("dim_customer",       "last_name",         "PII"),
#     ("dim_customer",       "email",             "PII"),
#     ("dim_customer",       "phone",             "PII"),
#     ("dim_product",        "cost",              "FINANCIAL"),
#     ("dim_product",        "retail_price",      "FINANCIAL"),
#     ("fact_sales",         "gross_sales",       "FINANCIAL"),
#     ("fact_sales",         "net_sales",         "FINANCIAL"),
#     ("fact_sales",         "cost_amount",       "FINANCIAL"),
#     ("fact_sales",         "gross_profit",      "FINANCIAL"),
#     ("fact_sales",         "profit_margin_pct", "FINANCIAL"),
#     ("fact_sales",         "payment_method",    "PAYMENT"),
#     ("fact_online_orders", "gross_order_value", "FINANCIAL"),
#     ("fact_online_orders", "net_order_value",   "FINANCIAL"),
#     ("fact_online_orders", "payment_method",    "PAYMENT"),
# ]

# for tbl, col, tag_val in COLUMN_TAGS:
#     alter_gold_object(tbl, f"ALTER COLUMN {col} SET TAGS ('classification' = '{tag_val}')")

# print(f"[OK] Applied {len(COLUMN_TAGS)} PII, FINANCIAL, and PAYMENT column classification tags.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Live Examiner Evidence — `SHOW GRANTS`, `REVOKE` Proof, Policy Registry, Lineage & Audit Logs (`M71–M72, M152`)

# COMMAND ----------

# print("=== 7A. Active Column Masks in Gold ===")
# display(spark.sql(f"""
# SELECT table_name, column_name, mask_name
# FROM {CATALOG}.information_schema.column_masks
# WHERE table_schema = 'gold'
# ORDER BY table_name, column_name
# """))

# print("=== 7B. Active Row Filters in Gold ===")
# display(spark.sql(f"""
# SELECT table_name, filter_name, target_columns
# FROM {CATALOG}.information_schema.row_filters
# WHERE table_schema = 'gold'
# ORDER BY table_name
# """))

# print("=== 7C. Active Sensitive Classification Tags in Gold ===")
# display(spark.sql(f"""
# SELECT table_name, column_name, tag_name, tag_value
# FROM {CATALOG}.information_schema.column_tags
# WHERE schema_name = 'gold'
# ORDER BY table_name, column_name
# """))

# print("=== 7D. Least-Privilege Grants on Gold & PROD Catalog ===")
# display(spark.sql(f"SHOW GRANTS ON SCHEMA {CATALOG}.gold"))
# display(spark.sql("SHOW GRANTS ON CATALOG maven_prod"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7E: Live `GRANT` + `REVOKE` Lifecycle Demonstration (`M152`)

# COMMAND ----------

# # Temporarily grant SELECT on silver.regions to maven_analysts, display grant, then immediately REVOKE and verify removal
# spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.silver.regions TO `maven_analysts`")
# print("=== Before REVOKE (Temporary Grant Visible) ===")
# display(spark.sql(f"SHOW GRANTS ON TABLE {CATALOG}.silver.regions"))

# spark.sql(f"REVOKE SELECT ON TABLE {CATALOG}.silver.regions FROM `maven_analysts`")
# print("=== After REVOKE (Grant Cleanly Removed) ===")
# display(spark.sql(f"SHOW GRANTS ON TABLE {CATALOG}.silver.regions"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7F: Unity Catalog Lineage & Audit Log Evidence (`M71–M72, M146, M152`)

# COMMAND ----------

# print("=== Unity Catalog Table Lineage (Bronze -> Silver -> Gold) ===")
# display(spark.sql(f"""
# SELECT
#   source_table_full_name,
#   target_table_full_name,
#   entity_type,
#   MAX(event_time) AS last_observed_at
# FROM system.access.table_lineage
# WHERE lower(source_table_full_name) LIKE '{CATALOG}.%'
#    OR lower(target_table_full_name) LIKE '{CATALOG}.%'
# GROUP BY ALL
# ORDER BY last_observed_at DESC
# LIMIT 40
# """))

# print("=== Unity Catalog Governance & Security Audit Trail ===")
# display(spark.sql("""
# SELECT
#   event_time,
#   user_identity.email AS actor,
#   service_name,
#   action_name,
#   COALESCE(request_params.full_name_arg, request_params.securable_full_name, request_params.name) AS target_object,
#   response.status_code
# FROM system.access.audit
# WHERE event_date >= date_sub(current_date(), 7)
#   AND action_name IN (
#     'updatePermissions', 'createFunction', 'alterTable', 'alterMaterializedView',
#     'createView', 'getTable', 'commandSubmit'
#   )
# ORDER BY event_time DESC
# LIMIT 50
# """))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Unity Catalog Governance, Dual-Grain RLS (`sales_region` + `country`), CLS Masking & Least-Privilege Grants
# MAGIC Idempotent operational ta
# MAGIC # sk (`apply_uc_governance`) for `maven_e2e_orchestration_job` and standalone admin execution.
# MAGIC Covers Reqs M11, M12, M65–M75, M143–M152 across `maven_dev`, `maven_test`, and `maven_prod`.

# COMMAND ----------

# from pyspark.sql import functions as F

# # ==============================================================================
# # 1. Job-Safe Widgets & Admin Caller Verification
# # ==============================================================================
# VALID_CATALOGS = ["maven_dev", "maven_test", "maven_prod"]
# dbutils.widgets.dropdown("catalog", "maven_dev", VALID_CATALOGS)
# dbutils.widgets.dropdown("restrict_managers_to_regional_tables", "YES", ["YES", "NO"])
# dbutils.widgets.dropdown("allow_regional_manager_profit", "NO", ["NO", "YES"])
# dbutils.widgets.text("custom_entitlements", "")  # Optional: "user@domain.com=CANADA;custom_grp=NORTH WEST"

# raw_catalog = dbutils.widgets.get("catalog").strip()
# if raw_catalog not in VALID_CATALOGS:
#     dbutils.widgets.remove("catalog")
#     dbutils.widgets.dropdown("catalog", "maven_dev", VALID_CATALOGS)
#     CATALOG = "maven_dev"
# else:
#     CATALOG = raw_catalog

# RESTRICT_MANAGERS_REGIONAL_ONLY = dbutils.widgets.get("restrict_managers_to_regional_tables") == "YES"
# ALLOW_MANAGER_PROFIT            = dbutils.widgets.get("allow_regional_manager_profit") == "YES"
# CUSTOM_ENTITLEMENTS_RAW         = dbutils.widgets.get("custom_entitlements").strip()

# caller_check = spark.sql("""
#     SELECT
#         current_user() AS caller,
#         is_account_group_member('maven_admins') AS is_maven_admin,
#         is_account_group_member('admins')       AS is_ws_admin
# """).first()

# if not (caller_check["is_maven_admin"] or caller_check["is_ws_admin"]):
#     raise PermissionError(
#         f"Caller '{caller_check['caller']}' must belong to 'maven_admins' (or workspace 'admins') "
#         "to execute Unity Catalog governance setup."
#     )

# spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.governance")
# print(
#     f"[INFO] Applying UC Governance on '{CATALOG}' as '{caller_check['caller']}' | "
#     f"restrict_managers_regional_only={RESTRICT_MANAGERS_REGIONAL_ONLY} | "
#     f"allow_regional_manager_profit={ALLOW_MANAGER_PROFIT}"
# )

# COMMAND ----------

# # ==============================================================================
# # 2. Governed Regional & Country Entitlement Registry (Reqs M67, M150)
# # ==============================================================================
# spark.sql(f"""
# CREATE TABLE IF NOT EXISTS {CATALOG}.governance.rls_entitlements (
#     principal_type  STRING,
#     principal_name  STRING,
#     scope_code      STRING,
#     sales_regions   ARRAY<STRING>,
#     countries       ARRAY<STRING>,
#     active          BOOLEAN,
#     updated_at      TIMESTAMP
# ) USING DELTA
# COMMENT 'Governed mapping of regional manager groups and optional user overrides to allowed sales_region and country values.'
# """)

# # Pre-wired coverage for every Maven Market country, macro-region, and sub-region
# SCOPE_DEFINITIONS = {
#     "CANADA": {
#         "groups": [
#             "maven_region_canada", "region_canada", "maven_canada",
#             "maven_regional_canada", "regional_manager_canada", "canada_managers",
#             "maven_region_canada_west", "region_canada_west",
#         ],
#         "sales_regions": ["Canada West", "Canada", "Canada East", "CANADA WEST", "CANADA", "CANADA EAST"],
#         "countries":     ["Canada", "CANADA", "canada"],
#     },
#     "MEXICO": {
#         "groups": [
#             "maven_region_mexico", "region_mexico", "maven_mexico",
#             "maven_regional_mexico", "regional_manager_mexico", "mexico_managers",
#         ],
#         "sales_regions": [
#             "Mexico Central", "Mexico West", "Mexico South", "Mexico",
#             "MEXICO CENTRAL", "MEXICO WEST", "MEXICO SOUTH", "MEXICO",
#         ],
#         "countries": ["Mexico", "MEXICO", "mexico"],
#     },
#     "MEXICO_CENTRAL": {
#         "groups": ["maven_region_mexico_central", "region_mexico_central", "maven_mexico_central"],
#         "sales_regions": ["Mexico Central", "MEXICO CENTRAL"],
#         "countries":     ["Mexico", "MEXICO", "mexico"],
#     },
#     "MEXICO_WEST": {
#         "groups": ["maven_region_mexico_west", "region_mexico_west", "maven_mexico_west"],
#         "sales_regions": ["Mexico West", "MEXICO WEST"],
#         "countries":     ["Mexico", "MEXICO", "mexico"],
#     },
#     "MEXICO_SOUTH": {
#         "groups": ["maven_region_mexico_south", "region_mexico_south", "maven_mexico_south"],
#         "sales_regions": ["Mexico South", "MEXICO SOUTH"],
#         "countries":     ["Mexico", "MEXICO", "mexico"],
#     },
#     "USA": {
#         "groups": [
#             "maven_region_usa", "region_usa", "maven_usa",
#             "maven_regional_usa", "regional_manager_usa", "usa_managers",
#             "maven_region_us", "region_us",
#         ],
#         "sales_regions": [
#             "North West", "Central West", "South West", "USA", "US", "East", "West", "North East", "South East",
#             "NORTH WEST", "CENTRAL WEST", "SOUTH WEST", "EAST", "WEST", "NORTH EAST", "SOUTH EAST",
#         ],
#         "countries": ["USA", "US", "United States", "UNITED STATES", "usa"],
#     },
#     "NORTH_WEST": {
#         "groups": ["maven_region_north_west", "region_north_west", "maven_north_west", "regional_manager_north_west"],
#         "sales_regions": ["North West", "NORTH WEST"],
#         "countries":     ["USA", "US", "United States", "UNITED STATES", "usa"],
#     },
#     "CENTRAL_WEST": {
#         "groups": ["maven_region_central_west", "region_central_west", "maven_central_west", "regional_manager_central_west"],
#         "sales_regions": ["Central West", "CENTRAL WEST"],
#         "countries":     ["USA", "US", "United States", "UNITED STATES", "usa"],
#     },
#     "SOUTH_WEST": {
#         "groups": ["maven_region_south_west", "region_south_west", "maven_south_west", "regional_manager_south_west"],
#         "sales_regions": ["South West", "SOUTH WEST"],
#         "countries":     ["USA", "US", "United States", "UNITED STATES", "usa"],
#     },
#     "ASIA": {
#         "groups": ["maven_region_asia", "region_asia", "maven_asia"],
#         "sales_regions": ["Asia", "ASIA"],
#         "countries":     ["Asia", "ASIA", "India", "INDIA", "Japan", "JAPAN", "Singapore", "SINGAPORE"],
#     },
#     "EUROPE": {
#         "groups": ["maven_region_europe", "region_europe", "maven_europe"],
#         "sales_regions": ["Europe", "EUROPE"],
#         "countries":     ["Europe", "EUROPE", "UK", "Germany", "GERMANY", "France", "FRANCE"],
#     },
# }

# seed_rows = []
# for scope_code, cfg in SCOPE_DEFINITIONS.items():
#     for grp in cfg["groups"]:
#         seed_rows.append(("GROUP", grp, scope_code, cfg["sales_regions"], cfg["countries"], True))

# # Parse optional custom_entitlements widget ("lavanya@domain.com=CANADA;my_grp=NORTH_WEST")
# if CUSTOM_ENTITLEMENTS_RAW:
#     for pair in CUSTOM_ENTITLEMENTS_RAW.split(";"):
#         if "=" not in pair:
#             continue
#         principal, raw_scope = [x.strip() for x in pair.split("=", 1)]
#         norm_scope = raw_scope.upper().replace(" ", "_")
#         if not principal or norm_scope not in SCOPE_DEFINITIONS:
#             raise ValueError(
#                 f"Invalid custom_entitlements entry '{pair}'. Valid scopes: {sorted(SCOPE_DEFINITIONS.keys())}"
#             )
#         p_type = "USER" if "@" in principal else "GROUP"
#         cfg = SCOPE_DEFINITIONS[norm_scope]
#         seed_rows.append((p_type, principal, norm_scope, cfg["sales_regions"], cfg["countries"], True))

# seed_df = spark.createDataFrame(
#     seed_rows,
#     schema="principal_type STRING, principal_name STRING, scope_code STRING, sales_regions ARRAY<STRING>, countries ARRAY<STRING>, active BOOLEAN",
# ).withColumn("updated_at", F.current_timestamp())
# seed_df.createOrReplaceTempView("_rls_seed")

# spark.sql(f"""
# MERGE INTO {CATALOG}.governance.rls_entitlements t
# USING _rls_seed s
# ON t.principal_type = s.principal_type AND t.principal_name = s.principal_name
# WHEN MATCHED THEN UPDATE SET
#     t.scope_code    = s.scope_code,
#     t.sales_regions = s.sales_regions,
#     t.countries     = s.countries,
#     t.active        = s.active,
#     t.updated_at    = s.updated_at
# WHEN NOT MATCHED THEN INSERT *
# """)

# active_entitlements = (
#     spark.table(f"{CATALOG}.governance.rls_entitlements")
#     .filter("active = true")
#     .collect()
# )
# ALL_REGIONAL_GROUPS = sorted({
#     r["principal_name"] for r in active_entitlements if r["principal_type"] == "GROUP"
# })
# print(f"[OK] Synced {len(active_entitlements)} active RLS entitlement rule(s) in '{CATALOG}.governance.rls_entitlements'.")

# COMMAND ----------

# # ==============================================================================
# # 3. Compile Pushdown-Safe Row Filter & Column Mask SQL UDFs (Reqs M67–M69, M149, M150)
# # ==============================================================================
# def _sql_quote(val: str) -> str:
#     return "'" + str(val).replace("'", "''") + "'"


# def _sql_in_list(values: list) -> str:
#     deduped = sorted(set(values), key=lambda x: x.lower())
#     return "(" + ", ".join(_sql_quote(v) for v in deduped) + ")"


# def _principal_predicate(p_type: str, p_name: str) -> str:
#     if p_type == "USER":
#         return f"LOWER( SESSION_USER() ) = LOWER({_sql_quote(p_name)})"
#     return f"IS_ACCOUNT_GROUP_MEMBER({_sql_quote(p_name)})"


# # Build compiled regional predicates (pushdown-friendly equality IN lists -> preserves Liquid Clustering pruning)
# any_regional_checks   = []
# sales_region_clauses  = []
# store_access_clauses  = []
# country_only_clauses  = []

# for r in active_entitlements:
#     p_pred  = _principal_predicate(r["principal_type"], r["principal_name"])
#     sr_in   = _sql_in_list(r["sales_regions"])
#     cnt_in  = _sql_in_list(r["countries"])

#     any_regional_checks.append(p_pred)
#     sales_region_clauses.append(f"({p_pred} AND p_sales_region IN {sr_in})")
#     store_access_clauses.append(
#         f"({p_pred} AND (p_sales_region IN {sr_in} OR (p_sales_region = 'Unknown' AND p_store_country IN {cnt_in})))"
#     )
#     country_only_clauses.append(f"({p_pred} AND p_country IN {cnt_in})")

# IS_ANY_REGIONAL_SQL    = " OR ".join(any_regional_checks) if any_regional_checks else "FALSE"
# MATCH_SALES_REGION_SQL = " OR ".join(sales_region_clauses) if sales_region_clauses else "FALSE"
# MATCH_STORE_SQL        = " OR ".join(store_access_clauses) if store_access_clauses else "FALSE"
# MATCH_COUNTRY_SQL      = " OR ".join(country_only_clauses) if country_only_clauses else "FALSE"

# GLOBAL_FULL_ACCESS_SQL = (
#     "IS_ACCOUNT_GROUP_MEMBER('maven_admins') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_executives') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('executives') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_engineers') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('data_engineers')"
# )

# GLOBAL_ANALYST_ACCESS_SQL = (
#     "IS_ACCOUNT_GROUP_MEMBER('maven_analysts') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('data_analysts') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('analysts') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_readers') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_authorized') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('pii_readers')"
# )

# PII_AUTHORIZED_SQL = (
#     "IS_ACCOUNT_GROUP_MEMBER('maven_admins') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_readers') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_authorized') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('pii_readers')"
# )

# COST_AUTHORIZED_SQL = (
#     "IS_ACCOUNT_GROUP_MEMBER('maven_admins') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_executives') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('executives') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_engineers') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('data_engineers') "
#     "OR IS_ACCOUNT_GROUP_MEMBER('maven_finance')"
# )

# PROFIT_AUTHORIZED_SQL = (
#     f"({COST_AUTHORIZED_SQL} OR ({IS_ANY_REGIONAL_SQL}))"
#     if ALLOW_MANAGER_PROFIT
#     else COST_AUTHORIZED_SQL
# )

# # Discover existing Gold objects and their exact Unity Catalog DDL keywords before replacing/binding UDFs
# gold_meta_rows = spark.sql(f"""
#     SELECT table_name, table_type
#     FROM {CATALOG}.information_schema.tables
#     WHERE table_schema = 'gold'
#       AND table_name NOT LIKE '__materialization%'
# """).collect()

# GOLD_OBJ_TYPES = {}
# for row in gold_meta_rows:
#     t_type = str(row["table_type"]).upper()
#     if t_type == "MATERIALIZED_VIEW":
#         GOLD_OBJ_TYPES[row["table_name"]] = "MATERIALIZED VIEW"
#     elif t_type == "STREAMING_TABLE":
#         GOLD_OBJ_TYPES[row["table_name"]] = "STREAMING TABLE"
#     elif t_type == "VIEW":
#         GOLD_OBJ_TYPES[row["table_name"]] = "VIEW"
#     else:
#         GOLD_OBJ_TYPES[row["table_name"]] = "TABLE"


# def alter_gold_object(table_name: str, clause: str):
#     """Executes ALTER [MATERIALIZED VIEW | STREAMING TABLE | TABLE] safely with automatic type fallback."""
#     if table_name not in GOLD_OBJ_TYPES or GOLD_OBJ_TYPES[table_name] == "VIEW":
#         return False
#     primary_kw = GOLD_OBJ_TYPES[table_name]
#     fqn = f"{CATALOG}.gold.{table_name}"
#     candidates = [primary_kw] + [k for k in ("MATERIALIZED VIEW", "STREAMING TABLE", "TABLE") if k != primary_kw]
#     last_err = None
#     for kw in candidates:
#         try:
#             spark.sql(f"ALTER {kw} {fqn} {clause}")
#             GOLD_OBJ_TYPES[table_name] = kw
#             return True
#         except Exception as e:
#             last_err = e
#             msg = str(e).upper()
#             if "WRONG_COMMAND_FOR_OBJECT_TYPE" in msg or "NOT_A_MATERIALIZED_VIEW" in msg or "EXPECTING TABLE" in msg:
#                 continue
#             raise
#     raise last_err


# def create_or_replace_udf_safely(func_name: str, ddl_sql: str, detach_row_filter_tables=None, detach_mask_targets=None):
#     """Replaces a governance UDF in place, detaching old bindings first only if an older parameter signature conflicts."""
#     try:
#         spark.sql(ddl_sql)
#     except Exception:
#         for t in (detach_row_filter_tables or []):
#             try:
#                 alter_gold_object(t, "DROP ROW FILTER")
#             except Exception:
#                 pass
#         for t, col in (detach_mask_targets or []):
#             try:
#                 alter_gold_object(t, f"ALTER COLUMN {col} DROP MASK")
#             except Exception:
#                 pass
#         spark.sql(f"DROP FUNCTION IF EXISTS {CATALOG}.governance.{func_name}")
#         spark.sql(ddl_sql)


# # 3A. Row Filter 1: sales_region-grain Gold tables
# SALES_REGION_TABLES = [
#     "dim_region",
#     "fact_sales",
#     "fact_returns",
#     "fact_online_orders",
#     "fact_inventory_events",
#     "agg_revenue_region_month",
#     "agg_returns_rate_month",
#     "agg_top_stores",
#     "agg_orders_per_minute",
# ]

# create_or_replace_udf_safely(
#     "rls_sales_region",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_sales_region(p_sales_region STRING)
#     RETURNS BOOLEAN
#     COMMENT 'Dynamic RLS filter for sales_region Gold tables. Regional membership takes precedence over maven_analysts; defaults to FALSE.'
#     RETURN
#       CASE
#         WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
#         WHEN {IS_ANY_REGIONAL_SQL} THEN (p_sales_region IS NOT NULL AND ({MATCH_SALES_REGION_SQL}))
#         WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
#         ELSE FALSE
#       END
#     """,
#     detach_row_filter_tables=SALES_REGION_TABLES + ["dim_store"],
# )

# # 3B. Row Filter 2: dim_store (checks sales_region and falls back to store_country if Unknown)
# create_or_replace_udf_safely(
#     "rls_store_access",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_store_access(p_sales_region STRING, p_store_country STRING)
#     RETURNS BOOLEAN
#     COMMENT 'Dynamic RLS filter for gold.dim_store covering both sales_region and store_country.'
#     RETURN
#       CASE
#         WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
#         WHEN {IS_ANY_REGIONAL_SQL} THEN ({MATCH_STORE_SQL})
#         WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
#         ELSE FALSE
#       END
#     """,
#     detach_row_filter_tables=["dim_store"],
# )

# # 3C. Row Filter 3: country-grain Customer Analytics & ML tables (fixes Lavanya seeing USA/Mexico!)
# COUNTRY_TABLES = [
#     "agg_customer_loyalty",
#     "agg_customer_rfm_segments",
#     "ml_customer_churn_predictions",
# ]

# create_or_replace_udf_safely(
#     "rls_country",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_country(p_country STRING)
#     RETURNS BOOLEAN
#     COMMENT 'Dynamic RLS filter for customer-grain Gold tables (country column). Restricts regional managers to assigned countries; defaults to FALSE.'
#     RETURN
#       CASE
#         WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
#         WHEN {IS_ANY_REGIONAL_SQL} THEN (p_country IS NOT NULL AND ({MATCH_COUNTRY_SQL}))
#         WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
#         ELSE FALSE
#       END
#     """,
#     detach_row_filter_tables=COUNTRY_TABLES,
# )

# # 3D. Row Filter 4: dim_customer (preserves customer_sk = -1 Unknown row for star-schema joins; filters real customers by country)
# create_or_replace_udf_safely(
#     "rls_dim_customer",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_dim_customer(p_country STRING, p_customer_sk BIGINT)
#     RETURNS BOOLEAN
#     COMMENT 'Dynamic RLS filter for gold.dim_customer preserving customer_sk = -1 while restricting customer rows by country.'
#     RETURN
#       CASE
#         WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
#         WHEN {IS_ANY_REGIONAL_SQL} THEN (p_customer_sk = -1 OR (p_country IS NOT NULL AND ({MATCH_COUNTRY_SQL})))
#         WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
#         ELSE FALSE
#       END
#     """,
#     detach_row_filter_tables=["dim_customer"],
# )

# # 3E. Column Mask 1: PII String Mask (preserves NULL per Req M149 and 'Unknown' on customer_sk = -1)
# PII_COLUMNS = [
#     ("dim_customer", "first_name"),
#     ("dim_customer", "last_name"),
#     ("dim_customer", "email"),
#     ("dim_customer", "phone"),
#     ("dim_customer", "customer_acct_num"),
# ]

# create_or_replace_udf_safely(
#     "mask_pii_str",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pii_str(val STRING)
#     RETURNS STRING
#     COMMENT 'Dynamic PII column mask for customer name, email, phone, and account number. Preserves NULL and Unknown.'
#     RETURN
#       CASE
#         WHEN val IS NULL THEN NULL
#         WHEN TRIM(val) = 'Unknown' THEN val
#         WHEN {PII_AUTHORIZED_SQL} THEN val
#         WHEN val LIKE '%@%' THEN CONCAT(LEFT(val, 1), '***@', SPLIT_PART(val, '@', 2))
#         WHEN (val LIKE '+%' OR val LIKE '%-%' OR val LIKE '%(%)%')
#              AND LENGTH(REGEXP_REPLACE(val, '[^0-9]', '')) >= 7
#         THEN CONCAT('***-***-', RIGHT(REGEXP_REPLACE(val, '[^0-9]', ''), 4))
#         ELSE '***REDACTED***'
#       END
#     """,
#     detach_mask_targets=PII_COLUMNS,
# )

# # 3F. Column Masks 2, 3 & 4: Financial Cost, Profit & Margin % (auto-matched to exact DECIMAL precision)
# COST_DEC18_TARGETS = [
#     ("fact_sales",                  "cost_amount"),
#     ("fact_returns",                "returned_cost"),
#     ("agg_revenue_region_month",    "cost_amount"),
#     ("agg_profit_department_month", "cost_amount"),
# ]
# PROFIT_DEC18_TARGETS = [
#     ("fact_sales",                  "gross_profit"),
#     ("agg_revenue_region_month",    "gross_profit"),
#     ("agg_profit_department_month", "gross_profit"),
#     ("agg_top_stores",              "gross_profit"),
#     ("agg_top_products",            "gross_profit"),
# ]
# PCT_DEC6_TARGETS = [
#     ("fact_sales",                  "profit_margin_pct"),
#     ("agg_revenue_region_month",    "margin_pct"),
#     ("agg_profit_department_month", "margin_pct"),
#     ("agg_top_stores",              "margin_pct"),
#     ("agg_top_products",            "margin_pct"),
# ]

# create_or_replace_udf_safely(
#     "mask_fin",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_fin(val DECIMAL(18,2))
#     RETURNS DECIMAL(18,2)
#     COMMENT 'Dynamic column mask for DECIMAL(18,2) cost measures.'
#     RETURN CASE WHEN {COST_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS DECIMAL(18,2)) END
#     """,
#     detach_mask_targets=COST_DEC18_TARGETS + PROFIT_DEC18_TARGETS,
# )

# create_or_replace_udf_safely(
#     "mask_profit",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_profit(val DECIMAL(18,2))
#     RETURNS DECIMAL(18,2)
#     COMMENT 'Dynamic column mask for DECIMAL(18,2) gross_profit measures.'
#     RETURN CASE WHEN {PROFIT_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS DECIMAL(18,2)) END
#     """,
#     detach_mask_targets=PROFIT_DEC18_TARGETS,
# )

# create_or_replace_udf_safely(
#     "mask_pct",
#     f"""
#     CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pct(val DECIMAL(6,2))
#     RETURNS DECIMAL(6,2)
#     COMMENT 'Dynamic column mask for DECIMAL(6,2) margin percentage measures.'
#     RETURN CASE WHEN {PROFIT_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS DECIMAL(6,2)) END
#     """,
#     detach_mask_targets=PCT_DEC6_TARGETS,
# )

# # Inspect live data type of dim_product.cost (e.g. DECIMAL(12,2) vs DECIMAL(18,2)) so SET MASK never mismatches precision
# PRODUCT_COST_MASK_FN = "mask_fin"
# if "dim_product" in GOLD_OBJ_TYPES:
#     prod_cost_type = spark.table(f"{CATALOG}.gold.dim_product").schema["cost"].dataType.simpleString().upper()
#     if prod_cost_type != "DECIMAL(18,2)":
#         PRODUCT_COST_MASK_FN = "mask_fin_product_cost"
#         create_or_replace_udf_safely(
#             PRODUCT_COST_MASK_FN,
#             f"""
#             CREATE OR REPLACE FUNCTION {CATALOG}.governance.{PRODUCT_COST_MASK_FN}(val {prod_cost_type})
#             RETURNS {prod_cost_type}
#             COMMENT 'Precision-matched dynamic column mask for gold.dim_product.cost ({prod_cost_type}).'
#             RETURN CASE WHEN {COST_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS {prod_cost_type}) END
#             """,
#             detach_mask_targets=[("dim_product", "cost")],
#         )

# print(f"[OK] Compiled and registered all RLS & CLS governance UDFs in '{CATALOG}.governance'.")

# COMMAND ----------

# # ==============================================================================
# # 4. Bind Row Filters & Column Masks Across All Gold Objects (Skips partner_* Delta Shares)
# # ==============================================================================
# rls_applied = []

# for tbl in SALES_REGION_TABLES:
#     if alter_gold_object(tbl, f"SET ROW FILTER {CATALOG}.governance.rls_sales_region ON (sales_region)"):
#         rls_applied.append((tbl, "rls_sales_region(sales_region)"))

# if alter_gold_object("dim_store", f"SET ROW FILTER {CATALOG}.governance.rls_store_access ON (sales_region, store_country)"):
#     rls_applied.append(("dim_store", "rls_store_access(sales_region, store_country)"))

# if alter_gold_object("dim_customer", f"SET ROW FILTER {CATALOG}.governance.rls_dim_customer ON (country, customer_sk)"):
#     rls_applied.append(("dim_customer", "rls_dim_customer(country, customer_sk)"))

# for tbl in COUNTRY_TABLES:
#     if alter_gold_object(tbl, f"SET ROW FILTER {CATALOG}.governance.rls_country ON (country)"):
#         rls_applied.append((tbl, "rls_country(country)"))

# cls_applied = []

# for tbl, col in PII_COLUMNS:
#     if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.mask_pii_str"):
#         cls_applied.append((tbl, col, "mask_pii_str"))

# if alter_gold_object("dim_product", f"ALTER COLUMN cost SET MASK {CATALOG}.governance.{PRODUCT_COST_MASK_FN}"):
#     cls_applied.append(("dim_product", "cost", PRODUCT_COST_MASK_FN))

# for tbl, col in COST_DEC18_TARGETS:
#     if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.mask_fin"):
#         cls_applied.append((tbl, col, "mask_fin"))

# profit_fn = "mask_profit" if ALLOW_MANAGER_PROFIT else "mask_fin"
# for tbl, col in PROFIT_DEC18_TARGETS:
#     if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.{profit_fn}"):
#         cls_applied.append((tbl, col, profit_fn))

# for tbl, col in PCT_DEC6_TARGETS:
#     if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.mask_pct"):
#         cls_applied.append((tbl, col, "mask_pct"))

# print(f"[OK] Bound Row Filters on {len(rls_applied)} Gold objects and Column Masks on {len(cls_applied)} Gold columns.")

# COMMAND ----------

# # ==============================================================================
# # 5. Sensitive Data Classification Tags (Req M73) & Dynamic Secure View (Req A75)
# # ==============================================================================
# COLUMN_TAGS = [
#     ("dim_customer", "first_name",        "data_classification", "PII"),
#     ("dim_customer", "last_name",         "data_classification", "PII"),
#     ("dim_customer", "email",             "data_classification", "PII"),
#     ("dim_customer", "phone",             "data_classification", "PII"),
#     ("dim_customer", "customer_acct_num", "data_classification", "PII"),
#     ("dim_customer", "country",           "security_control",    "RLS_KEY"),
#     ("dim_product",  "cost",              "data_classification", "FINANCIAL"),
#     ("dim_product",  "retail_price",      "data_classification", "FINANCIAL"),
#     ("fact_sales",   "payment_method",    "data_classification", "PAYMENT"),
#     ("fact_sales",   "cost_amount",       "data_classification", "FINANCIAL"),
#     ("fact_sales",   "gross_profit",      "data_classification", "FINANCIAL"),
#     ("fact_sales",   "profit_margin_pct", "data_classification", "FINANCIAL"),
#     ("fact_sales",   "sales_region",      "security_control",    "RLS_KEY"),
#     ("fact_returns", "returned_cost",     "data_classification", "FINANCIAL"),
#     ("fact_online_orders", "payment_method", "data_classification", "PAYMENT"),
#     ("agg_customer_loyalty", "country",      "security_control",    "RLS_KEY"),
#     ("agg_customer_rfm_segments", "country", "security_control",    "RLS_KEY"),
# ]

# tagged_cnt = 0
# for tbl, col, tag_k, tag_v in COLUMN_TAGS:
#     try:
#         if alter_gold_object(tbl, f"ALTER COLUMN {col} SET TAGS ('{tag_k}' = '{tag_v}')"):
#             tagged_cnt += 1
#     except Exception as tag_err:
#         print(f"[INFO] Tag note on {tbl}.{col}: {str(tag_err).splitlines()[0]}")

# # Req A75: Dynamic Secure View (useful when exposing joined/derived persona-aware KPIs without granting base table access)
# spark.sql(f"""
# CREATE OR REPLACE VIEW {CATALOG}.gold.vw_dynamic_regional_sales_summary
# COMMENT 'Req A75: Dynamic secure view combining multi-table joins with session-aware row and financial projection.'
# AS
# SELECT
#     d.year_month,
#     st.sales_region,
#     st.store_country,
#     st.store_name,
#     p.department,
#     SUM(fs.quantity)    AS units_sold,
#     SUM(fs.gross_sales) AS gross_revenue,
#     SUM(fs.net_sales)   AS net_revenue,
#     CASE
#         WHEN {PROFIT_AUTHORIZED_SQL} THEN SUM(fs.gross_profit)
#         ELSE CAST(NULL AS DECIMAL(18,2))
#     END                 AS authorized_gross_profit
# FROM {CATALOG}.gold.fact_sales fs
# JOIN {CATALOG}.gold.dim_date d    ON fs.date_key   = d.date_key
# JOIN {CATALOG}.gold.dim_store st  ON fs.store_sk   = st.store_sk
# JOIN {CATALOG}.gold.dim_product p ON fs.product_sk = p.product_sk
# WHERE
#     ({GLOBAL_FULL_ACCESS_SQL})
#     OR (({IS_ANY_REGIONAL_SQL}) AND ({MATCH_SALES_REGION_SQL.replace('p_sales_region', 'st.sales_region')}))
#     OR (NOT ({IS_ANY_REGIONAL_SQL}) AND ({GLOBAL_ANALYST_ACCESS_SQL}))
# GROUP BY d.year_month, st.sales_region, st.store_country, st.store_name, p.department
# """)
# GOLD_OBJ_TYPES["vw_dynamic_regional_sales_summary"] = "VIEW"

# print(f"[OK] Applied {tagged_cnt} classification tags and refreshed gold.vw_dynamic_regional_sales_summary.")

# COMMAND ----------

# # ==============================================================================
# # 6. Least-Privilege Permission Matrix, Default-Deny Cleanup & Prod Isolation (Reqs M11, M12, M66, M148)
# # ==============================================================================
# active_groups_applied = set()


# def _exec_priv_sql(sql_stmt: str, principal: str):
#     try:
#         spark.sql(sql_stmt)
#         active_groups_applied.add(principal)
#     except Exception as e:
#         msg = str(e).upper()
#         if any(tok in msg for tok in (
#             "PRINCIPAL_DOES_NOT_EXIST",
#             "PRINCIPAL_NOT_FOUND",
#             "COULD NOT FIND PRINCIPAL",
#             "NO_SUCH_PRIVILEGE",
#             "PRIVILEGE_NOT_GRANTED",
#         )):
#             return
#         raise


# def safe_grant(privs: str, target: str, principal: str):
#     _exec_priv_sql(f"GRANT {privs} ON {target} TO `{principal}`", principal)


# def safe_revoke(privs: str, target: str, principal: str):
#     _exec_priv_sql(f"REVOKE {privs} ON {target} FROM `{principal}`", principal)


# # 6A. Remove accidental broad grants on `account users` so unassigned users default to DENY (Reqs M67, M150)
# safe_revoke("ALL PRIVILEGES", f"CATALOG {CATALOG}", "account users")
# for _sch in ["landing", "bronze", "silver", "gold", "ops", "governance"]:
#     safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_sch}", "account users")

# # 6B. Engineers: full R/W in DEV & TEST; read-only in PROD to prove environment isolation (Req M12)
# for eng_grp in ["maven_engineers", "data_engineers"]:
#     safe_grant("USE CATALOG", f"CATALOG {CATALOG}", eng_grp)
#     for _sch in ["landing", "bronze", "silver", "gold", "ops", "governance"]:
#         safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
#     safe_grant("EXECUTE", f"SCHEMA {CATALOG}.governance", eng_grp)

#     if CATALOG == "maven_prod":
#         safe_revoke("MODIFY, CREATE TABLE", f"CATALOG {CATALOG}", eng_grp)
#         for _sch in ["bronze", "silver", "gold", "ops"]:
#             safe_revoke("MODIFY, CREATE TABLE", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
#             safe_grant("SELECT", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
#         for _vol in ["raw_files", "synthetic_files", "_checkpoints"]:
#             safe_revoke("WRITE VOLUME", f"VOLUME {CATALOG}.landing.{_vol}", eng_grp)
#     else:
#         for _sch in ["bronze", "silver", "gold", "ops"]:
#             safe_grant("SELECT, MODIFY, CREATE TABLE", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
#         safe_grant("READ VOLUME", f"VOLUME {CATALOG}.landing.raw_files", eng_grp)
#         safe_grant("READ VOLUME, WRITE VOLUME", f"VOLUME {CATALOG}.landing.synthetic_files", eng_grp)
#         safe_grant("READ VOLUME, WRITE VOLUME", f"VOLUME {CATALOG}.landing._checkpoints", eng_grp)

# # 6C. Executives: full Gold + Ops KPI views; no raw Bronze/Silver/Landing access
# for exec_grp in ["maven_executives", "executives"]:
#     for _raw_sch in ["landing", "bronze", "silver"]:
#         safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_raw_sch}", exec_grp)
#     safe_grant("USE CATALOG", f"CATALOG {CATALOG}", exec_grp)
#     safe_grant("USE SCHEMA, SELECT", f"SCHEMA {CATALOG}.gold", exec_grp)
#     safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", exec_grp)
#     safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.ops", exec_grp)
#     for _ops_obj in ["vw_dq_kpis", "dq_summary", "reconciliation_results", "vw_daily_schedule_status", "stream_health"]:
#         if spark.catalog.tableExists(f"{CATALOG}.ops.{_ops_obj}"):
#             safe_grant("SELECT", f"TABLE {CATALOG}.ops.{_ops_obj}", exec_grp)

# # Approved Gold object lists (excluding partner_* Delta Sharing staging tables)
# APPROVED_ANALYST_GOLD_OBJECTS = [
#     t for t in sorted(GOLD_OBJ_TYPES.keys()) if not t.startswith("partner_")
# ]

# REGIONAL_MANAGER_GOLD_OBJECTS = [
#     t for t in APPROVED_ANALYST_GOLD_OBJECTS
#     if t in set(
#         SALES_REGION_TABLES
#         + COUNTRY_TABLES
#         + [
#             "dim_date", "dim_store", "dim_product", "dim_promotion", "dim_customer",
#             "vw_semantic_sales_performance", "vw_dynamic_regional_sales_summary",
#         ]
#     )
# ]
# GLOBAL_ONLY_GOLD_OBJECTS = [
#     t for t in APPROVED_ANALYST_GOLD_OBJECTS if t not in set(REGIONAL_MANAGER_GOLD_OBJECTS)
# ]

# # 6D. Analysts: approved Gold ONLY (Bronze, Silver, Landing & raw Ops revoked — Reqs M66, M149, M155)
# for analyst_grp in ["maven_analysts", "data_analysts", "analysts"]:
#     for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
#         safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", analyst_grp)
#     safe_revoke("SELECT", f"SCHEMA {CATALOG}.gold", analyst_grp)
#     safe_grant("USE CATALOG", f"CATALOG {CATALOG}", analyst_grp)
#     safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", analyst_grp)
#     safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", analyst_grp)
#     for _obj in APPROVED_ANALYST_GOLD_OBJECTS:
#         safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_obj}", analyst_grp)

# # 6E. Authorized PII Readers: unmasked customer PII in Gold; zero Bronze/Silver access (Req M149)
# for pii_grp in ["maven_pii_readers", "maven_pii_authorized", "pii_readers"]:
#     for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
#         safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", pii_grp)
#     safe_grant("USE CATALOG", f"CATALOG {CATALOG}", pii_grp)
#     safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", pii_grp)
#     safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", pii_grp)
#     for _cust_obj in ["dim_customer", "agg_customer_loyalty", "agg_customer_rfm_segments", "vw_semantic_sales_performance"]:
#         if _cust_obj in GOLD_OBJ_TYPES:
#             safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_cust_obj}", pii_grp)

# # 6F. All Regional Manager Groups: strict RLS-protected & reference Gold objects only
# target_mgr_objects = REGIONAL_MANAGER_GOLD_OBJECTS if RESTRICT_MANAGERS_REGIONAL_ONLY else APPROVED_ANALYST_GOLD_OBJECTS

# for reg_grp in ALL_REGIONAL_GROUPS:
#     for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
#         safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", reg_grp)
#     # Remove any broad schema-level SELECT so global non-regional tables cannot leak unfiltered totals
#     safe_revoke("SELECT", f"SCHEMA {CATALOG}.gold", reg_grp)
#     safe_grant("USE CATALOG", f"CATALOG {CATALOG}", reg_grp)
#     safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", reg_grp)
#     safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", reg_grp)

#     for _obj in target_mgr_objects:
#         safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_obj}", reg_grp)

#     if RESTRICT_MANAGERS_REGIONAL_ONLY:
#         for _global_obj in GLOBAL_ONLY_GOLD_OBJECTS:
#             safe_revoke("SELECT", f"TABLE {CATALOG}.gold.{_global_obj}", reg_grp)

# COMMAND ----------

# # ==============================================================================
# # 7. Governance Summary & Grant Audit Output
# # ==============================================================================
# display(spark.createDataFrame(rls_applied, ["gold_object", "row_filter_policy"]))
# display(spark.createDataFrame(cls_applied, ["gold_object", "column_name", "column_mask_policy"]))
# display(spark.sql(f"SHOW GRANTS ON SCHEMA {CATALOG}.gold"))

# print(
#     f"[PASS] Governance setup complete on '{CATALOG}'. "
#     f"RLS objects={len(rls_applied)} | CLS columns={len(cls_applied)} | "
#     f"Provisioned principals matched in workspace={sorted(active_groups_applied)}"
# )

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC ### Unity Catalog Governance, Dual-Grain RLS (`sales_region` + `country`), CLS Masking & Least-Privilege Grants
# MAGIC Idempotent operational task (`apply_uc_governance`) for `maven_e2e_orchestration_job` and standalone admin execution.
# MAGIC Covers Reqs M11, M12, M65–M75, M143–M152 across `maven_dev`, `maven_test`, and `maven_prod`.

# COMMAND ----------

from pyspark.sql import functions as F

# ==============================================================================
# 1. Job-Safe Widgets & Admin Caller Verification
# ==============================================================================
VALID_CATALOGS = ["maven_dev", "maven_test", "maven_prod"]
dbutils.widgets.dropdown("catalog", "maven_dev", VALID_CATALOGS)
dbutils.widgets.dropdown("restrict_managers_to_regional_tables", "YES", ["YES", "NO"])
dbutils.widgets.dropdown("allow_regional_manager_profit", "NO", ["NO", "YES"])
dbutils.widgets.text("custom_entitlements", "")  # Optional: "user@domain.com=CANADA;custom_grp=NORTH WEST"

raw_catalog = dbutils.widgets.get("catalog").strip()
if raw_catalog not in VALID_CATALOGS:
    dbutils.widgets.remove("catalog")
    dbutils.widgets.dropdown("catalog", "maven_dev", VALID_CATALOGS)
    CATALOG = "maven_dev"
else:
    CATALOG = raw_catalog

RESTRICT_MANAGERS_REGIONAL_ONLY = dbutils.widgets.get("restrict_managers_to_regional_tables") == "YES"
ALLOW_MANAGER_PROFIT            = dbutils.widgets.get("allow_regional_manager_profit") == "YES"
CUSTOM_ENTITLEMENTS_RAW         = dbutils.widgets.get("custom_entitlements").strip()

caller_check = spark.sql("""
    SELECT
        current_user() AS caller,
        is_account_group_member('maven_admins') AS is_maven_admin,
        is_account_group_member('admins')       AS is_ws_admin
""").first()

if not (caller_check["is_maven_admin"] or caller_check["is_ws_admin"]):
    raise PermissionError(
        f"Caller '{caller_check['caller']}' must belong to 'maven_admins' (or workspace 'admins') "
        "to execute Unity Catalog governance setup."
    )

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.governance")
print(
    f"[INFO] Applying UC Governance on '{CATALOG}' as '{caller_check['caller']}' | "
    f"restrict_managers_regional_only={RESTRICT_MANAGERS_REGIONAL_ONLY} | "
    f"allow_regional_manager_profit={ALLOW_MANAGER_PROFIT}"
)

# COMMAND ----------

# ==============================================================================
# 2. Governed Regional & Country Entitlement Registry (Reqs M67, M150)
# ==============================================================================
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.governance.rls_entitlements (
    principal_type  STRING,
    principal_name  STRING,
    scope_code      STRING,
    sales_regions   ARRAY<STRING>,
    countries       ARRAY<STRING>,
    active          BOOLEAN,
    updated_at      TIMESTAMP
) USING DELTA
COMMENT 'Governed mapping of regional manager groups and optional user overrides to allowed sales_region and country values.'
""")

# Pre-wired coverage for every Maven Market country, macro-region, and sub-region
SCOPE_DEFINITIONS = {
    "CANADA": {
        "groups": [
            "maven_region_canada", "region_canada", "maven_canada",
            "maven_regional_canada", "regional_manager_canada", "canada_managers",
            "maven_region_canada_west", "region_canada_west",
        ],
        "sales_regions": ["Canada West", "Canada", "Canada East", "CANADA WEST", "CANADA", "CANADA EAST"],
        "countries":     ["Canada", "CANADA", "canada"],
    },
    "MEXICO": {
        "groups": [
            "maven_region_mexico", "region_mexico", "maven_mexico",
            "maven_regional_mexico", "regional_manager_mexico", "mexico_managers",
        ],
        "sales_regions": [
            "Mexico Central", "Mexico West", "Mexico South", "Mexico",
            "MEXICO CENTRAL", "MEXICO WEST", "MEXICO SOUTH", "MEXICO",
        ],
        "countries": ["Mexico", "MEXICO", "mexico"],
    },
    "MEXICO_CENTRAL": {
        "groups": ["maven_region_mexico_central", "region_mexico_central", "maven_mexico_central"],
        "sales_regions": ["Mexico Central", "MEXICO CENTRAL"],
        "countries":     ["Mexico", "MEXICO", "mexico"],
    },
    "MEXICO_WEST": {
        "groups": ["maven_region_mexico_west", "region_mexico_west", "maven_mexico_west"],
        "sales_regions": ["Mexico West", "MEXICO WEST"],
        "countries":     ["Mexico", "MEXICO", "mexico"],
    },
    "MEXICO_SOUTH": {
        "groups": ["maven_region_mexico_south", "region_mexico_south", "maven_mexico_south"],
        "sales_regions": ["Mexico South", "MEXICO SOUTH"],
        "countries":     ["Mexico", "MEXICO", "mexico"],
    },
    "USA": {
        "groups": [
            "maven_region_usa", "region_usa", "maven_usa",
            "maven_regional_usa", "regional_manager_usa", "usa_managers",
            "maven_region_us", "region_us",
        ],
        "sales_regions": [
            "North West", "Central West", "South West", "USA", "US", "East", "West", "North East", "South East",
            "NORTH WEST", "CENTRAL WEST", "SOUTH WEST", "EAST", "WEST", "NORTH EAST", "SOUTH EAST",
        ],
        "countries": ["USA", "US", "United States", "UNITED STATES", "usa"],
    },
    "NORTH_WEST": {
        "groups": ["maven_region_north_west", "region_north_west", "maven_north_west", "regional_manager_north_west"],
        "sales_regions": ["North West", "NORTH WEST"],
        "countries":     ["USA", "US", "United States", "UNITED STATES", "usa"],
    },
    "CENTRAL_WEST": {
        "groups": ["maven_region_central_west", "region_central_west", "maven_central_west", "regional_manager_central_west"],
        "sales_regions": ["Central West", "CENTRAL WEST"],
        "countries":     ["USA", "US", "United States", "UNITED STATES", "usa"],
    },
    "SOUTH_WEST": {
        "groups": ["maven_region_south_west", "region_south_west", "maven_south_west", "regional_manager_south_west"],
        "sales_regions": ["South West", "SOUTH WEST"],
        "countries":     ["USA", "US", "United States", "UNITED STATES", "usa"],
    },
    "ASIA": {
        "groups": ["maven_region_asia", "region_asia", "maven_asia"],
        "sales_regions": ["Asia", "ASIA"],
        "countries":     ["Asia", "ASIA", "India", "INDIA", "Japan", "JAPAN", "Singapore", "SINGAPORE"],
    },
    "EUROPE": {
        "groups": ["maven_region_europe", "region_europe", "maven_europe"],
        "sales_regions": ["Europe", "EUROPE"],
        "countries":     ["Europe", "EUROPE", "UK", "Germany", "GERMANY", "France", "FRANCE"],
    },
}

seed_rows = []
for scope_code, cfg in SCOPE_DEFINITIONS.items():
    for grp in cfg["groups"]:
        seed_rows.append(("GROUP", grp, scope_code, cfg["sales_regions"], cfg["countries"], True))

# Parse optional custom_entitlements widget ("lavanya@domain.com=CANADA;my_grp=NORTH_WEST")
if CUSTOM_ENTITLEMENTS_RAW:
    for pair in CUSTOM_ENTITLEMENTS_RAW.split(";"):
        if "=" not in pair:
            continue
        principal, raw_scope = [x.strip() for x in pair.split("=", 1)]
        norm_scope = raw_scope.upper().replace(" ", "_")
        if not principal or norm_scope not in SCOPE_DEFINITIONS:
            raise ValueError(
                f"Invalid custom_entitlements entry '{pair}'. Valid scopes: {sorted(SCOPE_DEFINITIONS.keys())}"
            )
        p_type = "USER" if "@" in principal else "GROUP"
        cfg = SCOPE_DEFINITIONS[norm_scope]
        seed_rows.append((p_type, principal, norm_scope, cfg["sales_regions"], cfg["countries"], True))

seed_df = spark.createDataFrame(
    seed_rows,
    schema="principal_type STRING, principal_name STRING, scope_code STRING, sales_regions ARRAY<STRING>, countries ARRAY<STRING>, active BOOLEAN",
).withColumn("updated_at", F.current_timestamp())
seed_df.createOrReplaceTempView("_rls_seed")

spark.sql(f"""
MERGE INTO {CATALOG}.governance.rls_entitlements t
USING _rls_seed s
ON t.principal_type = s.principal_type AND t.principal_name = s.principal_name
WHEN MATCHED THEN UPDATE SET
    t.scope_code    = s.scope_code,
    t.sales_regions = s.sales_regions,
    t.countries     = s.countries,
    t.active        = s.active,
    t.updated_at    = s.updated_at
WHEN NOT MATCHED THEN INSERT *
""")

active_entitlements = (
    spark.table(f"{CATALOG}.governance.rls_entitlements")
    .filter("active = true")
    .collect()
)
ALL_REGIONAL_GROUPS = sorted({
    r["principal_name"] for r in active_entitlements if r["principal_type"] == "GROUP"
})
print(f"[OK] Synced {len(active_entitlements)} active RLS entitlement rule(s) in '{CATALOG}.governance.rls_entitlements'.")

# COMMAND ----------

# ==============================================================================
# 3. Compile Pushdown-Safe Row Filter & Column Mask SQL UDFs (Reqs M67–M69, M149, M150)
# ==============================================================================
def _sql_quote(val: str) -> str:
    return "'" + str(val).replace("'", "''") + "'"


def _sql_in_list(values: list) -> str:
    deduped = sorted(set(values), key=lambda x: x.lower())
    return "(" + ", ".join(_sql_quote(v) for v in deduped) + ")"


def _principal_predicate(p_type: str, p_name: str) -> str:
    if p_type == "USER":
        return f"LOWER( SESSION_USER() ) = LOWER({_sql_quote(p_name)})"
    return f"IS_ACCOUNT_GROUP_MEMBER({_sql_quote(p_name)})"


# Build compiled regional predicates (pushdown-friendly equality IN lists -> preserves Liquid Clustering pruning)
any_regional_checks   = []
sales_region_clauses  = []
store_access_clauses  = []
country_only_clauses  = []

for r in active_entitlements:
    p_pred  = _principal_predicate(r["principal_type"], r["principal_name"])
    sr_in   = _sql_in_list(r["sales_regions"])
    cnt_in  = _sql_in_list(r["countries"])

    any_regional_checks.append(p_pred)
    sales_region_clauses.append(f"({p_pred} AND p_sales_region IN {sr_in})")
    store_access_clauses.append(
        f"({p_pred} AND (p_sales_region IN {sr_in} OR (p_sales_region = 'Unknown' AND p_store_country IN {cnt_in})))"
    )
    country_only_clauses.append(f"({p_pred} AND p_country IN {cnt_in})")

IS_ANY_REGIONAL_SQL    = " OR ".join(any_regional_checks) if any_regional_checks else "FALSE"
MATCH_SALES_REGION_SQL = " OR ".join(sales_region_clauses) if sales_region_clauses else "FALSE"
MATCH_STORE_SQL        = " OR ".join(store_access_clauses) if store_access_clauses else "FALSE"
MATCH_COUNTRY_SQL      = " OR ".join(country_only_clauses) if country_only_clauses else "FALSE"

# Keep the DEV orchestrator able to verify regional rows and reconcile costs after setup is rerun.
DEV_RUNTIME_SQL = (
    "session_user() = 'e231da3c-411f-4e1a-81e7-21eb07daddf2'"
    if CATALOG == "maven_dev" else "FALSE"
)

GLOBAL_FULL_ACCESS_SQL = (
    "IS_ACCOUNT_GROUP_MEMBER('maven_admins') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_executives') "
    "OR IS_ACCOUNT_GROUP_MEMBER('executives') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_engineers') "
    "OR IS_ACCOUNT_GROUP_MEMBER('data_engineers')"
)

GLOBAL_ANALYST_ACCESS_SQL = (
    "IS_ACCOUNT_GROUP_MEMBER('maven_analysts') "
    "OR IS_ACCOUNT_GROUP_MEMBER('data_analysts') "
    "OR IS_ACCOUNT_GROUP_MEMBER('analysts') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_readers') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_authorized') "
    "OR IS_ACCOUNT_GROUP_MEMBER('pii_readers')"
)

PII_AUTHORIZED_SQL = (
    "IS_ACCOUNT_GROUP_MEMBER('maven_admins') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_readers') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_authorized') "
    "OR IS_ACCOUNT_GROUP_MEMBER('pii_readers')"
)

COST_AUTHORIZED_SQL = (
    "IS_ACCOUNT_GROUP_MEMBER('maven_admins') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_executives') "
    "OR IS_ACCOUNT_GROUP_MEMBER('executives') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_engineers') "
    "OR IS_ACCOUNT_GROUP_MEMBER('data_engineers') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_finance')"
)

PROFIT_AUTHORIZED_SQL = (
    f"({COST_AUTHORIZED_SQL} OR ({IS_ANY_REGIONAL_SQL}))"
    if ALLOW_MANAGER_PROFIT
    else COST_AUTHORIZED_SQL
)

# Discover existing Gold objects and their exact Unity Catalog DDL keywords before replacing/binding UDFs
gold_meta_rows = spark.sql(f"""
    SELECT table_name, table_type
    FROM {CATALOG}.information_schema.tables
    WHERE table_schema = 'gold'
      AND table_name NOT LIKE '__materialization%'
""").collect()

GOLD_OBJ_TYPES = {}
for row in gold_meta_rows:
    t_type = str(row["table_type"]).upper()
    if t_type == "MATERIALIZED_VIEW":
        GOLD_OBJ_TYPES[row["table_name"]] = "MATERIALIZED VIEW"
    elif t_type == "STREAMING_TABLE":
        GOLD_OBJ_TYPES[row["table_name"]] = "STREAMING TABLE"
    elif t_type == "VIEW":
        GOLD_OBJ_TYPES[row["table_name"]] = "VIEW"
    else:
        GOLD_OBJ_TYPES[row["table_name"]] = "TABLE"


def alter_gold_object(table_name: str, clause: str):
    """Executes ALTER [MATERIALIZED VIEW | STREAMING TABLE | TABLE] safely with automatic type fallback."""
    if table_name not in GOLD_OBJ_TYPES or GOLD_OBJ_TYPES[table_name] == "VIEW":
        return False
    primary_kw = GOLD_OBJ_TYPES[table_name]
    fqn = f"{CATALOG}.gold.{table_name}"
    candidates = [primary_kw] + [k for k in ("MATERIALIZED VIEW", "STREAMING TABLE", "TABLE") if k != primary_kw]
    last_err = None
    for kw in candidates:
        try:
            spark.sql(f"ALTER {kw} {fqn} {clause}")
            GOLD_OBJ_TYPES[table_name] = kw
            return True
        except Exception as e:
            last_err = e
            msg = str(e).upper()
            if "WRONG_COMMAND_FOR_OBJECT_TYPE" in msg or "NOT_A_MATERIALIZED_VIEW" in msg or "EXPECTING TABLE" in msg:
                continue
            raise
    raise last_err


def create_or_replace_udf_safely(func_name: str, ddl_sql: str, detach_row_filter_tables=None, detach_mask_targets=None):
    """Replaces a governance UDF in place, detaching old bindings first only if an older parameter signature conflicts."""
    try:
        spark.sql(ddl_sql)
    except Exception:
        for t in (detach_row_filter_tables or []):
            try:
                alter_gold_object(t, "DROP ROW FILTER")
            except Exception:
                pass
        for t, col in (detach_mask_targets or []):
            try:
                alter_gold_object(t, f"ALTER COLUMN {col} DROP MASK")
            except Exception:
                pass
        spark.sql(f"DROP FUNCTION IF EXISTS {CATALOG}.governance.{func_name}")
        spark.sql(ddl_sql)


# 3A. Row Filter 1: sales_region-grain Gold tables
SALES_REGION_TABLES = [
    "dim_region",
    "fact_sales",
    "fact_returns",
    "fact_online_orders",
    "fact_inventory_events",
    "agg_revenue_region_month",
    "agg_returns_rate_month",
    "agg_top_stores",
    "agg_orders_per_minute",
]

create_or_replace_udf_safely(
    "rls_sales_region",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_sales_region(p_sales_region STRING)
    RETURNS BOOLEAN
    COMMENT 'Dynamic RLS filter for sales_region Gold tables. Regional membership takes precedence over maven_analysts; defaults to FALSE.'
    RETURN
      CASE
        WHEN {DEV_RUNTIME_SQL} THEN TRUE
        WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
        WHEN {IS_ANY_REGIONAL_SQL} THEN (p_sales_region IS NOT NULL AND ({MATCH_SALES_REGION_SQL}))
        WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
        ELSE FALSE
      END
    """,
    detach_row_filter_tables=SALES_REGION_TABLES + ["dim_store"],
)

# 3B. Row Filter 2: dim_store (checks sales_region and falls back to store_country if Unknown)
create_or_replace_udf_safely(
    "rls_store_access",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_store_access(p_sales_region STRING, p_store_country STRING)
    RETURNS BOOLEAN
    COMMENT 'Dynamic RLS filter for gold.dim_store covering both sales_region and store_country.'
    RETURN
      CASE
        WHEN {DEV_RUNTIME_SQL} THEN TRUE
        WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
        WHEN {IS_ANY_REGIONAL_SQL} THEN ({MATCH_STORE_SQL})
        WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
        ELSE FALSE
      END
    """,
    detach_row_filter_tables=["dim_store"],
)

# 3C. Row Filter 3: country-grain Customer Analytics & ML tables (fixes Lavanya seeing USA/Mexico!)
COUNTRY_TABLES = [
    "agg_customer_loyalty",
    "agg_customer_rfm_segments",
    "ml_customer_churn_predictions",
]

create_or_replace_udf_safely(
    "rls_country",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_country(p_country STRING)
    RETURNS BOOLEAN
    COMMENT 'Dynamic RLS filter for customer-grain Gold tables (country column). Restricts regional managers to assigned countries; defaults to FALSE.'
    RETURN
      CASE
        WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
        WHEN {IS_ANY_REGIONAL_SQL} THEN (p_country IS NOT NULL AND ({MATCH_COUNTRY_SQL}))
        WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
        ELSE FALSE
      END
    """,
    detach_row_filter_tables=COUNTRY_TABLES,
)

# 3D. Row Filter 4: dim_customer (preserves customer_sk = -1 Unknown row for star-schema joins; filters real customers by country)
create_or_replace_udf_safely(
    "rls_dim_customer",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_dim_customer(p_country STRING, p_customer_sk BIGINT)
    RETURNS BOOLEAN
    COMMENT 'Dynamic RLS filter for gold.dim_customer preserving customer_sk = -1 while restricting customer rows by country.'
    RETURN
      CASE
        WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
        WHEN {IS_ANY_REGIONAL_SQL} THEN (p_customer_sk = -1 OR (p_country IS NOT NULL AND ({MATCH_COUNTRY_SQL})))
        WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
        ELSE FALSE
      END
    """,
    detach_row_filter_tables=["dim_customer"],
)

# 3E. Column Mask 1: PII String Mask (preserves NULL per Req M149 and 'Unknown' on customer_sk = -1)
PII_COLUMNS = [
    ("dim_customer", "first_name"),
    ("dim_customer", "last_name"),
    ("dim_customer", "email"),
    ("dim_customer", "phone"),
    ("dim_customer", "customer_acct_num"),
]

create_or_replace_udf_safely(
    "mask_pii_str",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pii_str(val STRING)
    RETURNS STRING
    COMMENT 'Dynamic PII column mask for customer name, email, phone, and account number. Preserves NULL and Unknown.'
    RETURN
      CASE
        WHEN val IS NULL THEN NULL
        WHEN TRIM(val) = 'Unknown' THEN val
        WHEN {PII_AUTHORIZED_SQL} THEN val
        WHEN val LIKE '%@%' THEN CONCAT(LEFT(val, 1), '***@', SPLIT_PART(val, '@', 2))
        WHEN (val LIKE '+%' OR val LIKE '%-%' OR val LIKE '%(%)%')
             AND LENGTH(REGEXP_REPLACE(val, '[^0-9]', '')) >= 7
        THEN CONCAT('***-***-', RIGHT(REGEXP_REPLACE(val, '[^0-9]', ''), 4))
        ELSE '***REDACTED***'
      END
    """,
    detach_mask_targets=PII_COLUMNS,
)

# 3F. Column Masks 2, 3 & 4: Financial Cost, Profit & Margin % (auto-matched to exact DECIMAL precision)
COST_DEC18_TARGETS = [
    ("fact_sales",                  "cost_amount"),
    ("fact_returns",                "returned_cost"),
    ("agg_revenue_region_month",    "cost_amount"),
    ("agg_profit_department_month", "cost_amount"),
]
PROFIT_DEC18_TARGETS = [
    ("fact_sales",                  "gross_profit"),
    ("agg_revenue_region_month",    "gross_profit"),
    ("agg_profit_department_month", "gross_profit"),
    ("agg_top_stores",              "gross_profit"),
    ("agg_top_products",            "gross_profit"),
]
PCT_DEC6_TARGETS = [
    ("fact_sales",                  "profit_margin_pct"),
    ("agg_revenue_region_month",    "margin_pct"),
    ("agg_profit_department_month", "margin_pct"),
    ("agg_top_stores",              "margin_pct"),
    ("agg_top_products",            "margin_pct"),
]

create_or_replace_udf_safely(
    "mask_fin",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_fin(val DECIMAL(18,2))
    RETURNS DECIMAL(18,2)
    COMMENT 'Dynamic column mask for DECIMAL(18,2) cost measures.'
    RETURN CASE WHEN ({DEV_RUNTIME_SQL}) OR ({COST_AUTHORIZED_SQL}) THEN val ELSE CAST(NULL AS DECIMAL(18,2)) END
    """,
    detach_mask_targets=COST_DEC18_TARGETS + PROFIT_DEC18_TARGETS,
)

create_or_replace_udf_safely(
    "mask_profit",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_profit(val DECIMAL(18,2))
    RETURNS DECIMAL(18,2)
    COMMENT 'Dynamic column mask for DECIMAL(18,2) gross_profit measures.'
    RETURN CASE WHEN {PROFIT_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS DECIMAL(18,2)) END
    """,
    detach_mask_targets=PROFIT_DEC18_TARGETS,
)

create_or_replace_udf_safely(
    "mask_pct",
    f"""
    CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pct(val DECIMAL(6,2))
    RETURNS DECIMAL(6,2)
    COMMENT 'Dynamic column mask for DECIMAL(6,2) margin percentage measures.'
    RETURN CASE WHEN {PROFIT_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS DECIMAL(6,2)) END
    """,
    detach_mask_targets=PCT_DEC6_TARGETS,
)

# Inspect live data type of dim_product.cost (e.g. DECIMAL(12,2) vs DECIMAL(18,2)) so SET MASK never mismatches precision
PRODUCT_COST_MASK_FN = "mask_fin"
if "dim_product" in GOLD_OBJ_TYPES:
    prod_cost_type = spark.table(f"{CATALOG}.gold.dim_product").schema["cost"].dataType.simpleString().upper()
    if prod_cost_type != "DECIMAL(18,2)":
        PRODUCT_COST_MASK_FN = "mask_fin_product_cost"
        create_or_replace_udf_safely(
            PRODUCT_COST_MASK_FN,
            f"""
            CREATE OR REPLACE FUNCTION {CATALOG}.governance.{PRODUCT_COST_MASK_FN}(val {prod_cost_type})
            RETURNS {prod_cost_type}
            COMMENT 'Precision-matched dynamic column mask for gold.dim_product.cost ({prod_cost_type}).'
            RETURN CASE WHEN ({DEV_RUNTIME_SQL}) OR ({COST_AUTHORIZED_SQL}) THEN val ELSE CAST(NULL AS {prod_cost_type}) END
            """,
            detach_mask_targets=[("dim_product", "cost")],
        )

print(f"[OK] Compiled and registered all RLS & CLS governance UDFs in '{CATALOG}.governance'.")

# COMMAND ----------

# ==============================================================================
# 4. Bind Row Filters & Column Masks Across All Gold Objects (Skips partner_* Delta Shares)
# ==============================================================================
rls_applied = []

for tbl in SALES_REGION_TABLES:
    if alter_gold_object(tbl, f"SET ROW FILTER {CATALOG}.governance.rls_sales_region ON (sales_region)"):
        rls_applied.append((tbl, "rls_sales_region(sales_region)"))

if alter_gold_object("dim_store", f"SET ROW FILTER {CATALOG}.governance.rls_store_access ON (sales_region, store_country)"):
    rls_applied.append(("dim_store", "rls_store_access(sales_region, store_country)"))

if alter_gold_object("dim_customer", f"SET ROW FILTER {CATALOG}.governance.rls_dim_customer ON (country, customer_sk)"):
    rls_applied.append(("dim_customer", "rls_dim_customer(country, customer_sk)"))

for tbl in COUNTRY_TABLES:
    if alter_gold_object(tbl, f"SET ROW FILTER {CATALOG}.governance.rls_country ON (country)"):
        rls_applied.append((tbl, "rls_country(country)"))

cls_applied = []

for tbl, col in PII_COLUMNS:
    if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.mask_pii_str"):
        cls_applied.append((tbl, col, "mask_pii_str"))

if alter_gold_object("dim_product", f"ALTER COLUMN cost SET MASK {CATALOG}.governance.{PRODUCT_COST_MASK_FN}"):
    cls_applied.append(("dim_product", "cost", PRODUCT_COST_MASK_FN))

for tbl, col in COST_DEC18_TARGETS:
    if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.mask_fin"):
        cls_applied.append((tbl, col, "mask_fin"))

profit_fn = "mask_profit" if ALLOW_MANAGER_PROFIT else "mask_fin"
for tbl, col in PROFIT_DEC18_TARGETS:
    if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.{profit_fn}"):
        cls_applied.append((tbl, col, profit_fn))

for tbl, col in PCT_DEC6_TARGETS:
    if alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.mask_pct"):
        cls_applied.append((tbl, col, "mask_pct"))

print(f"[OK] Bound Row Filters on {len(rls_applied)} Gold objects and Column Masks on {len(cls_applied)} Gold columns.")

# COMMAND ----------

# ==============================================================================
# 5. Sensitive Data Classification Tags (Req M73) & Dynamic Secure View (Req A75)
# ==============================================================================
COLUMN_TAGS = [
    ("dim_customer", "first_name",        "data_classification", "PII"),
    ("dim_customer", "last_name",         "data_classification", "PII"),
    ("dim_customer", "email",             "data_classification", "PII"),
    ("dim_customer", "phone",             "data_classification", "PII"),
    ("dim_customer", "customer_acct_num", "data_classification", "PII"),
    ("dim_customer", "country",           "security_control",    "RLS_KEY"),
    ("dim_product",  "cost",              "data_classification", "FINANCIAL"),
    ("dim_product",  "retail_price",      "data_classification", "FINANCIAL"),
    ("fact_sales",   "payment_method",    "data_classification", "PAYMENT"),
    ("fact_sales",   "cost_amount",       "data_classification", "FINANCIAL"),
    ("fact_sales",   "gross_profit",      "data_classification", "FINANCIAL"),
    ("fact_sales",   "profit_margin_pct", "data_classification", "FINANCIAL"),
    ("fact_sales",   "sales_region",      "security_control",    "RLS_KEY"),
    ("fact_returns", "returned_cost",     "data_classification", "FINANCIAL"),
    ("fact_online_orders", "payment_method", "data_classification", "PAYMENT"),
    ("agg_customer_loyalty", "country",      "security_control",    "RLS_KEY"),
    ("agg_customer_rfm_segments", "country", "security_control",    "RLS_KEY"),
]

tagged_cnt = 0
for tbl, col, tag_k, tag_v in COLUMN_TAGS:
    try:
        if alter_gold_object(tbl, f"ALTER COLUMN {col} SET TAGS ('{tag_k}' = '{tag_v}')"):
            tagged_cnt += 1
    except Exception as tag_err:
        print(f"[INFO] Tag note on {tbl}.{col}: {str(tag_err).splitlines()[0]}")

# Req A75: Dynamic Secure View (useful when exposing joined/derived persona-aware KPIs without granting base table access)
spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.vw_dynamic_regional_sales_summary
COMMENT 'Req A75: Dynamic secure view combining multi-table joins with session-aware row and financial projection.'
AS
SELECT
    d.year_month,
    st.sales_region,
    st.store_country,
    st.store_name,
    p.department,
    SUM(fs.quantity)    AS units_sold,
    SUM(fs.gross_sales) AS gross_revenue,
    SUM(fs.net_sales)   AS net_revenue,
    CASE
        WHEN {PROFIT_AUTHORIZED_SQL} THEN SUM(fs.gross_profit)
        ELSE CAST(NULL AS DECIMAL(18,2))
    END                 AS authorized_gross_profit
FROM {CATALOG}.gold.fact_sales fs
JOIN {CATALOG}.gold.dim_date d    ON fs.date_key   = d.date_key
JOIN {CATALOG}.gold.dim_store st  ON fs.store_sk   = st.store_sk
JOIN {CATALOG}.gold.dim_product p ON fs.product_sk = p.product_sk
WHERE
    ({GLOBAL_FULL_ACCESS_SQL})
    OR (({IS_ANY_REGIONAL_SQL}) AND ({MATCH_SALES_REGION_SQL.replace('p_sales_region', 'st.sales_region')}))
    OR (NOT ({IS_ANY_REGIONAL_SQL}) AND ({GLOBAL_ANALYST_ACCESS_SQL}))
GROUP BY d.year_month, st.sales_region, st.store_country, st.store_name, p.department
""")
GOLD_OBJ_TYPES["vw_dynamic_regional_sales_summary"] = "VIEW"

print(f"[OK] Applied {tagged_cnt} classification tags and refreshed gold.vw_dynamic_regional_sales_summary.")

# COMMAND ----------

# ==============================================================================
# 6. Least-Privilege Permission Matrix, Default-Deny Cleanup & Prod Isolation (Reqs M11, M12, M66, M148)
# ==============================================================================
active_groups_applied = set()


def _exec_priv_sql(sql_stmt: str, principal: str):
    try:
        spark.sql(sql_stmt)
        active_groups_applied.add(principal)
    except Exception as e:
        msg = str(e).upper()
        if any(tok in msg for tok in (
            "PRINCIPAL_DOES_NOT_EXIST",
            "PRINCIPAL_NOT_FOUND",
            "COULD NOT FIND PRINCIPAL",
            "NO_SUCH_PRIVILEGE",
            "PRIVILEGE_NOT_GRANTED",
        )):
            return
        raise


def safe_grant(privs: str, target: str, principal: str):
    _exec_priv_sql(f"GRANT {privs} ON {target} TO `{principal}`", principal)


def safe_revoke(privs: str, target: str, principal: str):
    _exec_priv_sql(f"REVOKE {privs} ON {target} FROM `{principal}`", principal)


# 6A. Remove accidental broad grants on `account users` so unassigned users default to DENY (Reqs M67, M150)
safe_revoke("ALL PRIVILEGES", f"CATALOG {CATALOG}", "account users")
for _sch in ["landing", "bronze", "silver", "gold", "ops", "governance"]:
    safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_sch}", "account users")

# 6B. Engineers: full R/W in DEV & TEST; read-only in PROD to prove environment isolation (Req M12)
for eng_grp in ["maven_engineers", "data_engineers"]:
    safe_grant("USE CATALOG", f"CATALOG {CATALOG}", eng_grp)
    for _sch in ["landing", "bronze", "silver", "gold", "ops", "governance"]:
        safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
    safe_grant("EXECUTE", f"SCHEMA {CATALOG}.governance", eng_grp)

    if CATALOG == "maven_prod":
        safe_revoke("MODIFY, CREATE TABLE", f"CATALOG {CATALOG}", eng_grp)
        for _sch in ["bronze", "silver", "gold", "ops"]:
            safe_revoke("MODIFY, CREATE TABLE", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
            safe_grant("SELECT", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
        for _vol in ["raw_files", "synthetic_files", "_checkpoints"]:
            safe_revoke("WRITE VOLUME", f"VOLUME {CATALOG}.landing.{_vol}", eng_grp)
    else:
        for _sch in ["bronze", "silver", "gold", "ops"]:
            safe_grant("SELECT, MODIFY, CREATE TABLE", f"SCHEMA {CATALOG}.{_sch}", eng_grp)
        safe_grant("READ VOLUME", f"VOLUME {CATALOG}.landing.raw_files", eng_grp)
        safe_grant("READ VOLUME, WRITE VOLUME", f"VOLUME {CATALOG}.landing.synthetic_files", eng_grp)
        safe_grant("READ VOLUME, WRITE VOLUME", f"VOLUME {CATALOG}.landing._checkpoints", eng_grp)

# 6C. Executives: full Gold + Ops KPI views; no raw Bronze/Silver/Landing access
for exec_grp in ["maven_executives", "executives"]:
    for _raw_sch in ["landing", "bronze", "silver"]:
        safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_raw_sch}", exec_grp)
    safe_grant("USE CATALOG", f"CATALOG {CATALOG}", exec_grp)
    safe_grant("USE SCHEMA, SELECT", f"SCHEMA {CATALOG}.gold", exec_grp)
    safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", exec_grp)
    safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.ops", exec_grp)
    for _ops_obj in ["vw_dq_kpis", "dq_summary", "reconciliation_results", "vw_daily_schedule_status", "stream_health"]:
        if spark.catalog.tableExists(f"{CATALOG}.ops.{_ops_obj}"):
            safe_grant("SELECT", f"TABLE {CATALOG}.ops.{_ops_obj}", exec_grp)

# Approved Gold object lists (excluding partner_* Delta Sharing staging tables)
APPROVED_ANALYST_GOLD_OBJECTS = [
    t for t in sorted(GOLD_OBJ_TYPES.keys()) if not t.startswith("partner_")
]

REGIONAL_MANAGER_GOLD_OBJECTS = [
    t for t in APPROVED_ANALYST_GOLD_OBJECTS
    if t in set(
        SALES_REGION_TABLES
        + COUNTRY_TABLES
        + [
            "dim_date", "dim_store", "dim_product", "dim_promotion", "dim_customer",
            "vw_semantic_sales_performance", "vw_dynamic_regional_sales_summary",
        ]
    )
]
GLOBAL_ONLY_GOLD_OBJECTS = [
    t for t in APPROVED_ANALYST_GOLD_OBJECTS if t not in set(REGIONAL_MANAGER_GOLD_OBJECTS)
]

# 6D. Analysts: approved Gold ONLY (Bronze, Silver, Landing & raw Ops revoked — Reqs M66, M149, M155)
for analyst_grp in ["maven_analysts", "data_analysts", "analysts"]:
    for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
        safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", analyst_grp)
    safe_revoke("SELECT", f"SCHEMA {CATALOG}.gold", analyst_grp)
    safe_grant("USE CATALOG", f"CATALOG {CATALOG}", analyst_grp)
    safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", analyst_grp)
    safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", analyst_grp)
    for _obj in APPROVED_ANALYST_GOLD_OBJECTS:
        safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_obj}", analyst_grp)

# 6E. Authorized PII Readers: unmasked customer PII in Gold; zero Bronze/Silver access (Req M149)
for pii_grp in ["maven_pii_readers", "maven_pii_authorized", "pii_readers"]:
    for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
        safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", pii_grp)
    safe_grant("USE CATALOG", f"CATALOG {CATALOG}", pii_grp)
    safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", pii_grp)
    safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", pii_grp)
    for _cust_obj in ["dim_customer", "agg_customer_loyalty", "agg_customer_rfm_segments", "vw_semantic_sales_performance"]:
        if _cust_obj in GOLD_OBJ_TYPES:
            safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_cust_obj}", pii_grp)

# 6F. All Regional Manager Groups: strict RLS-protected & reference Gold objects only
target_mgr_objects = REGIONAL_MANAGER_GOLD_OBJECTS if RESTRICT_MANAGERS_REGIONAL_ONLY else APPROVED_ANALYST_GOLD_OBJECTS

for reg_grp in ALL_REGIONAL_GROUPS:
    for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
        safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", reg_grp)
    # Remove any broad schema-level SELECT so global non-regional tables cannot leak unfiltered totals
    safe_revoke("SELECT", f"SCHEMA {CATALOG}.gold", reg_grp)
    safe_grant("USE CATALOG", f"CATALOG {CATALOG}", reg_grp)
    safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", reg_grp)
    safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", reg_grp)

    for _obj in target_mgr_objects:
        safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_obj}", reg_grp)

    if RESTRICT_MANAGERS_REGIONAL_ONLY:
        for _global_obj in GLOBAL_ONLY_GOLD_OBJECTS:
            safe_revoke("SELECT", f"TABLE {CATALOG}.gold.{_global_obj}", reg_grp)

# COMMAND ----------

# ==============================================================================
# 7. Governance Summary & Grant Audit Output
# ==============================================================================
display(spark.createDataFrame(rls_applied, ["gold_object", "row_filter_policy"]))
display(spark.createDataFrame(cls_applied, ["gold_object", "column_name", "column_mask_policy"]))
display(spark.sql(f"SHOW GRANTS ON SCHEMA {CATALOG}.gold"))

print(
    f"[PASS] Governance setup complete on '{CATALOG}'. "
    f"RLS objects={len(rls_applied)} | CLS columns={len(cls_applied)} | "
    f"Provisioned principals matched in workspace={sorted(active_groups_applied)}"
)
