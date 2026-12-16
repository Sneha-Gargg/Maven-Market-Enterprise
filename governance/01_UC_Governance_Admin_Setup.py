# Databricks notebook source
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

dbutils.widgets.dropdown("catalog", "maven_dev", ["maven_dev", "maven_test", "maven_prod"])
CATALOG = dbutils.widgets.get("catalog").strip()

me_df = spark.sql("""
SELECT
  current_user()                          AS executed_by,
  is_account_group_member('maven_admins') AS is_maven_admin
""")
display(me_df)

is_admin = me_df.collect()[0]["is_maven_admin"]
if not is_admin:
    raise PermissionError("STOP: Run Notebook 1 logged in as Sneha (member of 'maven_admins').")

print(f"[OK] Running Unity Catalog Governance Setup on target catalog: {CATALOG}")


def run_sql_safe(stmt: str, ignore_substrings=()):
    """Executes SQL idempotently, optionally ignoring expected harmless messages."""
    try:
        return spark.sql(stmt)
    except Exception as exc:
        msg = str(exc)
        if any(sub.upper() in msg.upper() for sub in ignore_substrings):
            print(f"[SKIP] {stmt.splitlines()[0][:95]} -> {msg.splitlines()[0][:110]}")
            return None
        raise


def alter_gold_object(table_name: str, alter_clause: str):
    """Applies ALTER MATERIALIZED VIEW first (for Lakeflow DLT MVs), falling back to ALTER TABLE if needed."""
    fqn = f"{CATALOG}.gold.{table_name}"
    try:
        spark.sql(f"ALTER MATERIALIZED VIEW {fqn} {alter_clause}")
    except Exception as exc:
        err = str(exc).upper()
        if "NOT A MATERIALIZED VIEW" in err or "MATERIALIZED_VIEW" in err or "WRONG_COMMAND_FOR_OBJECT_TYPE" in err:
            spark.sql(f"ALTER TABLE {fqn} {alter_clause}")
        else:
            raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Catalog Lock-Down, Ownership & `governance` Schema (`M11–M12, M148`)
# MAGIC Explicitly revokes `ALL PRIVILEGES`, `MANAGE`, `READ METADATA`, and `EXTERNAL USE SCHEMA` from `account users` across `maven_dev`, `maven_test`, and `maven_prod`, and sets catalog ownership to `maven_admins`.

# COMMAND ----------

for cat in ["maven_dev", "maven_test", "maven_prod"]:
    spark.sql(f"GRANT ALL PRIVILEGES ON CATALOG {cat} TO `maven_admins`")
    spark.sql(f"GRANT MANAGE         ON CATALOG {cat} TO `maven_admins`")
    run_sql_safe(f"ALTER CATALOG {cat} SET OWNER TO `maven_admins`", ignore_substrings=("PERMISSION_DENIED", "INSUFFICIENT_PERMISSIONS"))

    for priv in ["ALL PRIVILEGES", "MANAGE", "READ METADATA", "EXTERNAL USE SCHEMA", "USE CATALOG", "BROWSE"]:
        run_sql_safe(f"REVOKE {priv} ON CATALOG {cat} FROM `account users`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))

    # Ensure Engineer & PII test teammates inherit privileges ONLY from their maven_* groups
    for user_email in ["kishorbankar481972@gmail.com", "anshmittal1323@gmail.com"]:
        for priv in ["ALL PRIVILEGES", "MANAGE"]:
            run_sql_safe(f"REVOKE {priv} ON CATALOG {cat} FROM `{user_email}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.governance")
print(f"[OK] Catalogs locked down to RBAC groups and {CATALOG}.governance schema verified.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Least-Privilege RBAC Matrix & Environment Isolation (`M11–M12, M65–M66, M147–M148, M155`)
# MAGIC *Executed **before** creating views so Materialized View owner (`Anuj` in `maven_engineers`) passes Unity Catalog authorization checks.*

# COMMAND ----------

# 2A. Data Engineers (Anuj): Full build rights in maven_dev ONLY; strictly READ-ONLY in maven_test & maven_prod
spark.sql("GRANT USE CATALOG ON CATALOG maven_dev TO `maven_engineers`")
run_sql_safe("GRANT USE SCHEMA   ON SCHEMA maven_dev.landing TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
run_sql_safe("GRANT READ VOLUME  ON VOLUME maven_dev.landing.synthetic_files TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
run_sql_safe("GRANT WRITE VOLUME ON VOLUME maven_dev.landing.synthetic_files TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
run_sql_safe("GRANT READ VOLUME  ON VOLUME maven_dev.landing._checkpoints    TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
run_sql_safe("GRANT WRITE VOLUME ON VOLUME maven_dev.landing._checkpoints    TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))
run_sql_safe("GRANT READ VOLUME  ON VOLUME maven_dev.landing.raw_files       TO `maven_engineers`", ignore_substrings=("VOLUME_NOT_FOUND",))

for sch in ["bronze", "silver", "gold", "ops", "governance"]:
    spark.sql(f"GRANT ALL PRIVILEGES ON SCHEMA maven_dev.{sch} TO `maven_engineers`")

# TEST & PROD Isolation for Engineers (Read-Only — cannot MODIFY or CREATE TABLE)
run_sql_safe("GRANT USE CATALOG ON CATALOG maven_test TO `maven_engineers`", ignore_substrings=("CATALOG_NOT_FOUND",))
run_sql_safe("GRANT USE SCHEMA  ON SCHEMA maven_test.gold TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
run_sql_safe("GRANT SELECT      ON SCHEMA maven_test.gold TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
run_sql_safe("REVOKE MODIFY     ON CATALOG maven_test FROM `maven_engineers`", ignore_substrings=(" CATALOG_NOT_FOUND",))
run_sql_safe("REVOKE CREATE TABLE ON CATALOG maven_test FROM `maven_engineers`", ignore_substrings=("CATALOG_NOT_FOUND",))

run_sql_safe("GRANT USE CATALOG ON CATALOG maven_prod TO `maven_engineers`", ignore_substrings=("CATALOG_NOT_FOUND",))
for prod_sch in ["bronze", "silver", "gold", "ops"]:
    run_sql_safe(f"GRANT USE SCHEMA ON SCHEMA maven_prod.{prod_sch} TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
    run_sql_safe(f"GRANT SELECT     ON SCHEMA maven_prod.{prod_sch} TO `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
    run_sql_safe(f"REVOKE MODIFY    ON SCHEMA maven_prod.{prod_sch} FROM `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))
    run_sql_safe(f"REVOKE CREATE TABLE ON SCHEMA maven_prod.{prod_sch} FROM `maven_engineers`", ignore_substrings=("SCHEMA_NOT_FOUND",))

# 2B. Executives: Read access to Gold & Ops across all regions (no Bronze/Silver)
spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `maven_executives`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `maven_executives`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.ops TO `maven_executives`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `maven_executives`")
spark.sql(f"GRANT SELECT      ON SCHEMA {CATALOG}.gold TO `maven_executives`")
spark.sql(f"GRANT SELECT      ON SCHEMA {CATALOG}.ops TO `maven_executives`")
spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `maven_executives`")
spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `maven_executives`")
spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `maven_executives`")

# 2C. Analysts: Approved non-financial Gold datasets ONLY (denied Bronze, Silver & raw fact_sales)
spark.sql(f"REVOKE SELECT ON SCHEMA {CATALOG}.gold FROM `maven_analysts`")
spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `maven_analysts`")
spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `maven_analysts`")
spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `maven_analysts`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `maven_analysts`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `maven_analysts`")
spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `maven_analysts`")

ANALYST_APPROVED_TABLES = [
    "dim_customer",
    "dim_date",
    "dim_region",
    "dim_store",
    "dim_promotion",
    "fact_inventory_events",
    "agg_product_affinity",
    "agg_customer_loyalty",
    "agg_customer_rfm_segments",
    "agg_returns_rate_month",
    "agg_orders_per_minute",
]
for tbl in ANALYST_APPROVED_TABLES:
    spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.gold.{tbl} TO `maven_analysts`")

# 2D. Authorized PII Compliance Readers (Ansh / Kriti): Customer dimension ONLY
spark.sql(f"REVOKE SELECT ON SCHEMA {CATALOG}.gold FROM `maven_pii`")
spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `maven_pii`")
spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `maven_pii`")
spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `maven_pii`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `maven_pii`")
spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `maven_pii`")
spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `maven_pii`")
spark.sql(f"GRANT SELECT      ON TABLE {CATALOG}.gold.dim_customer TO `maven_pii`")

# 2E. Regional Managers: Gold access dynamically restricted by RLS (denied Bronze & Silver)
REGIONAL_GROUPS = [
    "maven_region_north_west",
    "maven_region_south_west",
    "maven_region_central_west",
    "maven_region_mexico",
    "maven_region_canada",
]
for r_grp in REGIONAL_GROUPS:
    spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.bronze FROM `{r_grp}`")
    spark.sql(f"REVOKE ALL PRIVILEGES ON SCHEMA {CATALOG}.silver FROM `{r_grp}`")
    spark.sql(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{r_grp}`")
    spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `{r_grp}`")
    spark.sql(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `{r_grp}`")
    spark.sql(f"GRANT SELECT      ON SCHEMA {CATALOG}.gold TO `{r_grp}`")
    spark.sql(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `{r_grp}`")

# 2F. Unassigned Workspace User (Riddhi): Granted SELECT on fact_sales to prove Default-Deny RLS returns 0 rows (M150)
UNASSIGNED_USER = "riddhi@sgargg902gmail.onmicrosoft.com"
run_sql_safe(f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
run_sql_safe(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.gold TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
run_sql_safe(f"GRANT USE SCHEMA  ON SCHEMA {CATALOG}.governance TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
run_sql_safe(f"GRANT EXECUTE     ON SCHEMA {CATALOG}.governance TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))
run_sql_safe(f"GRANT SELECT      ON TABLE {CATALOG}.gold.fact_sales TO `{UNASSIGNED_USER}`", ignore_substrings=("PRINCIPAL_DOES_NOT_EXIST",))

# 2G. Quarantine Table Protection: Strictly restricted to Admins & Engineers (M155)
run_sql_safe(f"REVOKE SELECT ON TABLE {CATALOG}.silver.quarantine_bad_records FROM `account users`", ignore_substrings=("TABLE_OR_VIEW_NOT_FOUND",))
run_sql_safe(f"GRANT SELECT  ON TABLE {CATALOG}.silver.quarantine_bad_records TO `maven_admins`", ignore_substrings=("TABLE_OR_VIEW_NOT_FOUND",))
run_sql_safe(f"GRANT SELECT  ON TABLE {CATALOG}.silver.quarantine_bad_records TO `maven_engineers`", ignore_substrings=("TABLE_OR_VIEW_NOT_FOUND",))

print("[OK] Least-privilege RBAC grants and DEV/TEST/PROD isolation applied.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Approved Non-Financial View & Dynamic Secure Regional View (`M66, M69, A75`)

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.v_approved_sales_units
COMMENT 'Approved non-financial POS unit sales view for maven_analysts (hides revenue, cost, and profit).'
AS
SELECT
  fs.transaction_id,
  fs.date_key,
  fs.store_sk,
  fs.customer_sk,
  p.product_id,
  p.brand,
  p.name AS product_name,
  p.department,
  fs.sales_region,
  fs.channel,
  fs.promo_code,
  fs.quantity AS units_sold
FROM {CATALOG}.gold.fact_sales fs
JOIN {CATALOG}.gold.dim_product p
  ON fs.product_sk = p.product_sk
""")

spark.sql(f"GRANT SELECT ON VIEW {CATALOG}.gold.v_approved_sales_units TO `maven_analysts`")

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.vw_sales_regional
COMMENT 'Dynamic secure view filtering sales_region and redacting gross_profit for non-executive personas (A75).'
AS
SELECT
  fs.transaction_id,
  fs.date_key,
  fs.store_sk,
  fs.product_sk,
  fs.sales_region,
  fs.channel,
  fs.quantity,
  fs.net_sales,
  CASE
    WHEN is_account_group_member('maven_admins')
      OR is_account_group_member('maven_engineers')
      OR is_account_group_member('maven_executives')
    THEN fs.gross_profit
    ELSE NULL
  END AS gross_profit
FROM {CATALOG}.gold.fact_sales fs
WHERE is_account_group_member('maven_admins')
   OR is_account_group_member('maven_engineers')
   OR is_account_group_member('maven_executives')
   OR (fs.sales_region = 'North West'   AND is_account_group_member('maven_region_north_west'))
   OR (fs.sales_region = 'South West'   AND is_account_group_member('maven_region_south_west'))
   OR (fs.sales_region = 'Central West' AND is_account_group_member('maven_region_central_west'))
   OR (fs.sales_region LIKE 'Mexico%'   AND is_account_group_member('maven_region_mexico'))
   OR (fs.sales_region LIKE 'Canada%'   AND is_account_group_member('maven_region_canada'))
""")

print(f"[OK] Created {CATALOG}.gold.v_approved_sales_units and {CATALOG}.gold.vw_sales_regional.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Dynamic Column Masking UDFs & `SET MASK` Policies (`M68, M69, M149`)
# MAGIC * **`mask_pii_str`:** Unmasks customer PII **only** for `maven_admins` and `maven_pii`; preserves `NULL` (`WHEN val IS NULL THEN NULL`); masks all other roles (including `maven_engineers`) to `'MASKED'`.
# MAGIC * **`mask_fin_12` / `mask_fin` / `mask_pct`:** Exposes sensitive cost, gross profit, and profit margin % **only** to `maven_admins`, `maven_engineers`, and `maven_executives`; returns `NULL` for Regional Managers and Analysts.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pii_str(val STRING)
RETURNS STRING
COMMENT 'NULL-preserving customer PII mask: cleartext for maven_admins & maven_pii; MASKED otherwise.'
RETURN CASE
  WHEN is_account_group_member('maven_admins')
    OR is_account_group_member('maven_pii') THEN val
  WHEN val IS NULL THEN NULL
  ELSE 'MASKED'
END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_fin_12(val DECIMAL(12,2))
RETURNS DECIMAL(12,2)
COMMENT 'Masks DECIMAL(12,2) product cost to NULL for non-finance/executive personas.'
RETURN CASE
  WHEN is_account_group_member('maven_admins')
    OR is_account_group_member('maven_engineers')
    OR is_account_group_member('maven_executives') THEN val
  ELSE NULL
END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_fin(val DECIMAL(18,2))
RETURNS DECIMAL(18,2)
COMMENT 'Masks DECIMAL(18,2) cost_amount and gross_profit to NULL for non-finance/executive personas.'
RETURN CASE
  WHEN is_account_group_member('maven_admins')
    OR is_account_group_member('maven_engineers')
    OR is_account_group_member('maven_executives') THEN val
  ELSE NULL
END
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_pct(val DECIMAL(6,2))
RETURNS DECIMAL(6,2)
COMMENT 'Masks DECIMAL(6,2) profit margin percentages to NULL for non-finance/executive personas.'
RETURN CASE
  WHEN is_account_group_member('maven_admins')
    OR is_account_group_member('maven_engineers')
    OR is_account_group_member('maven_executives') THEN val
  ELSE NULL
END
""")

PII_MASKS = [
    ("dim_customer", "first_name", "mask_pii_str"),
    ("dim_customer", "last_name",  "mask_pii_str"),
    ("dim_customer", "email",      "mask_pii_str"),
    ("dim_customer", "phone",      "mask_pii_str"),
]

FINANCIAL_MASKS = [
    ("dim_product",                 "cost",              "mask_fin_12"),
    ("fact_sales",                  "cost_amount",       "mask_fin"),
    ("fact_sales",                  "gross_profit",      "mask_fin"),
    ("fact_sales",                  "profit_margin_pct", "mask_pct"),
    ("fact_returns",                "returned_cost",     "mask_fin"),
    ("agg_revenue_region_month",    "cost_amount",       "mask_fin"),
    ("agg_revenue_region_month",    "gross_profit",      "mask_fin"),
    ("agg_revenue_region_month",    "margin_pct",        "mask_pct"),
    ("agg_profit_department_month", "cost_amount",       "mask_fin"),
    ("agg_profit_department_month", "gross_profit",      "mask_fin"),
    ("agg_profit_department_month", "margin_pct",        "mask_pct"),
    ("agg_top_stores",              "gross_profit",      "mask_fin"),
    ("agg_top_products",            "gross_profit",      "mask_fin"),
]

for tbl, col, fn in PII_MASKS + FINANCIAL_MASKS:
    alter_gold_object(tbl, f"ALTER COLUMN {col} SET MASK {CATALOG}.governance.{fn}")

# Optional margin_pct masks if present on agg_top_stores / agg_top_products
for opt_tbl in ["agg_top_stores", "agg_top_products"]:
    cols = [c.name.lower() for c in spark.catalog.listColumns(f"{CATALOG}.gold.{opt_tbl}")]
    if "margin_pct" in cols:
        alter_gold_object(opt_tbl, f"ALTER COLUMN margin_pct SET MASK {CATALOG}.governance.mask_pct")

print(f"[OK] Attached PII and Financial column masks across {CATALOG}.gold.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Default-Deny Dynamic Row-Level Security (`M67, M70, M150`)
# MAGIC Evaluates `sales_region` dynamically per query viewer and defaults to `FALSE` (0 rows) for unassigned users.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_sales_region(region STRING)
RETURNS BOOLEAN
COMMENT 'Default-deny regional row filter: all regions for admins/engineers/executives/analysts; scoped region for regional managers; FALSE otherwise.'
RETURN (
  is_account_group_member('maven_admins')
  OR is_account_group_member('maven_engineers')
  OR is_account_group_member('maven_executives')
  OR is_account_group_member('maven_analysts')
  OR (region = 'North West'   AND is_account_group_member('maven_region_north_west'))
  OR (region = 'South West'   AND is_account_group_member('maven_region_south_west'))
  OR (region = 'Central West' AND is_account_group_member('maven_region_central_west'))
  OR (region LIKE 'Mexico%'   AND is_account_group_member('maven_region_mexico'))
  OR (region LIKE 'Canada%'   AND is_account_group_member('maven_region_canada'))
)
""")

RLS_GOLD_TABLES = [
    "dim_region",
    "dim_store",
    "fact_sales",
    "fact_returns",
    "fact_online_orders",
    "fact_inventory_events",
    "agg_revenue_region_month",
    "agg_returns_rate_month",
    "agg_top_stores",
    "agg_orders_per_minute",
]

for tbl in RLS_GOLD_TABLES:
    alter_gold_object(tbl, f"SET ROW FILTER {CATALOG}.governance.rls_sales_region ON (sales_region)")

print(f"[OK] Attached default-deny RLS filter to {len(RLS_GOLD_TABLES)} regional Gold tables.")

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

COLUMN_TAGS = [
    ("dim_customer",       "first_name",        "PII"),
    ("dim_customer",       "last_name",         "PII"),
    ("dim_customer",       "email",             "PII"),
    ("dim_customer",       "phone",             "PII"),
    ("dim_product",        "cost",              "FINANCIAL"),
    ("dim_product",        "retail_price",      "FINANCIAL"),
    ("fact_sales",         "gross_sales",       "FINANCIAL"),
    ("fact_sales",         "net_sales",         "FINANCIAL"),
    ("fact_sales",         "cost_amount",       "FINANCIAL"),
    ("fact_sales",         "gross_profit",      "FINANCIAL"),
    ("fact_sales",         "profit_margin_pct", "FINANCIAL"),
    ("fact_sales",         "payment_method",    "PAYMENT"),
    ("fact_online_orders", "gross_order_value", "FINANCIAL"),
    ("fact_online_orders", "net_order_value",   "FINANCIAL"),
    ("fact_online_orders", "payment_method",    "PAYMENT"),
]

for tbl, col, tag_val in COLUMN_TAGS:
    alter_gold_object(tbl, f"ALTER COLUMN {col} SET TAGS ('classification' = '{tag_val}')")

print(f"[OK] Applied {len(COLUMN_TAGS)} PII, FINANCIAL, and PAYMENT column classification tags.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Live Examiner Evidence — `SHOW GRANTS`, `REVOKE` Proof, Policy Registry, Lineage & Audit Logs (`M71–M72, M152`)

# COMMAND ----------

print("=== 7A. Active Column Masks in Gold ===")
display(spark.sql(f"""
SELECT table_name, column_name, mask_name
FROM {CATALOG}.information_schema.column_masks
WHERE table_schema = 'gold'
ORDER BY table_name, column_name
"""))

print("=== 7B. Active Row Filters in Gold ===")
display(spark.sql(f"""
SELECT table_name, filter_name, target_columns
FROM {CATALOG}.information_schema.row_filters
WHERE table_schema = 'gold'
ORDER BY table_name
"""))

print("=== 7C. Active Sensitive Classification Tags in Gold ===")
display(spark.sql(f"""
SELECT table_name, column_name, tag_name, tag_value
FROM {CATALOG}.information_schema.column_tags
WHERE schema_name = 'gold'
ORDER BY table_name, column_name
"""))

print("=== 7D. Least-Privilege Grants on Gold & PROD Catalog ===")
display(spark.sql(f"SHOW GRANTS ON SCHEMA {CATALOG}.gold"))
display(spark.sql("SHOW GRANTS ON CATALOG maven_prod"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7E: Live `GRANT` + `REVOKE` Lifecycle Demonstration (`M152`)

# COMMAND ----------

# Temporarily grant SELECT on silver.regions to maven_analysts, display grant, then immediately REVOKE and verify removal
spark.sql(f"GRANT SELECT ON TABLE {CATALOG}.silver.regions TO `maven_analysts`")
print("=== Before REVOKE (Temporary Grant Visible) ===")
display(spark.sql(f"SHOW GRANTS ON TABLE {CATALOG}.silver.regions"))

spark.sql(f"REVOKE SELECT ON TABLE {CATALOG}.silver.regions FROM `maven_analysts`")
print("=== After REVOKE (Grant Cleanly Removed) ===")
display(spark.sql(f"SHOW GRANTS ON TABLE {CATALOG}.silver.regions"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 7F: Unity Catalog Lineage & Audit Log Evidence (`M71–M72, M146, M152`)

# COMMAND ----------

print("=== Unity Catalog Table Lineage (Bronze -> Silver -> Gold) ===")
display(spark.sql(f"""
SELECT
  source_table_full_name,
  target_table_full_name,
  entity_type,
  MAX(event_time) AS last_observed_at
FROM system.access.table_lineage
WHERE lower(source_table_full_name) LIKE '{CATALOG}.%'
   OR lower(target_table_full_name) LIKE '{CATALOG}.%'
GROUP BY ALL
ORDER BY last_observed_at DESC
LIMIT 40
"""))

print("=== Unity Catalog Governance & Security Audit Trail ===")
display(spark.sql("""
SELECT
  event_time,
  user_identity.email AS actor,
  service_name,
  action_name,
  COALESCE(request_params.full_name_arg, request_params.securable_full_name, request_params.name) AS target_object,
  response.status_code
FROM system.access.audit
WHERE event_date >= date_sub(current_date(), 7)
  AND action_name IN (
    'updatePermissions', 'createFunction', 'alterTable', 'alterMaterializedView',
    'createView', 'getTable', 'commandSubmit'
  )
ORDER BY event_time DESC
LIMIT 50
"""))