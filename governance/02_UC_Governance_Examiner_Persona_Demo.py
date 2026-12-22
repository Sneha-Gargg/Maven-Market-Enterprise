# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Notebook 2: Live Examiner Persona Verification Suite (Run As Any Persona)
# MAGIC **Run As:** Any synthetic test persona in an Incognito window (`Lakshay`, `Latika`, `Kriti`, `Harshit`, `Hardik`, `Riddhi`, or `engineer@...`), or any Admin (`Sneha`, `Anuj`, `Dhruv`, `Ansh`).
# MAGIC
# MAGIC | Persona Login | Account Group | Expected Live Output Across Checks 1–7 |
# MAGIC | :--- | :--- | :--- |
# MAGIC | **Sneha / Anuj / Dhruv / Ansh** | `maven_admins` | Full access · Cleartext PII · All Regions + Profit **VISIBLE** · `maven_prod` Write **ALLOWED** |
# MAGIC | **Synthetic Engineer** (`engineer@...`) | `maven_engineers` | Silver **ALLOWED** · PII **`MASKED` (`NULL` on `-1`)** · All Regions + Profit **VISIBLE** · `maven_prod` Write **BLOCKED** |
# MAGIC | **Kriti** (`kriti@...`) | `maven_pii` | Silver **BLOCKED** · PII **CLEARTEXT (`Libby`, `NULL` on `-1`)** · `fact_sales` **BLOCKED** · Quarantine **BLOCKED** |
# MAGIC | **Lakshay** (`lakshay@...`) | `maven_region_south_west` | Silver **BLOCKED** · PII **`MASKED`** · **`South West` ONLY + `NULL` Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Latika** (`latika@...`) | `maven_region_mexico` | Silver **BLOCKED** · PII **`MASKED`** · **`Mexico*` ONLY + `NULL` Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Harshit** (`harshit@...`) | `maven_analysts` | Silver **BLOCKED** · PII **`MASKED`** · Raw `fact_sales` **BLOCKED** · `v_approved_sales_units` **ALLOWED** |
# MAGIC | **Hardik** (`hardik@...`) | `maven_executives` | Silver **BLOCKED** · PII **`MASKED`** · **All Regions + Unmasked Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Riddhi** (`riddhi@...`) | *(Unassigned)* | `fact_sales` succeeds with **0 ROWS RETURNED (Default-Deny RLS)** |

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC ### Live Persona, RLS (`sales_region` + `country`), CLS Masking & Audit Verification
# MAGIC Run interactively as **Lavanya (Canada Manager)**, **Second Regional Manager (Mexico / North West / USA)**, **Analyst**, **PII Reader**, **Engineer**, or **Unassigned User** to capture live persona evidence (Reqs M70, M72, M149–M152).

# COMMAND ----------

VALID_CATALOGS = ["maven_dev", "maven_test", "maven_prod"]
dbutils.widgets.dropdown("catalog", "maven_dev", VALID_CATALOGS)
raw_cat = dbutils.widgets.get("catalog").strip()
CATALOG = raw_cat if raw_cat in VALID_CATALOGS else "maven_dev"

# 1. Inspect Active Session Identity & Group Memberships (Flags Accidental Admin/Exec Overlaps)
GROUPS_TO_CHECK = [
    "maven_admins", "maven_executives", "maven_engineers", "maven_analysts", "maven_pii_readers",
    "maven_region_canada", "region_canada", "maven_canada", "maven_region_canada_west",
    "maven_region_mexico", "region_mexico", "maven_mexico",
    "maven_region_mexico_central", "maven_region_mexico_west", "maven_region_mexico_south",
    "maven_region_usa", "region_usa", "maven_usa",
    "maven_region_north_west", "region_north_west",
    "maven_region_central_west", "region_central_west",
    "maven_region_south_west", "region_south_west",
    "maven_region_asia", "maven_region_europe",
]

select_exprs = ["current_user() AS current_user"] + [
    f"is_account_group_member('{g}') AS `{g}`" for g in GROUPS_TO_CHECK
]
membership_row = spark.sql(f"SELECT {', '.join(select_exprs)}").first().asDict()
active_memberships = [g for g in GROUPS_TO_CHECK if membership_row.get(g)]

print(f"Active User:       {membership_row['current_user']}")
print(f"Matched UC Groups: {active_memberships or ['NONE (Unassigned Default-Deny Identity)']}")

bypass_overlap = set(active_memberships) & {"maven_admins", "maven_executives", "maven_engineers"}
if bypass_overlap and any("region" in g or g in ("maven_canada", "maven_mexico", "maven_usa") for g in active_memberships):
    print(
        f"[WARNING] User belongs to BOTH a regional group AND global bypass group {sorted(bypass_overlap)}! "
        "Remove this user from maven_admins/maven_executives/maven_engineers in Account Console so RLS restricts them."
    )

# COMMAND ----------

# 2. Negative Access Test: Bronze & Silver Must Be DENIED for Analysts, PII Readers & Regional Managers
for restricted_tbl in [f"{CATALOG}.bronze.mongo_customers", f"{CATALOG}.silver.customers_scd2"]:
    try:
        cnt = spark.table(restricted_tbl).count()
        print(f"[ALLOWED] {restricted_tbl} -> {cnt:,} rows (expected ONLY for Admins / Engineers)")
    except Exception as e:
        print(f"[DENIED AS EXPECTED] {restricted_tbl} -> {str(e).splitlines()[0]}")

# COMMAND ----------

# 3. Verify sales_region RLS (Store / Sales Tables)
print("=== Distinct sales_region visible in gold.agg_revenue_region_month ===")
display(spark.sql(f"""
    SELECT sales_region, COUNT(*) AS month_rows, SUM(net_sales) AS total_net_sales, SUM(gross_profit) AS masked_or_raw_profit
    FROM {CATALOG}.gold.agg_revenue_region_month
    GROUP BY sales_region
    ORDER BY sales_region
"""))

print("=== Distinct sales_region visible in gold.fact_sales ===")
display(spark.sql(f"""
    SELECT sales_region, COUNT(*) AS sale_rows, SUM(net_sales) AS net_sales,
           SUM(cost_amount) AS cost_amount, AVG(profit_margin_pct) AS avg_margin_pct
    FROM {CATALOG}.gold.fact_sales
    GROUP BY sales_region
    ORDER BY sales_region
"""))

# COMMAND ----------

# 4. Verify country RLS on Customer Loyalty & RFM Tables (Exact Visual From Lavanya's Dashboard)
print("=== Distinct country visible in gold.agg_customer_loyalty & gold.agg_customer_rfm_segments ===")
display(spark.sql(f"""
    SELECT
        l.country,
        COUNT(*)                 AS visible_customers,
        ROUND(SUM(l.customer_ltv), 2) AS total_ltv
    FROM {CATALOG}.gold.agg_customer_loyalty l
    JOIN {CATALOG}.gold.agg_customer_rfm_segments r ON l.customer_id = r.customer_id
    GROUP BY l.country
    ORDER BY l.country
"""))

display(spark.sql(f"""
    SELECT
        l.customer_id,
        l.loyalty_tier,
        l.country,
        r.rfm_segment,
        l.baskets,
        l.customer_ltv
    FROM {CATALOG}.gold.agg_customer_loyalty l
    JOIN {CATALOG}.gold.agg_customer_rfm_segments r ON l.customer_id = r.customer_id
    ORDER BY l.customer_ltv DESC
    LIMIT 15
"""))

# COMMAND ----------

# 5. Verify PII Dynamic Column Masking & NULL Preservation on gold.dim_customer (Req M149)
display(spark.sql(f"""
    SELECT
        customer_sk,
        customer_id,
        customer_acct_num,
        first_name,
        last_name,
        email,
        phone,
        country,
        is_current
    FROM {CATALOG}.gold.dim_customer
    WHERE customer_sk = -1 OR is_current = true
    ORDER BY CASE WHEN customer_sk = -1 THEN 0 ELSE 1 END, customer_id
    LIMIT 12
"""))

# COMMAND ----------

# 6. Admin Policy Metadata & Audit Log Evidence (Reqs M72, M146, M152 — Run as Admin)
try:
    display(spark.sql(f"""
        SELECT table_name, filter_name, target_columns
        FROM {CATALOG}.information_schema.row_filters
        WHERE table_schema = 'gold'
        ORDER BY table_name
    """))
    display(spark.sql(f"""
        SELECT table_name, column_name, mask_name
        FROM {CATALOG}.information_schema.column_masks
        WHERE table_schema = 'gold'
        ORDER BY table_name, column_name
    """))
except Exception as meta_err:
    print(f"[INFO] information_schema policy tables restricted for non-admin viewer: {str(meta_err).splitlines()[0]}")

try:
    display(spark.sql(f"""
        SELECT event_time, user_identity.email AS actor, service_name, action_name, request_params
        FROM system.access.audit
        WHERE event_date >= current_date() - INTERVAL 7 DAYS
          AND action_name IN ('setRowFilter', 'setColumnMask', 'updatePermissions', 'commandSubmit', 'getTable')
        ORDER BY event_time DESC
        LIMIT 20
    """))
except Exception as aud_err:
    print(f"[INFO] system.access.audit restricted for current identity: {str(aud_err).splitlines()[0]}")
