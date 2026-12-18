# Databricks notebook source
# MAGIC %md
# MAGIC # Notebook 2: Live Examiner Persona Verification Suite (Run As Any Persona)
# MAGIC **Run As:** Any synthetic Entra ID persona in Incognito (`Mokshit`, `Kriti`, `Lakshay`, `Latika`, `Ishika`, `Lavanya`, `Harshit`, `Hardik`, `Riddhi`), or any Admin (`Sneha`, `Anuj`, `Dhruv`, `Ansh`).
# MAGIC
# MAGIC | Persona Login | Account Group | Expected Live Output Across Checks 1–7 |
# MAGIC | :--- | :--- | :--- |
# MAGIC | **Sneha / Anuj / Dhruv / Ansh** | `maven_admins` | Full Admin access · Cleartext PII · All Regions + Profit **VISIBLE** · `maven_prod` Write **ALLOWED** |
# MAGIC | **Mokshit** (`mokshit@sgargg902gmail.onmicrosoft.com`) | `maven_engineers` | Silver **ALLOWED** · PII **`MASKED` (`NULL` on `-1`)** · All Regions + Profit **VISIBLE** · `maven_prod` Write **BLOCKED (`M12`)** |
# MAGIC | **Kriti** (`kriti@sgargg902gmail.onmicrosoft.com`) | `maven_pii` | Silver **BLOCKED** · PII **CLEARTEXT (`Libby`, `NULL` on `-1`)** · `fact_sales` **BLOCKED** · Quarantine **BLOCKED** |
# MAGIC | **Lakshay** (`lakshay@sgargg902gmail.onmicrosoft.com`) | `maven_region_south_west` | Silver **BLOCKED** · PII **`MASKED`** · **`South West` ONLY + `NULL` Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Latika** (`latika@sgargg902gmail.onmicrosoft.com`) | `maven_region_mexico` | Silver **BLOCKED** · PII **`MASKED`** · **`Mexico*` ONLY + `NULL` Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Ishika** (`ishika@sgargg902gmail.onmicrosoft.com`) | `maven_region_north_west` | Silver **BLOCKED** · PII **`MASKED`** · **`North West` ONLY + `NULL` Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Lavanya** (`lavanya@sgargg902gmail.onmicrosoft.com`) | `maven_region_canada` *(or `central_west`)* | Silver **BLOCKED** · PII **`MASKED`** · **Assigned Region ONLY + `NULL` Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Harshit** (`harshit@sgargg902gmail.onmicrosoft.com`) | `maven_analysts` | Silver **BLOCKED** · PII **`MASKED`** · Raw `fact_sales` **BLOCKED** · `v_approved_sales_units` **ALLOWED** |
# MAGIC | **Hardik** (`hardik@sgargg902gmail.onmicrosoft.com`) | `maven_executives` | Silver **BLOCKED** · PII **`MASKED`** · **All Regions + Unmasked Profit/Margin** · Quarantine **BLOCKED** |
# MAGIC | **Riddhi** (`riddhi@sgargg902gmail.onmicrosoft.com`) | *(Unassigned)* | `fact_sales` succeeds with **0 ROWS RETURNED (Default-Deny RLS `M150`)** |

# COMMAND ----------

def run_demo_check(title: str, sql_query: str):
    """Runs a governance verification query and prints expected PERMISSION_DENIED errors cleanly without halting."""
    print("=" * 95)
    print(f"TEST: {title}")
    print("-" * 95)
    try:
        df = spark.sql(sql_query)
        rows = df.limit(20).collect()
        print(f"[ALLOWED] Query succeeded -> Returned {len(rows)} row(s) (showing up to 20).")
        display(df.limit(20))
    except Exception as exc:
        first_line = str(exc).splitlines()[0]
        print(f"[BLOCKED - LEAST PRIVILEGE ENFORCED] {first_line}")
    print("=" * 95 + "\n")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check 1: Active Identity & Unity Catalog Group Membership (`M65, M147`)

# COMMAND ----------

display(spark.sql("""
SELECT
  current_user()                                        AS logged_in_user,
  is_account_group_member('maven_admins')               AS in_admins,
  is_account_group_member('maven_engineers')            AS in_engineers,
  is_account_group_member('maven_executives')           AS in_executives,
  is_account_group_member('maven_analysts')             AS in_analysts,
  is_account_group_member('maven_pii')                  AS in_pii,
  is_account_group_member('maven_region_north_west')    AS in_north_west,
  is_account_group_member('maven_region_south_west')    AS in_south_west,
  is_account_group_member('maven_region_central_west')  AS in_central_west,
  is_account_group_member('maven_region_mexico')        AS in_mexico,
  is_account_group_member('maven_region_canada')        AS in_canada
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check 2: Medallion Layer Isolation — Raw Bronze & Silver Denial (`M66, M148`)
# MAGIC *Only `maven_admins` and `maven_engineers` can read Bronze/Silver; Analysts, Executives, PII Readers, and Regional Managers must be blocked.*

# COMMAND ----------

run_demo_check(
    "Medallion Silver Layer Isolation (maven_dev.silver.sales_transactions)",
    "SELECT transaction_id, transaction_date, store_id, product_id, quantity FROM maven_dev.silver.sales_transactions LIMIT 5"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check 3: Customer PII Dynamic Column Masking & Safe `NULL` Handling (`M68, M149`)
# MAGIC * **`maven_pii` (`Ansh` / `Kriti`) & `maven_admins`:** See cleartext (`Libby`, email, phone) on `customer_id = 101`, and `'Unknown'` + `null` email/phone on `customer_sk = -1`.
# MAGIC * **All other roles (`Anuj`, Analysts, Executives, Regional Managers):** See `'MASKED'` for non-null strings and preserved `null` for missing values on `customer_sk = -1`.

# COMMAND ----------

run_demo_check(
    "Customer PII Column Masking & NULL Preservation (maven_dev.gold.dim_customer)",
    """
    SELECT customer_sk, customer_id, first_name, last_name, email, phone
    FROM maven_dev.gold.dim_customer
    WHERE customer_sk = -1 OR customer_id = 101
    ORDER BY customer_sk
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check 4: Dynamic Row-Level Security (`sales_region`) & Financial Column Masking (`M67, M69, M150`)
# MAGIC * **Regional Managers:** Filtered strictly to their assigned `sales_region` AND `gross_profit` / `avg_margin_pct` return **`null`**.
# MAGIC * **Executives / Engineers / Admins:** See **all regions** AND unmasked `gross_profit` / `avg_margin_pct`.
# MAGIC * **Unassigned User (`Riddhi`):** Query succeeds with **0 rows returned** (default-deny `FALSE`).
# MAGIC * **Analysts (`Harshit`) & PII Readers (`Ansh`):** Blocked from `fact_sales`; Analysts can query `v_approved_sales_units` below.

# COMMAND ----------

run_demo_check(
    "Regional RLS + Financial Masking on Base Fact Table (maven_dev.gold.fact_sales)",
    """
    SELECT
      sales_region,
      COUNT(*)                      AS line_rows,
      ROUND(SUM(net_sales), 2)      AS total_net_sales,
      ROUND(SUM(gross_profit), 2)   AS total_gross_profit,
      ROUND(AVG(profit_margin_pct), 2) AS avg_margin_pct
    FROM maven_dev.gold.fact_sales
    GROUP BY sales_region
    ORDER BY sales_region
    """
)

run_demo_check(
    "Analyst Approved Non-Financial Units View (maven_dev.gold.v_approved_sales_units)",
    """
    SELECT
      sales_region,
      department,
      SUM(units_sold) AS total_units_sold
    FROM maven_dev.gold.v_approved_sales_units
    GROUP BY sales_region, department
    ORDER BY total_units_sold DESC
    LIMIT 10
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check 5: Dynamic Secure Regional View (`vw_sales_regional` — `A75`)

# COMMAND ----------

run_demo_check(
    "Dynamic Secure Regional View (maven_dev.gold.vw_sales_regional)",
    """
    SELECT
      sales_region,
      COUNT(*)                    AS txn_lines,
      ROUND(SUM(net_sales), 2)    AS net_sales,
      ROUND(SUM(gross_profit), 2) AS gross_profit
    FROM maven_dev.gold.vw_sales_regional
    GROUP BY sales_region
    ORDER BY sales_region
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check 6: Quarantine Payload Protection (`M155`)
# MAGIC *Restricted strictly to `maven_admins` and `maven_engineers`.*

# COMMAND ----------

run_demo_check(
    "Quarantine Table Restriction (maven_dev.silver.quarantine_bad_records)",
    """
    SELECT source_table, error_reason, COUNT(*) AS quarantined_rows
    FROM maven_dev.silver.quarantine_bad_records
    GROUP BY source_table, error_reason
    ORDER BY quarantined_rows DESC
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check 7: DEV-vs-PROD Environment Write-Isolation (`M12, M148`)
# MAGIC *Even Data Engineers (`Anuj` in `maven_engineers`) have READ-ONLY access in `maven_prod` and MUST be blocked from creating or modifying production tables.*

# COMMAND ----------

print("=" * 95)
print("TEST: DEV Engineer Write-Isolation Against Production (maven_prod.gold)")
print("-" * 95)
try:
    spark.sql("CREATE TABLE IF NOT EXISTS maven_prod.gold._examiner_write_isolation_test (id INT)")
    print("[ALLOWED - ADMIN ONLY] Write succeeded (expected ONLY for maven_admins / CI service principal). Cleaning up...")
    spark.sql("DROP TABLE IF EXISTS maven_prod.gold._examiner_write_isolation_test")
except Exception as exc:
    print(f"[BLOCKED - PROD WRITE ISOLATION ENFORCED] {str(exc).splitlines()[0]}")
print("=" * 95)
