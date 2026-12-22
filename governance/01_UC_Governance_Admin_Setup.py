# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Databricks notebook source
# MAGIC %md
# MAGIC # Notebook 1: Unity Catalog Governance, Security & Audit Setup (Admin Run)
# MAGIC ### Dual-Grain RLS (`sales_region` + `country`), CLS Masking, Dashboard View Grants & Multi-Env Support (`all`, `maven_dev`, `maven_test`, `maven_prod`)

# COMMAND ----------

from pyspark.sql import functions as F

# ==============================================================================
# 1. Job-Safe Widgets & Admin Caller Verification
# ==============================================================================
# Uncomment ONCE if old widget options are cached in the top bar:
# dbutils.widgets.removeAll()

ALL_CATALOGS   = ["maven_dev", "maven_test", "maven_prod"]
VALID_CHOICES  = ["all"] + ALL_CATALOGS

dbutils.widgets.dropdown("catalog", "all", VALID_CHOICES)
dbutils.widgets.dropdown("restrict_managers_to_regional_tables", "YES", ["YES", "NO"])
dbutils.widgets.dropdown("allow_regional_manager_profit", "NO", ["NO", "YES"])
dbutils.widgets.text("custom_entitlements", "")  # Optional: "user@domain.com=CANADA;custom_grp=NORTH_WEST"

raw_catalog = dbutils.widgets.get("catalog").strip()
if raw_catalog not in VALID_CHOICES:
    dbutils.widgets.remove("catalog")
    dbutils.widgets.dropdown("catalog", "all", VALID_CHOICES)
    raw_catalog = "all"

TARGET_CATALOGS                 = ALL_CATALOGS if raw_catalog == "all" else [raw_catalog]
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

print(
    f"[INFO] Caller='{caller_check['caller']}' | Targets={TARGET_CATALOGS} | "
    f"restrict_managers_regional_only={RESTRICT_MANAGERS_REGIONAL_ONLY} | "
    f"allow_regional_manager_profit={ALLOW_MANAGER_PROFIT}"
)

# COMMAND ----------

# ==============================================================================
# 2. Shared Scope Definitions & Helper Functions
# ==============================================================================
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

COUNTRY_TABLES = [
    "agg_customer_loyalty",
    "agg_customer_rfm_segments",
    "ml_customer_churn_predictions",
]

PII_COLUMNS = [
    ("dim_customer", "first_name"),
    ("dim_customer", "last_name"),
    ("dim_customer", "email"),
    ("dim_customer", "phone"),
    ("dim_customer", "customer_acct_num"),
]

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

COLUMN_TAGS = [
    ("dim_customer", "first_name",             "data_classification", "PII"),
    ("dim_customer", "last_name",              "data_classification", "PII"),
    ("dim_customer", "email",                  "data_classification", "PII"),
    ("dim_customer", "phone",                  "data_classification", "PII"),
    ("dim_customer", "customer_acct_num",      "data_classification", "PII"),
    ("dim_customer", "country",                "security_control",    "RLS_KEY"),
    ("dim_product",  "cost",                   "data_classification", "FINANCIAL"),
    ("dim_product",  "retail_price",           "data_classification", "FINANCIAL"),
    ("fact_sales",   "payment_method",         "data_classification", "PAYMENT"),
    ("fact_sales",   "cost_amount",            "data_classification", "FINANCIAL"),
    ("fact_sales",   "gross_profit",           "data_classification", "FINANCIAL"),
    ("fact_sales",   "profit_margin_pct",      "data_classification", "FINANCIAL"),
    ("fact_sales",   "sales_region",           "security_control",    "RLS_KEY"),
    ("fact_returns", "returned_cost",          "data_classification", "FINANCIAL"),
    ("fact_online_orders", "payment_method",   "data_classification", "PAYMENT"),
    ("agg_customer_loyalty", "country",        "security_control",    "RLS_KEY"),
    ("agg_customer_rfm_segments", "country",   "security_control",    "RLS_KEY"),
]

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
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_readers') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii_authorized') "
    "OR IS_ACCOUNT_GROUP_MEMBER('pii_readers')"
)

PII_AUTHORIZED_SQL = (
    "IS_ACCOUNT_GROUP_MEMBER('maven_admins') "
    "OR IS_ACCOUNT_GROUP_MEMBER('maven_pii') "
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


def _sql_quote(val: str) -> str:
    return "'" + str(val).replace("'", "''") + "'"


def _sql_in_list(values: list) -> str:
    deduped = sorted(set(values), key=lambda x: x.lower())
    return "(" + ", ".join(_sql_quote(v) for v in deduped) + ")"


def _principal_predicate(p_type: str, p_name: str) -> str:
    if p_type == "USER":
        return f"LOWER(SESSION_USER()) = LOWER({_sql_quote(p_name)})"
    return f"IS_ACCOUNT_GROUP_MEMBER({_sql_quote(p_name)})"


def apply_governance_for_catalog(CATALOG: str):
    print("\n" + "=" * 80)
    print(f"APPLYING UNITY CATALOG GOVERNANCE ON: {CATALOG}")
    print("=" * 80)

    # Verify catalog exists before proceeding
    existing_catalogs = {r[0] for r in spark.sql("SHOW CATALOGS").collect()}
    if CATALOG not in existing_catalogs:
        print(f"[SKIP] Catalog '{CATALOG}' does not exist in this workspace.")
        return

    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.governance")

    # --------------------------------------------------------------------------
    # A. Governed Regional & Country Entitlement Registry
    # --------------------------------------------------------------------------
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

    seed_rows = []
    for scope_code, cfg in SCOPE_DEFINITIONS.items():
        for grp in cfg["groups"]:
            seed_rows.append(("GROUP", grp, scope_code, cfg["sales_regions"], cfg["countries"], True))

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

    # --------------------------------------------------------------------------
    # B. Compile Pushdown-Safe Row Filter & Column Mask SQL UDFs
    # --------------------------------------------------------------------------
    any_regional_checks  = []
    sales_region_clauses = []
    store_access_clauses = []
    country_only_clauses = []

    for r in active_entitlements:
        p_pred = _principal_predicate(r["principal_type"], r["principal_name"])
        sr_in  = _sql_in_list(r["sales_regions"])
        cnt_in = _sql_in_list(r["countries"])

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

    PROFIT_AUTHORIZED_SQL = (
        f"({COST_AUTHORIZED_SQL} OR ({IS_ANY_REGIONAL_SQL}))"
        if ALLOW_MANAGER_PROFIT
        else COST_AUTHORIZED_SQL
    )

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

    create_or_replace_udf_safely(
        "rls_sales_region",
        f"""
        CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_sales_region(p_sales_region STRING)
        RETURNS BOOLEAN
        COMMENT 'Dynamic RLS filter for sales_region Gold tables. Regional membership takes precedence over maven_analysts; defaults to FALSE.'
        RETURN
          CASE
            WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
            WHEN {IS_ANY_REGIONAL_SQL} THEN (p_sales_region IS NOT NULL AND ({MATCH_SALES_REGION_SQL}))
            WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
            ELSE FALSE
          END
        """,
        detach_row_filter_tables=SALES_REGION_TABLES + ["dim_store"],
    )

    create_or_replace_udf_safely(
        "rls_store_access",
        f"""
        CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_store_access(p_sales_region STRING, p_store_country STRING)
        RETURNS BOOLEAN
        COMMENT 'Dynamic RLS filter for gold.dim_store covering both sales_region and store_country.'
        RETURN
          CASE
            WHEN {GLOBAL_FULL_ACCESS_SQL} THEN TRUE
            WHEN {IS_ANY_REGIONAL_SQL} THEN ({MATCH_STORE_SQL})
            WHEN {GLOBAL_ANALYST_ACCESS_SQL} THEN TRUE
            ELSE FALSE
          END
        """,
        detach_row_filter_tables=["dim_store"],
    )

    create_or_replace_udf_safely(
        "rls_country",
        f"""
        CREATE OR REPLACE FUNCTION {CATALOG}.governance.rls_country(p_country STRING)
        RETURNS BOOLEAN
        COMMENT 'Dynamic RLS filter for customer-grain Gold tables (country column).'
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

    create_or_replace_udf_safely(
        "mask_fin",
        f"""
        CREATE OR REPLACE FUNCTION {CATALOG}.governance.mask_fin(val DECIMAL(18,2))
        RETURNS DECIMAL(18,2)
        COMMENT 'Dynamic column mask for DECIMAL(18,2) cost measures.'
        RETURN CASE WHEN {COST_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS DECIMAL(18,2)) END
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
                RETURN CASE WHEN {COST_AUTHORIZED_SQL} THEN val ELSE CAST(NULL AS {prod_cost_type}) END
                """,
                detach_mask_targets=[("dim_product", "cost")],
            )

    # --------------------------------------------------------------------------
    # C. Bind Row Filters, Column Masks, Tags & Dynamic Secure View
    # --------------------------------------------------------------------------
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

    tagged_cnt = 0
    for tbl, col, tag_k, tag_v in COLUMN_TAGS:
        try:
            if alter_gold_object(tbl, f"ALTER COLUMN {col} SET TAGS ('{tag_k}' = '{tag_v}')"):
                tagged_cnt += 1
        except Exception as tag_err:
            print(f"[INFO] Tag note on {CATALOG}.gold.{tbl}.{col}: {str(tag_err).splitlines()[0]}")

    if {"fact_sales", "dim_date", "dim_store", "dim_product"}.issubset(GOLD_OBJ_TYPES.keys()):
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

    # --------------------------------------------------------------------------
    # D. Least-Privilege Permission Matrix (Includes maven_pii & v_approved_* Views)
    # --------------------------------------------------------------------------
    active_groups_applied = set()
    skipped_principals = set()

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
                "SCHEMA_NOT_FOUND",
                "VOLUME_NOT_FOUND",
            )):
                if "PRINCIPAL" in msg:
                    skipped_principals.add(principal)
                return
            raise

    def safe_grant(privs: str, target: str, principal: str):
        _exec_priv_sql(f"GRANT {privs} ON {target} TO `{principal}`", principal)

    def safe_revoke(privs: str, target: str, principal: str):
        _exec_priv_sql(f"REVOKE {privs} ON {target} FROM `{principal}`", principal)

    # 1. Default-Deny Cleanup on `account users`
    safe_revoke("ALL PRIVILEGES", f"CATALOG {CATALOG}", "account users")
    for _sch in ["landing", "bronze", "silver", "gold", "ops", "governance"]:
        safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_sch}", "account users")

    # 2. Engineers (R/W in DEV & TEST; Read-Only in PROD)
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

    # 3. Executives (Full Gold + Ops KPI views)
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

    APPROVED_ANALYST_GOLD_OBJECTS = [
        t for t in sorted(GOLD_OBJ_TYPES.keys()) if not t.startswith("partner_")
    ]
    APPROVED_DASHBOARD_VIEWS = [
        t for t in APPROVED_ANALYST_GOLD_OBJECTS if t.startswith("v_approved_")
    ]
    REGIONAL_MANAGER_GOLD_OBJECTS = [
        t for t in APPROVED_ANALYST_GOLD_OBJECTS
        if t in set(
            SALES_REGION_TABLES
            + COUNTRY_TABLES
            + APPROVED_DASHBOARD_VIEWS
            + [
                "dim_date", "dim_store", "dim_product", "dim_promotion", "dim_customer",
                "vw_semantic_sales_performance", "vw_dynamic_regional_sales_summary",
            ]
        )
    ]
    GLOBAL_ONLY_GOLD_OBJECTS = [
        t for t in APPROVED_ANALYST_GOLD_OBJECTS if t not in set(REGIONAL_MANAGER_GOLD_OBJECTS)
    ]

    # 4. Analysts
    for analyst_grp in ["maven_analysts", "data_analysts", "analysts"]:
        for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
            safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", analyst_grp)
        safe_revoke("SELECT", f"SCHEMA {CATALOG}.gold", analyst_grp)
        safe_grant("USE CATALOG", f"CATALOG {CATALOG}", analyst_grp)
        safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", analyst_grp)
        safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", analyst_grp)
        for _obj in APPROVED_ANALYST_GOLD_OBJECTS:
            safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_obj}", analyst_grp)

    # 5. Authorized PII Readers (Now includes `maven_pii`)
    for pii_grp in ["maven_pii", "maven_pii_readers", "maven_pii_authorized", "pii_readers"]:
        for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
            safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", pii_grp)
        safe_grant("USE CATALOG", f"CATALOG {CATALOG}", pii_grp)
        safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", pii_grp)
        safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", pii_grp)
        for _cust_obj in ["dim_customer", "agg_customer_loyalty", "agg_customer_rfm_segments", "vw_semantic_sales_performance"]:
            if _cust_obj in GOLD_OBJ_TYPES:
                safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_cust_obj}", pii_grp)

    # 6. Regional Managers (Groups + Custom User Overrides + All v_approved_* Dashboard Views)
    target_mgr_objects = REGIONAL_MANAGER_GOLD_OBJECTS if RESTRICT_MANAGERS_REGIONAL_ONLY else APPROVED_ANALYST_GOLD_OBJECTS
    ALL_REGIONAL_PRINCIPALS = sorted({r["principal_name"] for r in active_entitlements})

    for reg_principal in ALL_REGIONAL_PRINCIPALS:
        for _restricted_sch in ["landing", "bronze", "silver", "ops"]:
            safe_revoke("ALL PRIVILEGES", f"SCHEMA {CATALOG}.{_restricted_sch}", reg_principal)
        safe_revoke("SELECT", f"SCHEMA {CATALOG}.gold", reg_principal)
        safe_grant("USE CATALOG", f"CATALOG {CATALOG}", reg_principal)
        safe_grant("USE SCHEMA", f"SCHEMA {CATALOG}.gold", reg_principal)
        safe_grant("USE SCHEMA, EXECUTE", f"SCHEMA {CATALOG}.governance", reg_principal)

        for _obj in target_mgr_objects:
            safe_grant("SELECT", f"TABLE {CATALOG}.gold.{_obj}", reg_principal)

        if RESTRICT_MANAGERS_REGIONAL_ONLY:
            for _global_obj in GLOBAL_ONLY_GOLD_OBJECTS:
                safe_revoke("SELECT", f"TABLE {CATALOG}.gold.{_global_obj}", reg_principal)

    print(
        f"[PASS] {CATALOG}: RLS={len(rls_applied)} | CLS={len(cls_applied)} | Tags={tagged_cnt} | "
        f"Approved Dashboard Views={len(APPROVED_DASHBOARD_VIEWS)}"
    )
    print(f"       Matched Principals: {sorted(active_groups_applied)}")


# COMMAND ----------

# ==============================================================================
# 3. Execute Across Selected Environment(s)
# ==============================================================================
for _cat in TARGET_CATALOGS:
    apply_governance_for_catalog(_cat)

print(f"\n[COMPLETE] Governance setup finished for: {TARGET_CATALOGS}")
