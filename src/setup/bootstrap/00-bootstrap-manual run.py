# Databricks notebook source
# Databricks notebook source
# ============================================================================
# 1. Widgets & Configuration
# ============================================================================
dbutils.widgets.text("storage_account",            "pysparksurvivors3")
dbutils.widgets.text("container",                  "capstone")
dbutils.widgets.text("storage_credential",         "custom_storage")
dbutils.widgets.dropdown("env",                    "all", ["all", "dev", "test", "prod"])
dbutils.widgets.dropdown("map_external_locations", "YES", ["YES", "NO"])
dbutils.widgets.dropdown("sync_raw_from_dev",      "YES", ["YES", "NO"])

STORAGE_ACCOUNT        = dbutils.widgets.get("storage_account").strip()
CONTAINER              = dbutils.widgets.get("container").strip()
STORAGE_CREDENTIAL     = dbutils.widgets.get("storage_credential").strip()
ENV_SELECTION          = dbutils.widgets.get("env").strip()
MAP_EXTERNAL_LOCATIONS = dbutils.widgets.get("map_external_locations") == "YES"
SYNC_RAW_FROM_DEV      = dbutils.widgets.get("sync_raw_from_dev") == "YES"

BASE_ABFSS  = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
TARGET_ENVS = ["dev", "test", "prod"] if ENV_SELECTION == "all" else [ENV_SELECTION]

ENV_LABELS = {
    "dev":  "Development",
    "test": "Test/QA",
    "prod": "Production",
}

MANAGED_SCHEMAS = [
    ("bronze",     "Raw append-only Bronze Delta tables"),
    ("silver",     "Cleaned, conformed, and DQ-validated Silver Delta tables"),
    ("gold",       "Business-ready Gold star schema and KPI aggregates"),
    ("ops",        "Operational monitoring, DQ quarantine metrics, and audit logs"),
    ("governance", "Data governance, masking policies, and row-level security functions"),
]

print(f"[INFO] Target ADLS root:   {BASE_ABFSS}")
print(f"[INFO] Storage credential: {STORAGE_CREDENTIAL}")
print(f"[INFO] Environments:       {TARGET_ENVS}")

# COMMAND ----------

# ============================================================================
# 2. Map External Locations for Managed Storage & Landing Folders
# ============================================================================
if MAP_EXTERNAL_LOCATIONS:
    spark.sql(f"""
        CREATE EXTERNAL LOCATION IF NOT EXISTS ext_loc_landing
        URL '{BASE_ABFSS}/landing/'
        WITH (STORAGE CREDENTIAL `{STORAGE_CREDENTIAL}`)
        COMMENT 'External location for Maven Market landing zone (dev/test/prod)'
    """)
    print(f"[OK] External location 'ext_loc_landing' -> {BASE_ABFSS}/landing/")

    for env in TARGET_ENVS:
        ext_name = f"ext_loc_uc_{env}"
        uc_root  = f"{BASE_ABFSS}/uc-{env}/"
        spark.sql(f"""
            CREATE EXTERNAL LOCATION IF NOT EXISTS {ext_name}
            URL '{uc_root}'
            WITH (STORAGE CREDENTIAL `{STORAGE_CREDENTIAL}`)
            COMMENT 'External location for maven_{env} managed storage'
        """)
        print(f"[OK] External location '{ext_name}' -> {uc_root}")

# COMMAND ----------

# ============================================================================
# 3. Create Catalogs, Schemas, Volumes & Sync Read-Only Raw Seed CSVs
# ============================================================================
for env in TARGET_ENVS:
    catalog   = f"maven_{env}"
    uc_root   = f"{BASE_ABFSS}/uc-{env}"
    land_root = f"{BASE_ABFSS}/landing/{env}"

    spark.sql(f"""
        CREATE CATALOG IF NOT EXISTS {catalog}
        MANAGED LOCATION '{uc_root}/'
        COMMENT '{ENV_LABELS[env]} environment catalog for Maven Market Lakehouse'
    """)

    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {catalog}.landing
        COMMENT 'External & managed volumes for raw, synthetic, and checkpoint files'
    """)

    for schema_name, comment in MANAGED_SCHEMAS:
        spark.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}
            MANAGED LOCATION '{uc_root}/{schema_name}/'
            COMMENT '{comment}'
        """)

    spark.sql(f"""
        CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.landing.raw_files
        LOCATION '{land_root}/raw_files/'
        COMMENT 'Read-only archive of original Maven Market CSVs'
    """)

    spark.sql(f"""
        CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.landing.synthetic_files
        LOCATION '{land_root}/synthetic_files/'
        COMMENT 'Active Auto Loader ingestion zone for batch, JSON, Kafka, and MongoDB extracts'
    """)

    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS {catalog}.landing._checkpoints
        COMMENT 'Checkpoints and incremental watermark state files'
    """)

    if SYNC_RAW_FROM_DEV and env != "dev":
        dev_raw = "/Volumes/maven_dev/landing/raw_files"
        env_raw = f"/Volumes/{catalog}/landing/raw_files"
        try:
            existing_items = dbutils.fs.ls(env_raw)
            if not existing_items:
                dbutils.fs.cp(dev_raw, env_raw, recurse=True)
                print(f"[SYNCED] Copied seed raw_files from maven_dev -> {catalog}")
        except Exception as e:
            print(f"[SKIP RAW SYNC] {catalog}: {e}")

    print(f"[OK] Bootstrapped '{catalog}' -> {uc_root}/ & {land_root}/")

# COMMAND ----------

# ============================================================================
# 4. Verify External Locations & Volumes
# ============================================================================
display(spark.sql("SHOW EXTERNAL LOCATIONS"))

for env in TARGET_ENVS:
    catalog = f"maven_{env}"
    display(spark.sql(f"SHOW VOLUMES IN {catalog}.landing"))

# COMMAND ----------

# # Databricks notebook source
# # ============================================================================
# # 1. Widgets & Configuration
# # ============================================================================
# dbutils.widgets.text("storage_account",           "pysparksurvivors2")
# dbutils.widgets.text("container",                 "capstone")
# dbutils.widgets.text("storage_credential",        "custom_storage")
# dbutils.widgets.dropdown("env",                   "all", ["all", "dev", "test", "prod"])
# dbutils.widgets.dropdown("map_external_locations", "YES", ["YES", "NO"])

# STORAGE_ACCOUNT        = dbutils.widgets.get("storage_account").strip()
# CONTAINER              = dbutils.widgets.get("container").strip()
# STORAGE_CREDENTIAL     = dbutils.widgets.get("storage_credential").strip()
# ENV_SELECTION          = dbutils.widgets.get("env").strip()
# MAP_EXTERNAL_LOCATIONS = dbutils.widgets.get("map_external_locations") == "YES"

# BASE_ABFSS  = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
# TARGET_ENVS = ["dev", "test", "prod"] if ENV_SELECTION == "all" else [ENV_SELECTION]

# ENV_LABELS = {
#     "dev":  "Development",
#     "test": "Test/QA",
#     "prod": "Production",
# }

# MANAGED_SCHEMAS = [
#     ("bronze",     "Raw append-only Bronze Delta tables"),
#     ("silver",     "Cleaned, conformed, and DQ-validated Silver Delta tables"),
#     ("gold",       "Business-ready Gold star schema and KPI aggregates"),
#     ("ops",        "Operational monitoring, DQ quarantine metrics, and audit logs"),
#     ("governance", "Data governance, masking policies, and row-level security functions"),
# ]

# print(f"[INFO] Target ADLS root:    {BASE_ABFSS}")
# print(f"[INFO] Storage credential:  {STORAGE_CREDENTIAL}")
# print(f"[INFO] Environments:        {TARGET_ENVS}")
# print(f"[INFO] Map ext locations:   {MAP_EXTERNAL_LOCATIONS}")

# # COMMAND ----------




# COMMAND ----------


# ============================================================================
# 2. Map External Locations for Managed Storage & Landing Folders
# ============================================================================
if MAP_EXTERNAL_LOCATIONS:
    # Map the shared /landing/ folder once (covers landing/dev, landing/test, landing/prod)
    spark.sql(f"""
        CREATE EXTERNAL LOCATION IF NOT EXISTS ext_loc_landing
        URL '{BASE_ABFSS}/landing/'
        WITH (STORAGE CREDENTIAL `{STORAGE_CREDENTIAL}`)
        COMMENT 'External location for Maven Market landing zone (dev/test/prod)'
    """)
    print(f"[OK] External location 'ext_loc_landing' -> {BASE_ABFSS}/landing/")

    # Map each environment's uc-{env} folder for catalog & schema managed storage
    for env in TARGET_ENVS:
        ext_name = f"ext_loc_uc_{env}"
        uc_root  = f"{BASE_ABFSS}/uc-{env}/"

        spark.sql(f"""
            CREATE EXTERNAL LOCATION IF NOT EXISTS {ext_name}
            URL '{uc_root}'
            WITH (STORAGE CREDENTIAL `{STORAGE_CREDENTIAL}`)
            COMMENT 'External location for maven_{env} managed storage'
        """)
        print(f"[OK] External location '{ext_name}' -> {uc_root}")

# COMMAND ----------


# COMMAND ----------

# ============================================================================
# 3. Create Catalogs, Schemas & Volumes
# ============================================================================
for env in TARGET_ENVS:
    catalog   = f"maven_{env}"
    uc_root   = f"{BASE_ABFSS}/uc-{env}"
    land_root = f"{BASE_ABFSS}/landing/{env}"

    # 1. Catalog
    spark.sql(f"""
        CREATE CATALOG IF NOT EXISTS {catalog}
        MANAGED LOCATION '{uc_root}/'
        COMMENT '{ENV_LABELS[env]} environment catalog for Maven Market Lakehouse'
    """)

    # 2. Landing schema (inherits catalog managed location for managed volumes)
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS {catalog}.landing
        COMMENT 'External & managed volumes for raw, synthetic, and checkpoint files'
    """)

    # 3. Medallion + Ops + Governance schemas
    for schema_name, comment in MANAGED_SCHEMAS:
        spark.sql(f"""
            CREATE SCHEMA IF NOT EXISTS {catalog}.{schema_name}
            MANAGED LOCATION '{uc_root}/{schema_name}/'
            COMMENT '{comment}'
        """)

    # 4. External & Managed Volumes under landing
    spark.sql(f"""
        CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.landing.raw_files
        LOCATION '{land_root}/raw_files/'
        COMMENT 'Read-only archive of original Maven Market CSVs'
    """)

    spark.sql(f"""
        CREATE EXTERNAL VOLUME IF NOT EXISTS {catalog}.landing.synthetic_files
        LOCATION '{land_root}/synthetic_files/'
        COMMENT 'Active Auto Loader ingestion zone for batch, JSON, and MongoDB extracts'
    """)

    spark.sql(f"""
        CREATE VOLUME IF NOT EXISTS {catalog}.landing._checkpoints
        COMMENT 'Checkpoints and incremental watermark state files'
    """)

    print(f"[OK] Bootstrapped '{catalog}' -> {uc_root}/ & {land_root}/")

# COMMAND ----------

# COMMAND ----------


# ============================================================================
# 4. Verify External Locations & Volumes
# ============================================================================
print("=== External Locations ===")
display(spark.sql("SHOW EXTERNAL LOCATIONS"))

for env in TARGET_ENVS:
    catalog = f"maven_{env}"
    print(f"\n=== {catalog}.landing volumes ===")
    display(spark.sql(f"SHOW VOLUMES IN {catalog}.landing"))

# COMMAND ----------

# %sql
# -- ============================================================================
# -- 1. DEV CATALOG
# -- ============================================================================
# CREATE CATALOG IF NOT EXISTS maven_dev
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-dev/'
# COMMENT 'Development environment catalog for Maven Market Lakehouse';

# CREATE SCHEMA IF NOT EXISTS maven_dev.landing
# COMMENT 'External & managed volumes for raw, synthetic, and checkpoint files';

# CREATE SCHEMA IF NOT EXISTS maven_dev.bronze
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-dev/bronze/'
# COMMENT 'Raw append-only Bronze Delta tables';

# CREATE SCHEMA IF NOT EXISTS maven_dev.silver
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-dev/silver/'
# COMMENT 'Cleaned, conformed, and DQ-validated Silver Delta tables';

# CREATE SCHEMA IF NOT EXISTS maven_dev.gold
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-dev/gold/'
# COMMENT 'Business-ready Gold star schema and KPI aggregates';

# CREATE SCHEMA IF NOT EXISTS maven_dev.ops
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-dev/ops/'
# COMMENT 'Operational monitoring, DQ quarantine metrics, and audit logs';

# CREATE SCHEMA IF NOT EXISTS maven_dev.governance
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-dev/governance/'
# COMMENT 'Data governance, masking policies, and row-level security functions';

# -- External volume for untouched original raw files
# CREATE EXTERNAL VOLUME IF NOT EXISTS maven_dev.landing.raw_files
# LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/landing/dev/raw_files/'
# COMMENT 'Read-only archive of original Maven Market CSVs';

# -- External volume for synthetic & pipeline-ready ingestion files
# CREATE EXTERNAL VOLUME IF NOT EXISTS maven_dev.landing.synthetic_files
# LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/landing/dev/synthetic_files/'
# COMMENT 'Active Auto Loader ingestion zone for batch, JSON, and MongoDB extracts';

# -- Managed volume for Auto Loader / streaming checkpoints & watermarks
# CREATE VOLUME IF NOT EXISTS maven_dev.landing._checkpoints
# COMMENT 'Checkpoints and incremental watermark state files';

# COMMAND ----------

# %sql
# -- ============================================================================
# -- 2. TEST CATALOG
# -- ============================================================================
# CREATE CATALOG IF NOT EXISTS maven_test
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-test/'
# COMMENT 'Test/QA environment catalog for Maven Market Lakehouse';

# CREATE SCHEMA IF NOT EXISTS maven_test.landing;

# CREATE SCHEMA IF NOT EXISTS maven_test.bronze
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-test/bronze/';

# CREATE SCHEMA IF NOT EXISTS maven_test.silver
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-test/silver/';

# CREATE SCHEMA IF NOT EXISTS maven_test.gold
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-test/gold/';

# CREATE SCHEMA IF NOT EXISTS maven_test.ops
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-test/ops/';

# CREATE SCHEMA IF NOT EXISTS maven_test.governance
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-test/governance/';

# CREATE EXTERNAL VOLUME IF NOT EXISTS maven_test.landing.raw_files
# LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/landing/test/raw_files/';

# CREATE EXTERNAL VOLUME IF NOT EXISTS maven_test.landing.synthetic_files
# LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/landing/test/synthetic_files/';

# CREATE VOLUME IF NOT EXISTS maven_test.landing._checkpoints;

# COMMAND ----------

# %sql
# -- ============================================================================
# -- 3. PROD CATALOG
# -- ============================================================================
# CREATE CATALOG IF NOT EXISTS maven_prod
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-prod/'
# COMMENT 'Production environment catalog for Maven Market Lakehouse';

# CREATE SCHEMA IF NOT EXISTS maven_prod.landing;

# CREATE SCHEMA IF NOT EXISTS maven_prod.bronze
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-prod/bronze/';

# CREATE SCHEMA IF NOT EXISTS maven_prod.silver
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-prod/silver/';

# CREATE SCHEMA IF NOT EXISTS maven_prod.gold
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-prod/gold/';

# CREATE SCHEMA IF NOT EXISTS maven_prod.ops
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-prod/ops/';

# CREATE SCHEMA IF NOT EXISTS maven_prod.governance
# MANAGED LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/uc-prod/governance/';

# CREATE EXTERNAL VOLUME IF NOT EXISTS maven_prod.landing.raw_files
# LOCATION 'abfss://capstone@pysparksurvivors2.dfs.core.windows.net/landing/prod/raw_files/';

# CREATE EXTERNAL VOLUME IF NOT EXISTS maven_prod.landing.synthetic_files
# LOCATION 'abfss://capstone@pysparksurvivors1.dfs.core.windows.net/landing/prod/synthetic_files/';

# CREATE VOLUME IF NOT EXISTS maven_prod.landing._checkpoints;