from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==============================================================================
# Explicit Versioned JSON Schemas (Req 126)
# ==============================================================================
CUSTOMER_JSON_SCHEMA = """
    _id STRING,
    customer_id INT,
    customer_acct_num STRING,
    first_name STRING,
    last_name STRING,
    email STRING,
    phone STRING,
    birthdate STRING,
    acct_open_date STRING,
    loyalty STRUCT<tier: STRING, points: INT>,
    address STRUCT<street: STRING, city: STRING, state: STRING, postal_code: STRING, country: STRING>,
    demographics STRUCT<
        gender: STRING,
        marital_status: STRING,
        yearly_income: STRING,
        education: STRING,
        occupation: STRING,
        homeowner: BOOLEAN,
        total_children: INT,
        num_children_at_home: INT
    >,
    updated_at STRING,
    _corrupt STRING
"""

PRODUCT_JSON_SCHEMA = """
    _id STRING,
    product_id INT,
    product_brand STRING,
    product_name STRING,
    sku STRING,
    status STRING,
    supplier_id STRING,
    pricing STRUCT<retail_price: DECIMAL(12,2), cost: DECIMAL(12,2), currency: STRING>,
    attributes STRUCT<recyclable: BOOLEAN, low_fat: BOOLEAN, product_weight: DOUBLE, units_per_case: INT>,
    updated_at STRING,
    _corrupt STRING
"""

KAFKA_ORDER_DDL = """
    event_id STRING,
    event_type STRING,
    order_id STRING,
    customer_id STRING,
    customer STRUCT<id: STRING, region: STRING>,
    store_id INT,
    channel STRING,
    payment STRUCT<method: STRING>,
    shipping STRUCT<method: STRING, city: STRING, state: STRING, postal_code: STRING, country: STRING>,
    promo_code STRING,
    promotion_groups ARRAY<ARRAY<STRING>>,
    items ARRAY<STRUCT<product_id: STRING, qty: INT, unit_price: DECIMAL(12,2)>>,
    event_time STRING,
    _corrupt STRING
"""

AMENDMENT_ORDER_DDL = """
    event_id STRING,
    event_type STRING,
    order_id STRING,
    store_id INT,
    customer STRUCT<id: STRING, region: STRING>,
    channel STRING,
    payment STRUCT<method: STRING>,
    shipping STRUCT<method: STRING, city: STRING, state: STRING, postal_code: STRING, country: STRING>,
    promotion_groups ARRAY<ARRAY<STRING>>,
    items ARRAY<STRUCT<product_id: STRING, qty: INT, unit_price: DECIMAL(12,2)>>,
    event_time STRING,
    _corrupt STRING
"""

INV_JSON_SCHEMA = """
    event_id STRING,
    event_type STRING,
    product_id INT,
    store_id INT,
    qty_delta INT,
    event_time STRING,
    _corrupt STRING
"""


# ==============================================================================
# Shared Lineage & PII-Redaction Helpers
# ==============================================================================
def _opt_col(df: DataFrame, name: str, dtype: str = "string"):
    """Preserves Kafka/file lineage in production while defaulting to NULL in minimal pytest fixtures."""
    return (
        F.col(name).cast(dtype).alias(name)
        if name in df.columns
        else F.lit(None).cast(dtype).alias(name)
    )


def _rescued_error_expr(df: DataFrame):
    """Flags Auto Loader _rescued_data rows when the column exists on the Bronze input."""
    return (
        F.when(F.col("_rescued_data").isNotNull(), F.lit("RESCUED_DATA_PRESENT"))
        if "_rescued_data" in df.columns
        else F.lit(None).cast("string")
    )


def redact_pii_expr(col_expr):
    """Redacts names, emails, phones, streets, and birthdates from any quarantined payload (Reqs 149 & 155)."""
    return F.regexp_replace(
        F.regexp_replace(
            F.regexp_replace(
                col_expr,
                r'"(first_name|last_name|email|phone|street|birthdate)"\s*:\s*"[^"]*"',
                r'"$1":"[REDACTED]"',
            ),
            r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}",
            "[REDACTED_EMAIL]",
        ),
        r"(?<!\d)(?!\d{4}-\d{2}-\d{2})\+?\d[\d\-\s()]{8,}\d(?!\d)",
        "[REDACTED_PHONE]",
    )


# ==============================================================================
# 01. Dimensions Repairs
# ==============================================================================
def repair_calendar(df: DataFrame) -> DataFrame:
    """
    Parses the single-column reference calendar ('date') and derives all conformed date attributes.
    """
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("date_trimmed", F.trim(F.col("date")))
        .withColumn(
            "calendar_date",
            F.coalesce(
                F.expr("try_to_date(date_trimmed, 'M/d/yyyy')"),
                F.expr("try_to_date(date_trimmed, 'MM/dd/yyyy')"),
                F.expr("try_to_date(date_trimmed, 'yyyy-MM-dd')"),
            ),
        )
        .withColumn("date_key", F.date_format(F.col("calendar_date"), "yyyyMMdd").cast("int"))
        .withColumn("year_clean", F.year(F.col("calendar_date")))
        .withColumn("quarter_clean", F.quarter(F.col("calendar_date")))
        .withColumn("month_clean", F.month(F.col("calendar_date")))
        .withColumn("month_name_clean", F.date_format(F.col("calendar_date"), "MMMM"))
        .withColumn("day_of_week_clean", F.date_format(F.col("calendar_date"), "EEEE"))
        .withColumn("is_weekend_clean", F.dayofweek(F.col("calendar_date")).isin([1, 7]))
        .withColumn("is_repaired", F.col("date_trimmed") != F.col("date"))
        .drop("date_trimmed")
        .withColumn(
            "_error_reasons",
            F.array_compact(
                F.array(
                    F.when(F.col("calendar_date").isNull(), F.lit("INVALID_CALENDAR_DATE")),
                    rescued_err,
                )
            ),
        )
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


def repair_product_family_map(df: DataFrame) -> DataFrame:
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("pf_clean", F.trim("product_family"))
        .withColumn("dept_clean", F.trim("department"))
        .withColumn(
            "is_repaired",
            F.coalesce(
                (F.col("pf_clean") != F.col("product_family"))
                | (F.col("dept_clean") != F.col("department")),
                F.lit(False),
            ),
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("pf_clean").isNull() | (F.col("pf_clean") == ""), F.lit("NULL_PRODUCT_FAMILY")),
            F.when(F.col("dept_clean").isNull() | (F.col("dept_clean") == ""), F.lit("NULL_DEPARTMENT")),
            rescued_err,
        )))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


def repair_regions(df: DataFrame) -> DataFrame:
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("region_id_int", F.expr("try_cast(trim(region_id) as int)"))
        .withColumn("district_clean", F.trim("sales_district"))
        .withColumn("region_clean", F.trim("sales_region"))
        .withColumn(
            "is_repaired",
            F.coalesce(
                (F.trim("region_id") != F.col("region_id"))
                | (F.col("district_clean") != F.col("sales_district"))
                | (F.col("region_clean") != F.col("sales_region")),
                F.lit(False),
            ),
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("region_id_int").isNull(), F.lit("INVALID_REGION_ID")),
            F.when(F.col("region_clean").isNull() | (F.col("region_clean") == ""), F.lit("NULL_SALES_REGION")),
            rescued_err,
        )))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


def repair_stores(df: DataFrame) -> DataFrame:
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("store_id_int", F.expr("try_cast(trim(store_id) as int)"))
        .withColumn("region_id_int", F.expr("try_cast(trim(region_id) as int)"))
        .withColumn("store_name_clean", F.trim("store_name"))
        .withColumn("first_opened_dt", F.coalesce(
            F.expr("try_to_date(trim(first_opened_date), 'M/d/yyyy')"),
            F.expr("try_to_date(trim(first_opened_date), 'MM/dd/yyyy')"),
            F.expr("try_to_date(trim(first_opened_date), 'yyyy-MM-dd')"),
        ))
        .withColumn("last_remodel_dt", F.coalesce(
            F.expr("try_to_date(trim(last_remodel_date), 'M/d/yyyy')"),
            F.expr("try_to_date(trim(last_remodel_date), 'MM/dd/yyyy')"),
            F.expr("try_to_date(trim(last_remodel_date), 'yyyy-MM-dd')"),
        ))
        .withColumn("total_sqft_int", F.expr("try_cast(trim(total_sqft) as int)"))
        .withColumn("grocery_sqft_int", F.expr("try_cast(trim(grocery_sqft) as int)"))
        .withColumn(
            "is_repaired",
            F.coalesce(
                (F.trim("store_id") != F.col("store_id"))
                | (F.col("store_name_clean") != F.col("store_name"))
                | (F.trim("store_city") != F.col("store_city"))
                | (F.trim("store_type") != F.col("store_type")),
                F.lit(False),
            ),
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("store_id_int").isNull(), F.lit("INVALID_STORE_ID")),
            F.when(F.col("region_id_int").isNull(), F.lit("INVALID_REGION_ID")),
            F.when(F.col("grocery_sqft_int") > F.col("total_sqft_int"), F.lit("GROCERY_EXCEEDS_TOTAL_SQFT")),
            rescued_err,
        )))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


def repair_promotions(df: DataFrame) -> DataFrame:
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("promo_code_clean", F.when(F.trim("promo_code") == "", F.lit(None)).otherwise(F.upper(F.trim("promo_code"))))
        .withColumn("discount_type_clean", F.upper(F.trim("discount_type")))
        .withColumn("discount_val_dec", F.expr("try_cast(trim(discount_value) as decimal(10,2))"))
        .withColumn("start_dt", F.coalesce(
            F.expr("try_to_date(trim(start_date), 'yyyy-MM-dd')"),
            F.expr("try_to_date(trim(start_date), 'M/d/yyyy')"),
        ))
        .withColumn("end_dt", F.coalesce(
            F.expr("try_to_date(trim(end_date), 'yyyy-MM-dd')"),
            F.expr("try_to_date(trim(end_date), 'M/d/yyyy')"),
        ))
        .withColumn(
            "is_repaired",
            F.coalesce(
                (F.col("promo_code_clean") != F.col("promo_code"))
                | (F.col("discount_type_clean") != F.col("discount_type"))
                | (F.trim("promo_name") != F.col("promo_name")),
                F.lit(False),
            ),
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("promo_code_clean").isNull(), F.lit("NULL_PROMO_CODE")),
            F.when(F.col("discount_val_dec").isNull() | (F.col("discount_val_dec") < 0), F.lit("INVALID_DISCOUNT_VALUE")),
            F.when(F.col("start_dt").isNull() | F.col("end_dt").isNull() | (F.col("end_dt") < F.col("start_dt")), F.lit("INVALID_PROMO_DATE_RANGE")),
            rescued_err,
        )))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


# ==============================================================================
# 02. MongoDB Master Repairs & Product Enrichment
# ==============================================================================
def parse_customers_stream(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("p", F.from_json("raw_payload", CUSTOMER_JSON_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
        .select(
            F.col("p._id").alias("mongo_id"),
            F.col("p.customer_id").alias("customer_id"),
            F.trim("p.customer_acct_num").alias("customer_acct_num"),
            F.trim("p.first_name").alias("first_name"),
            F.trim("p.last_name").alias("last_name"),
            F.when(F.trim("p.email") == "", F.lit(None)).otherwise(F.lower(F.trim("p.email"))).alias("email"),
            F.trim("p.phone").alias("phone"),
            F.coalesce(
                F.expr("try_to_date(trim(p.birthdate), 'MM/dd/yyyy')"),
                F.expr("try_to_date(trim(p.birthdate), 'M/d/yyyy')"),
                F.expr("try_to_date(trim(p.birthdate), 'yyyy-MM-dd')"),
            ).alias("birthdate"),
            F.coalesce(
                F.expr("try_to_date(trim(p.acct_open_date), 'MM/dd/yyyy')"),
                F.expr("try_to_date(trim(p.acct_open_date), 'M/d/yyyy')"),
                F.expr("try_to_date(trim(p.acct_open_date), 'yyyy-MM-dd')"),
            ).alias("acct_open_date"),
            F.initcap(F.coalesce(F.trim("p.loyalty.tier"), F.lit("Normal"))).alias("loyalty_tier"),
            F.coalesce(F.col("p.loyalty.points"), F.lit(0)).alias("loyalty_points"),
            F.trim("p.address.street").alias("street"),
            F.trim("p.address.city").alias("city"),
            F.trim("p.address.state").alias("state"),
            F.trim("p.address.postal_code").alias("postal_code"),
            F.trim("p.address.country").alias("country"),
            F.upper(F.coalesce(F.trim("p.demographics.gender"), F.lit("UNKNOWN"))).alias("gender"),
            F.upper(F.coalesce(F.trim("p.demographics.marital_status"), F.lit("UNKNOWN"))).alias("marital_status"),
            F.coalesce(F.trim("p.demographics.yearly_income"), F.lit("Unknown")).alias("yearly_income"),
            F.coalesce(F.trim("p.demographics.education"), F.lit("Unknown")).alias("education"),
            F.coalesce(F.trim("p.demographics.occupation"), F.lit("Unknown")).alias("occupation"),
            F.coalesce(F.col("p.demographics.homeowner"), F.lit(False)).alias("is_homeowner"),
            F.coalesce(F.col("p.demographics.total_children"), F.lit(0)).alias("total_children"),
            F.coalesce(F.col("p.demographics.num_children_at_home"), F.lit(0)).alias("num_children_at_home"),
            F.expr("try_cast(p.updated_at AS TIMESTAMP)").alias("source_updated_at"),
            F.col("p._corrupt").alias("_corrupt"),
            F.coalesce(
                (F.trim("p.email") == "")
                | (F.col("p.email").isNotNull() & (F.trim("p.email") != F.col("p.email")))
                | (F.col("p.first_name").isNotNull() & (F.trim("p.first_name") != F.col("p.first_name")))
                | (F.col("p.last_name").isNotNull() & (F.trim("p.last_name") != F.col("p.last_name")))
                | (F.col("p.phone").isNotNull() & (F.trim("p.phone") != F.col("p.phone")))
                | (F.col("p.address.city").isNotNull() & (F.trim("p.address.city") != F.col("p.address.city")))
                | (F.col("p.loyalty.tier").isNotNull() & (F.initcap(F.trim("p.loyalty.tier")) != F.col("p.loyalty.tier")))
                | (F.col("p.demographics.gender").isNotNull() & (F.upper(F.trim("p.demographics.gender")) != F.col("p.demographics.gender")))
                | (F.col("p.demographics.marital_status").isNotNull() & (F.upper(F.trim("p.demographics.marital_status")) != F.col("p.demographics.marital_status"))),
                F.lit(False),
            ).alias("is_repaired"),
            "_ingest_ts",
            "_batch_id",
            F.current_timestamp().alias("_silver_processed_ts"),
        )
    )


def repair_customers_audit(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("p", F.from_json("raw_payload", CUSTOMER_JSON_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
        .select(
            F.col("p.customer_id").alias("customer_id"),
            F.expr("try_cast(p.updated_at AS TIMESTAMP)").alias("source_updated_at"),
            F.col("p._corrupt").alias("_corrupt"),
            redact_pii_expr(F.col("raw_payload")).alias("raw_payload"),
            _opt_col(df, "_source_file", "string"),
            "_batch_id",
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("_corrupt").isNotNull(), F.lit("MALFORMED_JSON")),
            F.when(F.col("customer_id").isNull(), F.lit("NULL_CUSTOMER_ID")),
            F.when(F.col("source_updated_at").isNull(), F.lit("NULL_UPDATED_AT")),
        )))
    )


def repair_products(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("p", F.from_json("raw_payload", PRODUCT_JSON_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
        .select(
            F.col("p._id").alias("mongo_id"),
            F.col("p.product_id").alias("product_id"),
            F.trim("p.product_brand").alias("product_brand"),
            F.trim("p.product_name").alias("product_name"),
            F.trim("p.sku").alias("sku"),
            F.upper(F.coalesce(F.trim("p.status"), F.lit("ACTIVE"))).alias("status"),
            F.trim("p.supplier_id").alias("supplier_id"),
            F.col("p.pricing.retail_price").alias("retail_price"),
            F.col("p.pricing.cost").alias("cost"),
            F.upper(F.coalesce(F.trim("p.pricing.currency"), F.lit("USD"))).alias("currency"),
            F.coalesce(F.col("p.attributes.recyclable"), F.lit(False)).alias("is_recyclable"),
            F.coalesce(F.col("p.attributes.low_fat"), F.lit(False)).alias("is_low_fat"),
            F.col("p.attributes.product_weight").alias("product_weight"),
            F.col("p.attributes.units_per_case").alias("units_per_case"),
            F.expr("try_cast(p.updated_at AS TIMESTAMP)").alias("source_updated_at"),
            F.col("p._corrupt").alias("_corrupt"),
            F.coalesce(
                (F.col("p.product_brand").isNotNull() & (F.trim("p.product_brand") != F.col("p.product_brand")))
                | (F.col("p.product_name").isNotNull() & (F.trim("p.product_name") != F.col("p.product_name")))
                | (F.col("p.sku").isNotNull() & (F.trim("p.sku") != F.col("p.sku")))
                | (F.col("p.status").isNotNull() & (F.upper(F.trim("p.status")) != F.col("p.status")))
                | (F.col("p.pricing.currency").isNotNull() & (F.upper(F.trim("p.pricing.currency")) != F.col("p.pricing.currency"))),
                F.lit(False),
            ).alias("is_repaired"),
            _opt_col(df, "_source_file", "string"),
            "raw_payload",
            "_ingest_ts",
            "_batch_id",
            F.current_timestamp().alias("_silver_processed_ts"),
        )
        .withColumn("product_family_key", F.lower(F.element_at(F.split(F.col("product_name"), "\\s+"), -1)))
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("_corrupt").isNotNull(), F.lit("MALFORMED_JSON")),
            F.when(F.col("product_id").isNull(), F.lit("NULL_PRODUCT_ID")),
            F.when(F.col("retail_price").isNull() | (F.col("retail_price") <= 0), F.lit("INVALID_RETAIL_PRICE_LE_ZERO")),
            F.when(F.col("cost").isNull() | (F.col("cost") < 0), F.lit("INVALID_NEGATIVE_COST")),
            F.when(F.col("cost") >= F.col("retail_price"), F.lit("COST_GE_RETAIL_PRICE")),
        )))
    )


def build_clean_products(repaired_products_df: DataFrame, pfm_df: DataFrame) -> DataFrame:
    w_prod = Window.partitionBy("product_id").orderBy(F.col("source_updated_at").desc(), F.col("_ingest_ts").desc())
    p = (
        repaired_products_df
        .filter(F.size("_error_reasons") == 0)
        .withColumn("_rn", F.row_number().over(w_prod))
        .filter("_rn = 1")
        .drop("_rn")
        .alias("p")
    )
    m = pfm_df.select("product_family_key", "product_family", "department").alias("m")
    return (
        p.join(m, F.col("p.product_family_key") == F.col("m.product_family_key"), "left")
        .select(
            F.col("p.mongo_id"),
            F.col("p.product_id"),
            F.col("p.product_brand"),
            F.col("p.product_name"),
            F.col("p.sku"),
            F.col("p.status"),
            F.col("p.supplier_id"),
            F.coalesce(F.col("m.product_family"), F.initcap(F.col("p.product_family_key"))).alias("product_family"),
            F.coalesce(F.col("m.department"), F.lit("General Grocery")).alias("department"),
            F.col("p.retail_price"),
            F.col("p.cost"),
            F.col("p.currency"),
            F.col("p.is_recyclable"),
            F.col("p.is_low_fat"),
            F.col("p.product_weight"),
            F.col("p.units_per_case"),
            F.col("p.source_updated_at"),
            F.col("p.is_repaired"),
            F.col("p._ingest_ts"),
            F.col("p._silver_processed_ts"),
        )
    )


# ==============================================================================
# 03. Batch Facts Repairs
# ==============================================================================
def repair_transactions(df: DataFrame) -> DataFrame:
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("txn_id_clean", F.when(F.trim("transaction_id") == "", F.lit(None)).otherwise(F.trim("transaction_id")))
        .withColumn("txn_dt", F.coalesce(
            F.expr("try_to_date(trim(transaction_date), 'M/d/yyyy')"),
            F.expr("try_to_date(trim(transaction_date), 'MM/dd/yyyy')"),
            F.expr("try_to_date(trim(transaction_date), 'yyyy-MM-dd')"),
        ))
        .withColumn("stock_dt", F.coalesce(
            F.expr("try_to_date(trim(stock_date), 'M/d/yyyy')"),
            F.expr("try_to_date(trim(stock_date), 'MM/dd/yyyy')"),
            F.expr("try_to_date(trim(stock_date), 'yyyy-MM-dd')"),
        ))
        .withColumn("product_id_int", F.expr("try_cast(trim(product_id) as int)"))
        .withColumn(
            "customer_id_int",
            F.when(F.lower(F.trim("customer_id")).isin("null", "none", ""), F.lit(None))
            .otherwise(F.expr("try_cast(trim(customer_id) as int)")),
        )
        .withColumn("store_id_int", F.expr("try_cast(trim(store_id) as int)"))
        .withColumn("quantity_int", F.expr("try_cast(trim(quantity) as int)"))
        .withColumn("payment_method_clean", F.upper(F.trim("payment_method")))
        .withColumn("channel_clean", F.upper(F.trim("channel")))
        .withColumn(
            "promo_code_clean",
            F.when(F.lower(F.trim("promo_code")).isin("null", "none", ""), F.lit(None))
            .otherwise(F.upper(F.trim("promo_code"))),
        )
        .withColumn(
            "is_repaired",
            F.coalesce(
                F.lower(F.trim("promo_code")).isin("null", "none")
                | (
                    F.col("promo_code").isNotNull()
                    & (F.trim("promo_code") != "")
                    & ~F.lower(F.trim("promo_code")).isin("null", "none")
                    & (F.upper(F.trim("promo_code")) != F.col("promo_code"))
                )
                | (F.col("payment_method_clean") != F.col("payment_method"))
                | (F.col("channel_clean") != F.col("channel")),
                F.lit(False),
            ),
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("txn_id_clean").isNull(), F.lit("NULL_TRANSACTION_ID")),
            F.when(F.col("txn_dt").isNull(), F.lit("INVALID_TRANSACTION_DATE")),
            F.when(F.col("customer_id_int").isNull(), F.lit("NULL_CUSTOMER_ID")),
            F.when(F.col("product_id_int").isNull(), F.lit("NULL_PRODUCT_ID")),
            F.when(F.col("store_id_int").isNull(), F.lit("NULL_STORE_ID")),
            F.when(F.col("quantity_int").isNull() | (F.col("quantity_int") <= 0), F.lit("INVALID_QUANTITY_LE_ZERO")),
            rescued_err,
        )))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


def repair_returns(df: DataFrame) -> DataFrame:
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("txn_id_clean", F.when(F.trim("transaction_id") == "", F.lit(None)).otherwise(F.trim("transaction_id")))
        .withColumn("return_dt", F.coalesce(
            F.expr("try_to_date(trim(return_date), 'M/d/yyyy')"),
            F.expr("try_to_date(trim(return_date), 'MM/dd/yyyy')"),
            F.expr("try_to_date(trim(return_date), 'yyyy-MM-dd')"),
        ))
        .withColumn("product_id_int", F.expr("try_cast(trim(product_id) as int)"))
        .withColumn("store_id_int", F.expr("try_cast(trim(store_id) as int)"))
        .withColumn("quantity_int", F.expr("try_cast(trim(quantity) as int)"))
        .withColumn("reason_clean", F.upper(F.trim("return_reason")))
        .withColumn("is_repaired", F.coalesce(F.col("reason_clean") != F.col("return_reason"), F.lit(False)))
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.when(F.col("txn_id_clean").isNull(), F.lit("NULL_TRANSACTION_ID")),
            F.when(F.col("return_dt").isNull(), F.lit("INVALID_RETURN_DATE")),
            F.when(F.col("product_id_int").isNull(), F.lit("NULL_PRODUCT_ID")),
            F.when(F.col("store_id_int").isNull(), F.lit("NULL_STORE_ID")),
            F.when(F.col("quantity_int").isNull() | (F.col("quantity_int") <= 0), F.lit("INVALID_RETURN_QTY")),
            rescued_err,
        )))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


# ==============================================================================
# 04. Streaming JSON Repairs, Order Exploding & Centralized Quarantine
# ==============================================================================
def _clean_promo_groups_expr(promo_groups_col, single_promo_col=None):
    """Normalizes nested ARRAY<ARRAY<STRING>> promotion codes (trims & uppercases elements)."""
    cleaned_nested = F.transform(
        promo_groups_col,
        lambda grp: F.transform(
            F.coalesce(grp, F.array()),
            lambda code: F.upper(F.trim(code)),
        ),
    )
    if single_promo_col is not None:
        return (
            F.when(promo_groups_col.isNotNull() & (F.size(promo_groups_col) > 0), cleaned_nested)
            .when(
                single_promo_col.isNotNull() & (F.trim(single_promo_col) != ""),
                F.array(F.array(F.upper(F.trim(single_promo_col)))),
            )
            .otherwise(F.array())
        )
    return F.when(promo_groups_col.isNotNull(), cleaned_nested).otherwise(F.array())


def repair_unified_orders(df_kafka_raw: DataFrame, df_amend_raw: DataFrame) -> DataFrame:
    kafka_rescued_err = _rescued_error_expr(df_kafka_raw)
    amend_rescued_err = _rescued_error_expr(df_amend_raw)

    df_kafka = (
        df_kafka_raw
        .withColumn("raw_clean", F.trim("raw_payload"))
        .withColumn("extracted_event_id", F.get_json_object("raw_clean", "$.event_id"))
        .withColumn("extracted_event_type", F.get_json_object("raw_clean", "$.event_type"))
        .withColumn("p", F.from_json("raw_clean", KAFKA_ORDER_DDL, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
        .select(
            F.coalesce("p.event_id", "extracted_event_id").alias("event_id"),
            F.when(
                F.lower(F.trim(F.coalesce("p.event_type", "extracted_event_type"))) == "order_placed",
                F.lit("order_created"),
            ).otherwise(F.lower(F.trim(F.coalesce("p.event_type", "extracted_event_type")))).alias("event_type"),
            F.when(F.trim("p.order_id") == "", F.lit(None)).otherwise(F.trim("p.order_id")).alias("order_id"),
            F.coalesce(F.trim("p.customer_id"), F.trim("p.customer.id")).alias("customer_id"),
            F.trim("p.customer.region").alias("customer_region"),
            F.col("p.store_id").alias("store_id"),
            F.upper(F.coalesce(F.trim("p.channel"), F.lit("UNKNOWN"))).alias("channel"),
            F.upper(F.trim("p.payment.method")).alias("payment_method"),
            F.upper(F.trim("p.shipping.method")).alias("shipping_method"),
            F.trim("p.shipping.city").alias("shipping_city"),
            F.trim("p.shipping.state").alias("shipping_state"),
            F.trim("p.shipping.country").alias("shipping_country"),
            _clean_promo_groups_expr(F.col("p.promotion_groups"), F.col("p.promo_code")).alias("promotion_groups"),
            F.col("p.items").alias("items"),
            F.expr("try_cast(p.event_time AS TIMESTAMP)").alias("event_ts"),
            F.col("p._corrupt").alias("_corrupt"),
            kafka_rescued_err.alias("_rescued_err"),
            F.coalesce(
                (F.lower(F.trim(F.coalesce("p.event_type", "extracted_event_type"))) == "order_placed")
                | (F.col("p.channel").isNotNull() & (F.trim("p.channel") != F.col("p.channel")))
                | (F.col("p.payment.method").isNotNull() & (F.upper(F.trim("p.payment.method")) != F.col("p.payment.method")))
                | (F.col("p.promo_code").isNotNull() & (F.upper(F.trim("p.promo_code")) != F.col("p.promo_code"))),
                F.lit(False),
            ).alias("is_repaired"),
            F.lit("kafka_online_orders").alias("_source_feed"),
            _opt_col(df_kafka_raw, "event_key", "string"),
            _opt_col(df_kafka_raw, "kafka_topic", "string"),
            _opt_col(df_kafka_raw, "kafka_partition", "int"),
            _opt_col(df_kafka_raw, "kafka_offset", "bigint"),
            _opt_col(df_kafka_raw, "kafka_timestamp", "timestamp"),
            _opt_col(df_kafka_raw, "_source_file", "string"),
            "extracted_event_id",
            "extracted_event_type",
            "raw_payload",
            "_ingest_ts",
            "_batch_id",
        )
    )

    df_amend = (
        df_amend_raw
        .withColumn("raw_clean", F.trim("raw_payload"))
        .withColumn("extracted_event_id", F.get_json_object("raw_clean", "$.event_id"))
        .withColumn("extracted_event_type", F.get_json_object("raw_clean", "$.event_type"))
        .withColumn("p", F.from_json("raw_clean", AMENDMENT_ORDER_DDL, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
        .select(
            F.coalesce("p.event_id", "extracted_event_id").alias("event_id"),
            F.lower(F.trim(F.coalesce("p.event_type", "extracted_event_type"))).alias("event_type"),
            F.when(F.trim("p.order_id") == "", F.lit(None)).otherwise(F.trim("p.order_id")).alias("order_id"),
            F.trim("p.customer.id").alias("customer_id"),
            F.trim("p.customer.region").alias("customer_region"),
            F.col("p.store_id").alias("store_id"),
            F.upper(F.coalesce(F.trim("p.channel"), F.lit("UNKNOWN"))).alias("channel"),
            F.upper(F.trim("p.payment.method")).alias("payment_method"),
            F.upper(F.trim("p.shipping.method")).alias("shipping_method"),
            F.trim("p.shipping.city").alias("shipping_city"),
            F.trim("p.shipping.state").alias("shipping_state"),
            F.trim("p.shipping.country").alias("shipping_country"),
            _clean_promo_groups_expr(F.col("p.promotion_groups")).alias("promotion_groups"),
            F.col("p.items").alias("items"),
            F.expr("try_cast(p.event_time AS TIMESTAMP)").alias("event_ts"),
            F.col("p._corrupt").alias("_corrupt"),
            amend_rescued_err.alias("_rescued_err"),
            F.coalesce(
                (F.col("raw_clean") != F.col("raw_payload"))
                | F.col("p.channel").isNull()
                | (F.trim("p.channel") != F.col("p.channel"))
                | (F.col("p.payment.method").isNotNull() & (F.upper(F.trim("p.payment.method")) != F.col("p.payment.method"))),
                F.lit(False),
            ).alias("is_repaired"),
            F.lit("json_order_amendments").alias("_source_feed"),
            F.lit(None).cast("string").alias("event_key"),
            F.lit(None).cast("string").alias("kafka_topic"),
            F.lit(None).cast("int").alias("kafka_partition"),
            F.lit(None).cast("bigint").alias("kafka_offset"),
            F.lit(None).cast("timestamp").alias("kafka_timestamp"),
            _opt_col(df_amend_raw, "_source_file", "string"),
            "extracted_event_id",
            "extracted_event_type",
            "raw_payload",
            "_ingest_ts",
            "_batch_id",
        )
    )

    return (
        df_kafka.unionByName(df_amend)
        .withColumn(
            "has_missing_item_product",
            F.coalesce(
                F.exists("items", lambda i: i.isNull() | i.product_id.isNull() | (F.trim(i.product_id) == "")),
                F.lit(False),
            ),
        )
        .withColumn(
            "has_invalid_item",
            F.coalesce(
                F.exists(
                    "items",
                    lambda i: i.isNull()
                    | i.product_id.isNull()
                    | (F.trim(i.product_id) == "")
                    | i.qty.isNull()
                    | (i.qty <= 0)
                    | i.unit_price.isNull()
                    | (i.unit_price <= 0),
                ),
                F.lit(False),
            ),
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.col("_rescued_err"),
            F.when(F.col("_corrupt").isNotNull(), F.lit("MALFORMED_JSON")),
            F.when(F.col("event_id").isNull() | (F.trim("event_id") == ""), F.lit("MISSING_EVENT_ID")),
            F.when(F.col("event_type").isNull() | (F.trim("event_type") == ""), F.lit("MISSING_EVENT_TYPE")),
            F.when(F.col("order_id").isNull(), F.lit("MISSING_ORDER_ID")),
            F.when(F.col("event_ts").isNull(), F.lit("INVALID_EVENT_TIME")),
            F.when(
                (F.coalesce(F.col("event_type"), F.lit("")) != "order_cancelled")
                & (F.col("items").isNull() | (F.size("items") == 0)),
                F.lit("EMPTY_OR_NULL_ITEMS"),
            ),
            F.when(
                (F.coalesce(F.col("event_type"), F.lit("")) != "order_cancelled") & F.col("has_missing_item_product"),
                F.lit("MISSING_ITEM_PRODUCT_ID"),
            ),
            F.when(
                (F.coalesce(F.col("event_type"), F.lit("")) != "order_cancelled") & F.col("has_invalid_item"),
                F.lit("INVALID_ITEM_QTY_OR_PRICE"),
            ),
        )))
        .drop("_rescued_err")
    )


def build_order_headers(latest_orders_df: DataFrame) -> DataFrame:
    is_cancelled = F.coalesce(F.col("event_type"), F.lit("")) == "order_cancelled"
    return (
        latest_orders_df
        .withColumn(
            "gross_order_value",
            F.when(is_cancelled | F.col("items").isNull(), F.lit(0.0).cast("decimal(18,2)"))
            .otherwise(
                F.aggregate(
                    "items",
                    F.lit(0.0).cast("decimal(18,2)"),
                    lambda acc, x: (acc + (x.qty * x.unit_price)).cast("decimal(18,2)"),
                )
            ),
        )
        .withColumn(
            "total_qty",
            F.when(is_cancelled | F.col("items").isNull(), F.lit(0))
            .otherwise(F.aggregate("items", F.lit(0), lambda acc, x: acc + x.qty)),
        )
        .dropDuplicates(["order_id"])
        .select(
            "order_id",
            "event_id",
            "event_type",
            "customer_id",
            "customer_region",
            "store_id",
            "channel",
            "payment_method",
            "shipping_method",
            "shipping_city",
            "shipping_state",
            "shipping_country",
            "total_qty",
            "gross_order_value",
            "event_ts",
            "is_late",
            "is_repaired",
            "_source_feed",
            "_silver_processed_ts",
        )
    )


def build_order_lines(latest_orders_df: DataFrame) -> DataFrame:
    return (
        latest_orders_df
        .filter(F.coalesce(F.col("event_type"), F.lit("")) != "order_cancelled")
        .select("order_id", "event_ts", F.posexplode_outer("items").alias("line_no", "item"))
        .select(
            "order_id",
            (F.col("line_no") + 1).alias("line_no"),
            F.trim(F.col("item.product_id")).alias("product_id"),
            F.col("item.qty").alias("qty"),
            F.col("item.unit_price").alias("unit_price"),
            (F.col("item.qty") * F.col("item.unit_price")).cast("decimal(18,2)").alias("line_gross"),
            "event_ts",
            F.current_timestamp().alias("_silver_processed_ts"),
        )
    )


def build_order_promos(latest_orders_df: DataFrame) -> DataFrame:
    return (
        latest_orders_df
        .filter(F.coalesce(F.col("event_type"), F.lit("")) != "order_cancelled")
        .select("order_id", F.explode_outer(F.flatten("promotion_groups")).alias("promo_code"))
        .filter(F.col("promo_code").isNotNull() & (F.trim("promo_code") != ""))
        .withColumn("promo_code", F.upper(F.trim("promo_code")))
        .dropDuplicates(["order_id", "promo_code"])
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )


def repair_inventory_audit(df: DataFrame) -> DataFrame:
    rescued_err = _rescued_error_expr(df)
    return (
        df
        .withColumn("raw_clean", F.trim("raw_payload"))
        .withColumn("extracted_event_id", F.get_json_object("raw_clean", "$.event_id"))
        .withColumn("extracted_event_type", F.get_json_object("raw_clean", "$.event_type"))
        .withColumn("p", F.from_json("raw_clean", INV_JSON_SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt"}))
        .select(
            F.coalesce("p.event_id", "extracted_event_id").alias("event_id"),
            F.upper(F.trim(F.coalesce("p.event_type", "extracted_event_type"))).alias("event_type"),
            F.col("p.product_id").alias("product_id"),
            F.col("p.store_id").alias("store_id"),
            F.col("p.qty_delta").alias("qty_delta"),
            F.expr("try_cast(p.event_time AS TIMESTAMP)").alias("event_ts"),
            F.col("p._corrupt").alias("_corrupt"),
            rescued_err.alias("_rescued_err"),
            _opt_col(df, "event_key", "string"),
            _opt_col(df, "kafka_topic", "string"),
            _opt_col(df, "kafka_partition", "int"),
            _opt_col(df, "kafka_offset", "bigint"),
            _opt_col(df, "kafka_timestamp", "timestamp"),
            _opt_col(df, "_source_file", "string"),
            "extracted_event_id",
            "extracted_event_type",
            "raw_payload",
            "_batch_id",
        )
        .withColumn("_error_reasons", F.array_compact(F.array(
            F.col("_rescued_err"),
            F.when(F.col("_corrupt").isNotNull(), F.lit("MALFORMED_JSON")),
            F.when(F.col("event_id").isNull() | (F.trim("event_id") == ""), F.lit("MISSING_EVENT_ID")),
            F.when(F.col("event_type").isNull() | (F.trim("event_type") == ""), F.lit("MISSING_EVENT_TYPE")),
            F.when(F.col("product_id").isNull() | F.col("store_id").isNull(), F.lit("MISSING_PRODUCT_OR_STORE_ID")),
            F.when(F.col("qty_delta").isNull() | (F.col("qty_delta") == 0), F.lit("INVALID_QTY_DELTA")),
            F.when(F.col("event_ts").isNull(), F.lit("INVALID_EVENT_TIME")),
        )))
        .drop("_rescued_err")
    )


def to_quarantine(df: DataFrame, source_table: str, key_col: str, raw_col: str = None) -> DataFrame:
    payload_expr = (
        F.col(raw_col)
        if raw_col
        else F.to_json(F.struct(*[c for c in df.columns if c != "_error_reasons"]))
    )
    return (
        df.filter(F.size("_error_reasons") > 0)
        .select(
            F.lit(source_table).alias("source_table"),
            F.coalesce(F.col(key_col).cast("string"), F.lit("NULL_KEY")).alias("record_key"),
            F.concat_ws("; ", F.col("_error_reasons")).alias("error_reason"),
            F.current_timestamp().alias("quarantined_at"),
            redact_pii_expr(payload_expr).alias("raw_payload"),
            _opt_col(df, "event_key", "string"),
            _opt_col(df, "kafka_topic", "string"),
            _opt_col(df, "kafka_partition", "int"),
            _opt_col(df, "kafka_offset", "bigint"),
            _opt_col(df, "kafka_timestamp", "timestamp"),
            _opt_col(df, "_source_file", "string"),
            F.col("_batch_id").cast("string").alias("_batch_id"),
        )
    )