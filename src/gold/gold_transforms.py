from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window


# ==============================================================================
# Schema Contracts (for assertSchemaEqual unit tests)
# ==============================================================================
def get_dim_customer_schema() -> StructType:
    """Returns the expected output schema for gold.dim_customer."""
    return StructType([
        StructField("customer_sk", LongType(), False),
        StructField("customer_id", IntegerType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("loyalty_tier", StringType(), True),
        StructField("loyalty_points", IntegerType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("country", StringType(), True),
        StructField("effective_from", TimestampType(), True),
        StructField("effective_to", TimestampType(), True),
        StructField("is_current", BooleanType(), False),
    ])


def get_product_affinity_schema() -> StructType:
    """Returns the expected output schema for gold.agg_product_affinity."""
    return StructType([
        StructField("product_a_id", IntegerType(), True),
        StructField("product_a_name", StringType(), True),
        StructField("department_a", StringType(), True),
        StructField("product_b_id", IntegerType(), True),
        StructField("product_b_name", StringType(), True),
        StructField("department_b", StringType(), True),
        StructField("pair_baskets", LongType(), False),
        StructField("total_baskets", LongType(), False),
        StructField("support", DoubleType(), True),
        StructField("confidence_a_to_b", DoubleType(), True),
        StructField("confidence_b_to_a", DoubleType(), True),
        StructField("lift", DoubleType(), True),
    ])


# ==============================================================================
# Pure PySpark Transformation Helpers
# ==============================================================================
def parse_prefixed_id(col_name: str):
    """
    Validates an optional alphabetic prefix followed by digits (e.g., 'C101', 'P10', '101'),
    strips the alphabetic prefix, and safely casts to INT. Returns NULL for invalid values.
    """
    return F.expr(
        f"CASE WHEN trim(cast({col_name} as string)) RLIKE '^[A-Za-z]*[0-9]+$' "
        f"THEN try_cast(regexp_replace(trim(cast({col_name} as string)), '^[A-Za-z]+', '') as int) "
        f"ELSE NULL END"
    )


def safe_pct(numerator_col: str, denominator_col: str, alias_name: str):
    """Returns (numerator / denominator) * 100 as decimal(6,2), or NULL when denominator is 0/NULL."""
    return (
        F.when((F.col(denominator_col).isNull()) | (F.col(denominator_col) == 0), F.lit(None))
        .otherwise((F.col(numerator_col) / F.col(denominator_col) * 100).cast("decimal(6,2)"))
        .alias(alias_name)
    )


def anchor_initial_scd2_version(df: DataFrame) -> DataFrame:
    """
    Anchors each customer's earliest SCD2 version (__START_AT) to 1900-01-01
    so historical POS transactions join cleanly while later versions keep exact timestamps.
    """
    w_cust = Window.partitionBy("customer_id").orderBy(
        F.col("__START_AT").asc(),
        F.col("__END_AT").asc_nulls_last(),
    )
    return (
        df.withColumn("_ver_rn", F.row_number().over(w_cust))
        .select(
            F.xxhash64(F.col("customer_id"), F.col("__START_AT")).alias("customer_sk"),
            F.col("customer_id"),
            F.col("first_name"),
            F.col("last_name"),
            F.col("email"),
            F.col("phone"),
            F.col("loyalty_tier"),
            F.col("loyalty_points"),
            F.col("city"),
            F.col("state"),
            F.col("country"),
            F.when(F.col("_ver_rn") == 1, F.lit("1900-01-01 00:00:00").cast("timestamp"))
            .otherwise(F.col("__START_AT").cast("timestamp"))
            .alias("effective_from"),
            F.col("__END_AT").cast("timestamp").alias("effective_to"),
            F.col("__END_AT").isNull().alias("is_current"),
        )
    )


def calculate_pos_discount(
    gross_sales_col,
    discount_type_col,
    discount_value_col,
):
    """
    Computes eligible POS promotion discount (FLAT or PERCENT),
    floored at 0.00 and capped at gross_sales so net_sales >= 0.
    """
    gross_dec = F.coalesce(gross_sales_col, F.lit(0)).cast("decimal(18,2)")
    raw_disc = (
        F.when(F.upper(F.trim(discount_type_col)) == "FLAT", F.coalesce(discount_value_col, F.lit(0)))
        .when(
            F.upper(F.trim(discount_type_col)) == "PERCENT",
            gross_dec * F.coalesce(discount_value_col, F.lit(0)) / F.lit(100.0),
        )
        .otherwise(F.lit(0))
        .cast("decimal(18,2)")
    )
    return F.least(gross_dec, F.greatest(F.lit(0).cast("decimal(18,2)"), raw_disc)).cast("decimal(18,2)")


def calculate_capped_order_discount(df: DataFrame) -> DataFrame:
    """Computes flat + percentage promo discount capped at gross_order_value so net_order_value >= 0."""
    gross_col = F.coalesce(F.col("h.gross_order_value"), F.lit(0)).cast("decimal(18,2)")
    calc_disc = F.least(
        gross_col,
        (
            F.coalesce(F.col("od.flat_disc"), F.lit(0))
            + (gross_col * F.coalesce(F.col("od.pct_disc"), F.lit(0)) / F.lit(100.0))
        ).cast("decimal(18,2)"),
    )
    return df.withColumn("_gross_order_value", gross_col).withColumn("_discount_amount", calc_disc)


def compute_customer_product_affinity(
    sales_df: DataFrame,
    customers_df: DataFrame,
    products_df: DataFrame,
    min_pair_baskets: int = 2,
) -> DataFrame:
    """
    Computes basket-level product affinity (Support, Confidence, Lift) using the
    documented customer_id + store_sk + date_key basket identifier across SCD2 versions.
    """
    baskets = (
        sales_df.alias("s")
        .filter(
            (F.col("s.customer_sk") != -1)
            & (F.col("s.product_sk") != -1)
            & (F.col("s.store_sk") != -1)
            & F.col("s.date_key").isNotNull()
        )
        .join(
            customers_df.filter("customer_sk != -1").select("customer_sk", "customer_id").alias("c"),
            F.col("s.customer_sk") == F.col("c.customer_sk"),
            "inner",
        )
        .select(
            F.concat_ws("_", F.col("c.customer_id"), F.col("s.store_sk"), F.col("s.date_key")).alias("basket_id"),
            F.col("s.product_sk"),
        )
        .distinct()
    )

    total_baskets_df = baskets.agg(F.countDistinct("basket_id").alias("total_baskets"))
    prod_counts = baskets.groupBy("product_sk").agg(F.countDistinct("basket_id").alias("prod_baskets"))

    pairs = (
        baskets.alias("a")
        .join(
            baskets.alias("b"),
            (F.col("a.basket_id") == F.col("b.basket_id")) & (F.col("a.product_sk") < F.col("b.product_sk")),
            "inner",
        )
        .groupBy(F.col("a.product_sk").alias("product_a_sk"), F.col("b.product_sk").alias("product_b_sk"))
        .agg(F.countDistinct("a.basket_id").alias("pair_baskets"))
        .filter(F.col("pair_baskets") >= min_pair_baskets)
    )

    p = products_df.filter("product_sk != -1").select("product_sk", "product_id", "name", "department")

    return (
        pairs.crossJoin(total_baskets_df)
        .join(
            prod_counts.select(
                F.col("product_sk").alias("product_a_sk"),
                F.col("prod_baskets").alias("baskets_a"),
            ),
            "product_a_sk",
        )
        .join(
            prod_counts.select(
                F.col("product_sk").alias("product_b_sk"),
                F.col("prod_baskets").alias("baskets_b"),
            ),
            "product_b_sk",
        )
        .join(
            p.select(
                F.col("product_sk").alias("product_a_sk"),
                F.col("product_id").alias("product_a_id"),
                F.col("name").alias("product_a_name"),
                F.col("department").alias("department_a"),
            ),
            "product_a_sk",
        )
        .join(
            p.select(
                F.col("product_sk").alias("product_b_sk"),
                F.col("product_id").alias("product_b_id"),
                F.col("name").alias("product_b_name"),
                F.col("department").alias("department_b"),
            ),
            "product_b_sk",
        )
        .select(
            "product_a_id", "product_a_name", "department_a",
            "product_b_id", "product_b_name", "department_b",
            "pair_baskets", "total_baskets",
            F.round(F.col("pair_baskets") / F.col("total_baskets"), 4).alias("support"),
            F.round(F.col("pair_baskets") / F.col("baskets_a"), 4).alias("confidence_a_to_b"),
            F.round(F.col("pair_baskets") / F.col("baskets_b"), 4).alias("confidence_b_to_a"),
            F.round(
                (F.col("pair_baskets") / F.col("total_baskets"))
                / ((F.col("baskets_a") / F.col("total_baskets")) * (F.col("baskets_b") / F.col("total_baskets"))),
                4,
            ).alias("lift"),
        )
    )


def assign_rfm_segments(rfm_base_df: DataFrame) -> DataFrame:
    """Scores customers into 1-5 R/F/M quintiles and assigns retention segments."""
    w_r = Window.orderBy(F.col("recency_days").desc())
    w_f = Window.orderBy(F.col("frequency_baskets").asc())
    w_m = Window.orderBy(F.col("monetary_value").asc())

    return (
        rfm_base_df.withColumn("r_score", F.ntile(5).over(w_r))
        .withColumn("f_score", F.ntile(5).over(w_f))
        .withColumn("m_score", F.ntile(5).over(w_m))
        .withColumn("rfm_score", F.concat(F.col("r_score"), F.col("f_score"), F.col("m_score")))
        .withColumn(
            "rfm_segment",
            F.when((F.col("r_score") >= 4) & (F.col("f_score") >= 4) & (F.col("m_score") >= 4), "Champions")
            .when((F.col("r_score") >= 3) & (F.col("f_score") >= 4), "Loyal Customers")
            .when((F.col("r_score") >= 4) & (F.col("f_score").between(2, 3)), "Potential Loyalists")
            .when((F.col("r_score") <= 2) & (F.col("f_score") >= 3) & (F.col("m_score") >= 3), "At Risk")
            .when((F.col("r_score") <= 2) & (F.col("f_score") <= 2), "Hibernating")
            .otherwise("Need Attention"),
        )
    )