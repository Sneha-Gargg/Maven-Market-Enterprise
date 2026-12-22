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
    """Returns the expected output schema for gold.dim_customer (includes phone for UC PII masking)."""
    return StructType([
        StructField("customer_sk", LongType(), False),
        StructField("customer_id", IntegerType(), True),
        StructField("customer_acct_num", StringType(), True),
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
    """Returns (numerator / denominator) * 100 as decimal(6,2), or NULL when denominator is 0."""
    return (
        F.when(F.col(denominator_col).isNull() | (F.col(denominator_col) == 0), F.lit(None).cast("decimal(6,2)"))
        .otherwise((F.col(numerator_col) / F.col(denominator_col) * F.lit(100.0)).cast("decimal(6,2)"))
        .alias(alias_name)
    )


def safe_pct_expr(numerator_expr, denominator_expr):
    """Expression-based variant of safe_pct for inline row-level margin calculations."""
    return (
        F.when(denominator_expr.isNull() | (denominator_expr == 0), F.lit(None).cast("decimal(6,2)"))
        .otherwise(((numerator_expr / denominator_expr) * F.lit(100.0)).cast("decimal(6,2)"))
    )


def anchor_initial_scd2_version(df: DataFrame) -> DataFrame:
    """
    Anchors each customer's earliest SCD2 version (__START_AT) to 1900-01-01
    so historical POS transactions join cleanly while later versions keep exact timestamps.
    """
    cols = set(df.columns)
    acct_col = F.col("customer_acct_num") if "customer_acct_num" in cols else F.lit(None).cast("string")
    phone_col = F.col("phone") if "phone" in cols else F.lit(None).cast("string")

    w_cust = Window.partitionBy("customer_id").orderBy(F.col("__START_AT").asc())
    return (
        df.withColumn("_ver_rn", F.row_number().over(w_cust))
        .select(
            F.xxhash64(F.col("customer_id"), F.col("__START_AT")).alias("customer_sk"),
            F.col("customer_id").cast("int").alias("customer_id"),
            acct_col.cast("string").alias("customer_acct_num"),
            F.col("first_name").cast("string").alias("first_name"),
            F.col("last_name").cast("string").alias("last_name"),
            F.col("email").cast("string").alias("email"),
            phone_col.cast("string").alias("phone"),
            F.col("loyalty_tier").cast("string").alias("loyalty_tier"),
            F.coalesce(F.col("loyalty_points").cast("int"), F.lit(0)).alias("loyalty_points"),
            F.col("city").cast("string").alias("city"),
            F.col("state").cast("string").alias("state"),
            F.col("country").cast("string").alias("country"),
            F.when(F.col("_ver_rn") == 1, F.lit("1900-01-01 00:00:00").cast("timestamp"))
            .otherwise(F.col("__START_AT").cast("timestamp"))
            .alias("effective_from"),
            F.col("__END_AT").cast("timestamp").alias("effective_to"),
            F.col("__END_AT").isNull().alias("is_current"),
        )
    )


def calculate_pos_line_measures(df: DataFrame) -> DataFrame:
    """
    Computes POS Gross Sales, Capped Promo Discount, Net Sales, Cost, Gross Profit,
    and Profit Margin % on joined transaction + product + active promotion rows.
    """
    gross_expr = (F.col("s.quantity") * F.col("p.retail_price")).cast("decimal(18,2)")
    raw_disc_expr = (
        F.when(
            F.upper(F.col("pr.discount_type")) == "PERCENT",
            (gross_expr * F.col("pr.discount_value") / F.lit(100.0)).cast("decimal(18,2)"),
        )
        .when(
            F.upper(F.col("pr.discount_type")) == "FLAT",
            F.col("pr.discount_value").cast("decimal(18,2)"),
        )
        .otherwise(F.lit(0.0).cast("decimal(18,2)"))
    )
    capped_disc_expr = F.least(gross_expr, F.greatest(F.lit(0.0).cast("decimal(18,2)"), raw_disc_expr)).cast("decimal(18,2)")
    cost_expr = (F.col("s.quantity") * F.col("p.cost")).cast("decimal(18,2)")

    return (
        df
        .withColumn("_gross_sales", gross_expr)
        .withColumn("_discount_amount", capped_disc_expr)
        .withColumn("_net_sales", (F.col("_gross_sales") - F.col("_discount_amount")).cast("decimal(18,2)"))
        .withColumn("_cost_amount", cost_expr)
        .withColumn("_gross_profit", (F.col("_net_sales") - F.col("_cost_amount")).cast("decimal(18,2)"))
        .withColumn("_profit_margin_pct", safe_pct_expr(F.col("_gross_profit"), F.col("_net_sales")))
    )


def calculate_capped_order_discount(df: DataFrame) -> DataFrame:
    """Computes flat + percentage promo discount capped at gross_order_value so net_order_value >= 0."""
    gross_col = F.coalesce(F.col("h.gross_order_value"), F.lit(0)).cast("decimal(18,2)")
    calc_disc = F.least(
        gross_col,
        F.greatest(
            F.lit(0.0).cast("decimal(18,2)"),
            (
                F.coalesce(F.col("od.flat_disc"), F.lit(0))
                + (gross_col * F.coalesce(F.col("od.pct_disc"), F.lit(0)) / F.lit(100.0))
            ).cast("decimal(18,2)"),
        ),
    ).cast("decimal(18,2)")
    return df.withColumn("_gross_order_value", gross_col).withColumn("_discount_amount", calc_disc)


def compute_customer_product_affinity(
    sales_df: DataFrame,
    customers_df: DataFrame,
    products_df: DataFrame,
    min_pair_baskets: int = 2,
) -> DataFrame:
    """
    Computes customer-level product affinity (Support, Confidence, Lift) using
    business key customer_id across all SCD2 versions.
    """
    baskets = (
        sales_df.alias("s")
        .filter((F.col("s.customer_sk") != -1) & (F.col("s.product_sk") != -1))
        .join(
            customers_df.filter("customer_sk != -1").select("customer_sk", "customer_id").alias("c"),
            F.col("s.customer_sk") == F.col("c.customer_sk"),
            "inner",
        )
        .select(F.col("c.customer_id").cast("string").alias("basket_id"), F.col("s.product_sk"))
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

    p = products_df.select("product_sk", "product_id", "name", "department")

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
            "product_a_id",
            "product_a_name",
            "department_a",
            "product_b_id",
            "product_b_name",
            "department_b",
            "pair_baskets",
            "total_baskets",
            F.round(F.col("pair_baskets") / F.nullif(F.col("total_baskets"), F.lit(0)), 4).alias("support"),
            F.round(F.col("pair_baskets") / F.nullif(F.col("baskets_a"), F.lit(0)), 4).alias("confidence_a_to_b"),
            F.round(F.col("pair_baskets") / F.nullif(F.col("baskets_b"), F.lit(0)), 4).alias("confidence_b_to_a"),
            F.round(
                (F.col("pair_baskets") / F.nullif(F.col("total_baskets"), F.lit(0)))
                / F.nullif(
                    (F.col("baskets_a") / F.nullif(F.col("total_baskets"), F.lit(0)))
                    * (F.col("baskets_b") / F.nullif(F.col("total_baskets"), F.lit(0))),
                    F.lit(0.0),
                ),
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
