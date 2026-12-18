import datetime
import os
import sys
from decimal import Decimal
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual

_GOLD_SRC = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "src", "gold"))
if os.path.isdir(_GOLD_SRC) and _GOLD_SRC not in sys.path:
    sys.path.insert(0, _GOLD_SRC)

import gold_transforms


# ==============================================================================
# 1. Schema Validation Tests (assertSchemaEqual)
# ==============================================================================
def test_get_dim_customer_schema_match(spark):
    input_schema = StructType([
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
        StructField("__START_AT", TimestampType(), True),
        StructField("__END_AT", TimestampType(), True),
    ])
    sample_df = spark.createDataFrame([], schema=input_schema)

    actual_schema = gold_transforms.anchor_initial_scd2_version(sample_df).schema
    expected_schema = gold_transforms.get_dim_customer_schema()

    assertSchemaEqual(actual_schema, expected_schema)


def test_get_product_affinity_schema_match(spark):
    sales_df = spark.createDataFrame(
        [
            (10, 100, 1, 20261125),
            (10, 200, 1, 20261125),
            (20, 100, 2, 20261126),
            (20, 200, 2, 20261126),
        ],
        schema=StructType([
            StructField("customer_sk", LongType(), True),
            StructField("product_sk", LongType(), True),
            StructField("store_sk", LongType(), True),
            StructField("date_key", IntegerType(), True),
        ]),
    )
    customers_df = spark.createDataFrame(
        [(10, 1), (20, 2)],
        schema=StructType([
            StructField("customer_sk", LongType(), True),
            StructField("customer_id", IntegerType(), True),
        ]),
    )
    products_df = spark.createDataFrame(
        [(100, 1001, "Milk", "Dairy"), (200, 1002, "Bread", "Bakery")],
        schema=StructType([
            StructField("product_sk", LongType(), True),
            StructField("product_id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("department", StringType(), True),
        ]),
    )

    actual_schema = gold_transforms.compute_customer_product_affinity(
        sales_df, customers_df, products_df, min_pair_baskets=2
    ).schema
    expected_schema = gold_transforms.get_product_affinity_schema()

    assertSchemaEqual(actual_schema, expected_schema)


# ==============================================================================
# 2. DataFrame Transformation Tests (assertDataFrameEqual)
# ==============================================================================
def test_safe_pct_valid_and_zero_denominator(spark):
    sample_df = spark.createDataFrame([(25.0, 100.0), (10.0, 0.0)], ["num", "den"])
    expected_df = spark.createDataFrame(
        [(25.0, 100.0, Decimal("25.00")), (10.0, 0.0, None)],
        schema=StructType([
            StructField("num", DoubleType(), True),
            StructField("den", DoubleType(), True),
            StructField("margin_pct", DecimalType(6, 2), True),
        ]),
    )

    actual_df = sample_df.withColumn("margin_pct", gold_transforms.safe_pct("num", "den", "margin_pct"))
    assertDataFrameEqual(actual_df, expected_df)


def test_anchor_initial_scd2_version_valid(spark):
    t1 = datetime.datetime(2026, 12, 4, 10, 0, 0)
    t2 = datetime.datetime(2027, 1, 15, 9, 0, 0)
    input_schema = StructType([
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
        StructField("__START_AT", TimestampType(), True),
        StructField("__END_AT", TimestampType(), True),
    ])
    sample_df = spark.createDataFrame(
        [
            (101, "Ada", "Lovelace", "ada@test.com", "555-0100", "Silver", 100, "LA", "CA", "USA", t1, t2),
            (101, "Ada", "Lovelace", "ada@test.com", "555-0100", "Gold", 500, "LA", "CA", "USA", t2, None),
        ],
        schema=input_schema,
    )

    actual_df = (
        gold_transforms.anchor_initial_scd2_version(sample_df)
        .select("customer_id", "loyalty_tier", "effective_from", "effective_to", "is_current")
        .orderBy("effective_from")
    )

    expected_df = spark.createDataFrame(
        [
            (101, "Silver", datetime.datetime(1900, 1, 1, 0, 0, 0), t2, False),
            (101, "Gold", t2, None, True),
        ],
        schema=StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("loyalty_tier", StringType(), True),
            StructField("effective_from", TimestampType(), True),
            StructField("effective_to", TimestampType(), True),
            StructField("is_current", BooleanType(), False),
        ]),
    )

    assertDataFrameEqual(actual_df, expected_df)


def test_calculate_pos_line_measures_flat_percent_cap_and_margin(spark):
    s = spark.createDataFrame(
        [("T1", 2), ("T2", 1), ("T3", 4), ("T4", 1)],
        ["txn_id", "quantity"],
    ).alias("s")
    p = spark.createDataFrame(
        [
            ("T1", Decimal("50.00"), Decimal("25.00")),
            ("T2", Decimal("20.00"), Decimal("10.00")),
            ("T3", Decimal("20.00"), Decimal("10.00")),
            ("T4", Decimal("50.00"), Decimal("30.00")),
        ],
        schema=StructType([
            StructField("txn_id", StringType(), True),
            StructField("retail_price", DecimalType(12, 2), True),
            StructField("cost", DecimalType(12, 2), True),
        ]),
    ).alias("p")
    pr = spark.createDataFrame(
        [
            ("T1", "PERCENT", Decimal("15.00")),
            ("T2", "FLAT", Decimal("50.00")),
            ("T3", "FLAT", Decimal("10.00")),
            ("T4", None, None),
        ],
        schema=StructType([
            StructField("txn_id", StringType(), True),
            StructField("discount_type", StringType(), True),
            StructField("discount_value", DecimalType(10, 2), True),
        ]),
    ).alias("pr")

    joined = (
        s.join(p, F.col("s.txn_id") == F.col("p.txn_id"), "inner")
        .join(pr, F.col("s.txn_id") == F.col("pr.txn_id"), "left")
    )

    actual_df = (
        gold_transforms.calculate_pos_line_measures(joined)
        .select(
            F.col("s.txn_id").alias("txn_id"),
            F.col("_gross_sales").alias("gross_sales"),
            F.col("_discount_amount").alias("discount_amount"),
            F.col("_net_sales").alias("net_sales"),
            F.col("_gross_profit").alias("gross_profit"),
            F.col("_profit_margin_pct").alias("profit_margin_pct"),
        )
        .orderBy("txn_id")
    )

    expected_df = spark.createDataFrame(
        [
            ("T1", Decimal("100.00"), Decimal("15.00"), Decimal("85.00"), Decimal("35.00"), Decimal("41.18")),
            ("T2", Decimal("20.00"), Decimal("20.00"), Decimal("0.00"), Decimal("-10.00"), None),
            ("T3", Decimal("80.00"), Decimal("10.00"), Decimal("70.00"), Decimal("30.00"), Decimal("42.86")),
            ("T4", Decimal("50.00"), Decimal("0.00"), Decimal("50.00"), Decimal("20.00"), Decimal("40.00")),
        ],
        schema=StructType([
            StructField("txn_id", StringType(), True),
            StructField("gross_sales", DecimalType(18, 2), True),
            StructField("discount_amount", DecimalType(18, 2), True),
            StructField("net_sales", DecimalType(18, 2), True),
            StructField("gross_profit", DecimalType(18, 2), True),
            StructField("profit_margin_pct", DecimalType(6, 2), True),
        ]),
    )

    assertDataFrameEqual(actual_df, expected_df)


def test_calculate_capped_order_discount_caps_at_gross_and_handles_cancelled(spark):
    headers = spark.createDataFrame(
        [("O1", Decimal("100.00")), ("O2", Decimal("20.00")), ("O3", Decimal("0.00"))],
        ["order_id", "gross_order_value"],
    ).alias("h")
    discounts = spark.createDataFrame(
        [("O1", Decimal("10.00"), Decimal("15.00")), ("O2", Decimal("50.00"), Decimal("0.00"))],
        ["order_id", "flat_disc", "pct_disc"],
    ).alias("od")
    joined = headers.join(discounts, F.col("h.order_id") == F.col("od.order_id"), "left")

    actual_df = gold_transforms.calculate_capped_order_discount(joined).select(
        F.col("h.order_id").alias("order_id"),
        F.col("_discount_amount").alias("discount_amount"),
    )

    expected_df = spark.createDataFrame(
        [("O1", Decimal("25.00")), ("O2", Decimal("20.00")), ("O3", Decimal("0.00"))],
        schema=StructType([
            StructField("order_id", StringType(), True),
            StructField("discount_amount", DecimalType(18, 2), True),
        ]),
    )

    assertDataFrameEqual(actual_df, expected_df)


def test_compute_customer_product_affinity_groups_across_scd2_versions(spark):
    sales_df = spark.createDataFrame(
        [
            (10, 100, 1, 20261125),
            (11, 200, 1, 20261125),
            (20, 100, 2, 20261126),
            (20, 200, 2, 20261126),
            (11, 100, 1, 20261127),
        ],
        schema=StructType([
            StructField("customer_sk", LongType(), True),
            StructField("product_sk", LongType(), True),
            StructField("store_sk", LongType(), True),
            StructField("date_key", IntegerType(), True),
        ]),
    )
    customers_df = spark.createDataFrame(
        [(-1, -1), (10, 1), (11, 1), (20, 2)],
        schema=StructType([
            StructField("customer_sk", LongType(), True),
            StructField("customer_id", IntegerType(), True),
        ]),
    )
    products_df = spark.createDataFrame(
        [(-1, -1, "Unknown Product", "Unknown"), (100, 1001, "Milk", "Dairy"), (200, 1002, "Bread", "Bakery")],
        schema=StructType([
            StructField("product_sk", LongType(), True),
            StructField("product_id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("department", StringType(), True),
        ]),
    )

    actual_df = gold_transforms.compute_customer_product_affinity(
        sales_df, customers_df, products_df, min_pair_baskets=2
    ).select("product_a_id", "product_b_id", "pair_baskets", "total_baskets", "support", "lift")

    expected_df = spark.createDataFrame(
        [(1001, 1002, 2, 2, 1.0, 1.0)],
        schema=StructType([
            StructField("product_a_id", IntegerType(), True),
            StructField("product_b_id", IntegerType(), True),
            StructField("pair_baskets", LongType(), False),
            StructField("total_baskets", LongType(), False),
            StructField("support", DoubleType(), True),
            StructField("lift", DoubleType(), True),
        ]),
    )

    assertDataFrameEqual(actual_df, expected_df)


def test_assign_rfm_segments_valid(spark):
    rfm_base_df = spark.createDataFrame(
        [
            (1, 1, 10, Decimal("1000.00")),
            (2, 10, 8, Decimal("800.00")),
            (3, 30, 5, Decimal("500.00")),
            (4, 60, 3, Decimal("300.00")),
            (5, 90, 1, Decimal("100.00")),
        ],
        schema=StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("recency_days", IntegerType(), True),
            StructField("frequency_baskets", LongType(), True),
            StructField("monetary_value", DecimalType(18, 2), True),
        ]),
    )

    actual_df = (
        gold_transforms.assign_rfm_segments(rfm_base_df)
        .select("customer_id", "rfm_score", "rfm_segment")
        .orderBy("customer_id")
    )

    expected_df = spark.createDataFrame(
        [
            (1, "555", "Champions"),
            (2, "444", "Champions"),
            (3, "333", "Need Attention"),
            (4, "222", "Hibernating"),
            (5, "111", "Hibernating"),
        ],
        schema=StructType([
            StructField("customer_id", IntegerType(), True),
            StructField("rfm_score", StringType(), False),
            StructField("rfm_segment", StringType(), False),
        ]),
    )

    assertDataFrameEqual(actual_df, expected_df)