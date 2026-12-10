import datetime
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

import gold_transforms


# ==============================================================================
# 1. Schema Validation Tests (assertSchemaEqual)
# ==============================================================================
def test_get_dim_customer_schema_match(spark):
    # Arrange
    input_schema = StructType([
        StructField("customer_id", IntegerType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("loyalty_tier", StringType(), True),
        StructField("loyalty_points", IntegerType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("country", StringType(), True),
        StructField("__START_AT", TimestampType(), True),
        StructField("__END_AT", TimestampType(), True),
    ])
    sample_df = spark.createDataFrame([], schema=input_schema)

    # Act
    actual_schema = gold_transforms.anchor_initial_scd2_version(sample_df).schema
    expected_schema = gold_transforms.get_dim_customer_schema()

    # Assert
    assertSchemaEqual(actual_schema, expected_schema)


def test_get_product_affinity_schema_match(spark):
    # Arrange
    sales_df = spark.createDataFrame(
        [(10, 100), (10, 200), (20, 100), (20, 200)],
        schema=StructType([
            StructField("customer_sk", LongType(), True),
            StructField("product_sk", LongType(), True),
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

    # Act
    actual_schema = gold_transforms.compute_customer_product_affinity(
        sales_df, customers_df, products_df, min_pair_baskets=2
    ).schema
    expected_schema = gold_transforms.get_product_affinity_schema()

    # Assert
    assertSchemaEqual(actual_schema, expected_schema)


# ==============================================================================
# 2. DataFrame Transformation Tests (assertDataFrameEqual)
# ==============================================================================
def test_safe_pct_valid_and_zero_denominator(spark):
    # Arrange
    sample_df = spark.createDataFrame([(25.0, 100.0), (10.0, 0.0)], ["num", "den"])
    expected_df = spark.createDataFrame(
        [(25.0, 100.0, Decimal("25.00")), (10.0, 0.0, None)],
        schema=StructType([
            StructField("num", DoubleType(), True),
            StructField("den", DoubleType(), True),
            StructField("margin_pct", DecimalType(6, 2), True),
        ]),
    )

    # Act
    actual_df = sample_df.withColumn("margin_pct", gold_transforms.safe_pct("num", "den", "margin_pct"))

    # Assert
    assertDataFrameEqual(actual_df, expected_df)


def test_anchor_initial_scd2_version_valid(spark):
    # Arrange
    t1 = datetime.datetime(2026, 12, 4, 10, 0, 0)
    t2 = datetime.datetime(2027, 1, 15, 9, 0, 0)
    input_schema = StructType([
        StructField("customer_id", IntegerType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("email", StringType(), True),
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
            (101, "Ada", "Lovelace", "ada@test.com", "Silver", 100, "LA", "CA", "USA", t1, t2),
            (101, "Ada", "Lovelace", "ada@test.com", "Gold", 500, "LA", "CA", "USA", t2, None),
        ],
        schema=input_schema,
    )

    # Act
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

    # Assert
    assertDataFrameEqual(actual_df, expected_df)


def test_calculate_capped_order_discount_caps_at_gross(spark):
    # Arrange
    headers = spark.createDataFrame(
        [("O1", Decimal("100.00")), ("O2", Decimal("20.00"))],
        ["order_id", "gross_order_value"],
    ).alias("h")
    discounts = spark.createDataFrame(
        [("O1", Decimal("10.00"), Decimal("15.00")), ("O2", Decimal("50.00"), Decimal("0.00"))],
        ["order_id", "flat_disc", "pct_disc"],
    ).alias("od")
    joined = headers.join(discounts, F.col("h.order_id") == F.col("od.order_id"), "left")

    # Act
    actual_df = gold_transforms.calculate_capped_order_discount(joined).select(
        F.col("h.order_id").alias("order_id"),
        F.col("_discount_amount").alias("discount_amount"),
    )

    expected_df = spark.createDataFrame(
        [("O1", Decimal("25.00")), ("O2", Decimal("20.00"))],
        schema=StructType([
            StructField("order_id", StringType(), True),
            StructField("discount_amount", DecimalType(18, 2), True),
        ]),
    )

    # Assert
    assertDataFrameEqual(actual_df, expected_df)


def test_compute_customer_product_affinity_merges_scd2_versions(spark):
    # Arrange: Customer 1 bought Product 100 under SK=10 and Product 200 under SK=11 (two SCD2 versions)
    sales_df = spark.createDataFrame(
        [(10, 100), (11, 200), (20, 100), (20, 200)],
        schema=StructType([
            StructField("customer_sk", LongType(), True),
            StructField("product_sk", LongType(), True),
        ]),
    )
    customers_df = spark.createDataFrame(
        [(10, 1), (11, 1), (20, 2)],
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

    # Act
    actual_df = gold_transforms.compute_customer_product_affinity(
        sales_df, customers_df, products_df, min_pair_baskets=2
    ).select("product_a_id", "product_b_id", "pair_baskets", "total_baskets", "lift")

    expected_df = spark.createDataFrame(
        [(1001, 1002, 2, 2, 1.0)],
        schema=StructType([
            StructField("product_a_id", IntegerType(), True),
            StructField("product_b_id", IntegerType(), True),
            StructField("pair_baskets", LongType(), False),
            StructField("total_baskets", LongType(), False),
            StructField("lift", DoubleType(), True),
        ]),
    )

    # Assert
    assertDataFrameEqual(actual_df, expected_df)


def test_assign_rfm_segments_valid(spark):
    # Arrange: 5 distinct customers produce deterministic 1..5 quintile scores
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

    # Act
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

    # Assert
    assertDataFrameEqual(actual_df, expected_df)