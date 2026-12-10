from datetime import date, datetime
from decimal import Decimal
from chispa.dataframe_comparer import assert_df_equality
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DateType, BooleanType, TimestampType
)
from transforms import repair_calendar, repair_stores, repair_products, build_clean_products


# --- 1. repair_calendar (2 tests) ---
def test_repair_calendar_parses_dates_and_imputes_missing_fields(spark):
    schema = StructType([
        StructField("date", StringType(), True),
        StructField("year", StringType(), True),
        StructField("quarter", StringType(), True),
        StructField("month", StringType(), True),
        StructField("month_name", StringType(), True),
        StructField("day_of_week", StringType(), True),
        StructField("is_weekend", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        ("03/15/2025", None, None, None, None, None, None),
        ("2025-03-17", "2025", "1", "3", "march", "monday", "false"),
    ], schema=schema)

    df_actual = repair_calendar(df_in).select(
        "date_key", "calendar_date", "year_clean", "quarter_clean",
        "month_clean", "month_name_clean", "day_of_week_clean",
        "is_weekend_clean", "is_repaired"
    )

    exp_schema = StructType([
        StructField("date_key", IntegerType(), True),
        StructField("calendar_date", DateType(), True),
        StructField("year_clean", IntegerType(), True),
        StructField("quarter_clean", IntegerType(), True),
        StructField("month_clean", IntegerType(), True),
        StructField("month_name_clean", StringType(), True),
        StructField("day_of_week_clean", StringType(), True),
        StructField("is_weekend_clean", BooleanType(), True),
        StructField("is_repaired", BooleanType(), True),
    ])
    df_expected = spark.createDataFrame([
        (20250315, date(2025, 3, 15), 2025, 1, 3, "March", "Saturday", True, True),
        (20250317, date(2025, 3, 17), 2025, 1, 3, "March", "Monday", False, False),
    ], schema=exp_schema)

    assert_df_equality(df_actual, df_expected, ignore_nullable=True)


def test_repair_calendar_flags_invalid_date(spark):
    schema = StructType([
        StructField(c, StringType(), True)
        for c in ["date", "year", "quarter", "month", "month_name", "day_of_week", "is_weekend"]
    ])
    df_in = spark.createDataFrame([
        ("not-a-date", "2025", "1", "3", "March", "Monday", "false"),
        (None, None, None, None, None, None, None),
    ], schema=schema)

    rows = repair_calendar(df_in).collect()
    assert rows[0]["calendar_date"] is None
    assert rows[0]["_error_reasons"] == ["INVALID_CALENDAR_DATE"]
    assert rows[1]["_error_reasons"] == ["INVALID_CALENDAR_DATE"]


# --- 2. repair_stores (2 tests) ---
def test_repair_stores_parses_valid_dates_and_flags_padded_store_name(spark):
    cols = ["store_id", "region_id", "store_name", "first_opened_date", "last_remodel_date", "total_sqft", "grocery_sqft"]
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    df_in = spark.createDataFrame([
        (" 1 ", " 10 ", "  Maven Store 1  ", "1/5/2020", "2023-06-01", "20000", "15000"),
        ("2", "10", "Maven Store 2", "1/5/2020", "2023-06-01", "20000", "15000"),
    ], schema=schema)

    rows = repair_stores(df_in).collect()
    assert rows[0]["store_id_int"] == 1
    assert rows[0]["region_id_int"] == 10
    assert rows[0]["store_name_clean"] == "Maven Store 1"
    assert rows[0]["first_opened_dt"] == date(2020, 1, 5)
    assert rows[0]["last_remodel_dt"] == date(2023, 6, 1)
    assert rows[0]["total_sqft_int"] == 20000
    assert rows[0]["grocery_sqft_int"] == 15000
    assert rows[0]["is_repaired"] is True
    assert rows[0]["_error_reasons"] == []

    assert rows[1]["store_name_clean"] == "Maven Store 2"
    assert rows[1]["is_repaired"] is False
    assert rows[1]["_error_reasons"] == []


def test_repair_stores_flags_invalid_ids_and_sqft_violation(spark):
    cols = ["store_id", "region_id", "store_name", "first_opened_date", "last_remodel_date", "total_sqft", "grocery_sqft"]
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    df_in = spark.createDataFrame([
        ("2", "10", "Maven Store 2", "1/5/2020", "2023-06-01", "10000", "12000"),
        ("bad", "bad", None, "1/5/2020", "2023-06-01", "10000", "8000"),
    ], schema=schema)

    rows = repair_stores(df_in).collect()
    assert rows[0]["_error_reasons"] == ["GROCERY_EXCEEDS_TOTAL_SQFT"]
    assert rows[1]["is_repaired"] is False
    assert "INVALID_STORE_ID" in rows[1]["_error_reasons"]
    assert "INVALID_REGION_ID" in rows[1]["_error_reasons"]


# --- 3. repair_products (2 tests) ---
def test_repair_products_repairs_defaults_and_extracts_family_key(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2025, 3, 15, 10, 0)
    df_in = spark.createDataFrame([
        ('{"_id":"p1","product_id":10,"product_brand":" Acme ","product_name":"Organic Milk","sku":" S1 ","pricing":{"retail_price":4.50,"cost":2.00},"attributes":{},"updated_at":"2025-03-15T10:00:00Z"}', ts, "b1"),
    ], schema=schema)

    row = repair_products(df_in).first()
    assert row["product_brand"] == "Acme"
    assert row["currency"] == "USD"
    assert row["status"] == "ACTIVE"
    assert row["is_recyclable"] is False
    assert row["is_low_fat"] is False
    assert row["product_family_key"] == "milk"
    assert row["is_repaired"] is True
    assert row["_error_reasons"] == []


def test_repair_products_flags_bad_pricing_and_malformed_json(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2025, 3, 15, 10, 0)
    df_in = spark.createDataFrame([
        ('{"_id":"p2","product_id":11,"product_name":"Bad Item","pricing":{"retail_price":-5.00,"cost":-1.00},"updated_at":"2025-03-15T10:00:00Z"}', ts, "b1"),
        ('{"_id":"p3","product_id":12,"product_name":"Zero Margin","pricing":{"retail_price":5.00,"cost":5.00},"updated_at":"2025-03-15T10:00:00Z"}', ts, "b1"),
        ('{"_id":"p4", BROKEN_JSON', ts, "b1"),
    ], schema=schema)

    rows = repair_products(df_in).collect()
    assert "INVALID_RETAIL_PRICE_LE_ZERO" in rows[0]["_error_reasons"]
    assert "INVALID_NEGATIVE_COST" in rows[0]["_error_reasons"]
    assert "COST_GE_RETAIL_PRICE" in rows[0]["_error_reasons"]
    assert rows[1]["_error_reasons"] == ["COST_GE_RETAIL_PRICE"]
    assert "MALFORMED_JSON" in rows[2]["_error_reasons"]
    assert "NULL_PRODUCT_ID" in rows[2]["_error_reasons"]


# --- 4. build_clean_products (2 tests) ---
def test_build_clean_products_dedups_by_latest_updated_at(spark):
    prod_schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    raw_rows = [
        ('{"_id":"m1","product_id":501,"product_brand":"Acme","product_name":"Fresh Milk","sku":"S1","pricing":{"retail_price":4.50,"cost":2.00},"updated_at":"2025-03-01T10:00:00Z"}',
         datetime(2025, 3, 1, 10, 0), "b1"),
        ('{"_id":"m2","product_id":501,"product_brand":"Acme","product_name":"Fresh Milk","sku":"S1","pricing":{"retail_price":5.00,"cost":2.10},"updated_at":"2025-03-10T10:00:00Z"}',
         datetime(2025, 3, 10, 10, 0), "b2"),
    ]
    repaired_df = repair_products(spark.createDataFrame(raw_rows, schema=prod_schema))
    pfm_df = spark.createDataFrame([("milk", "Milk", "Dairy")], ["product_family_key", "product_family", "department"])

    clean_rows = build_clean_products(repaired_df, pfm_df).collect()
    assert len(clean_rows) == 1
    assert clean_rows[0]["retail_price"] == Decimal("5.00")
    assert clean_rows[0]["department"] == "Dairy"


def test_build_clean_products_defaults_unmapped_department_and_breaks_ties_by_ingest_ts(spark):
    prod_schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    raw_rows = [
        ('{"_id":"m3","product_id":502,"product_brand":"Acme","product_name":"Mystery Gadget","sku":"S2","pricing":{"retail_price":9.00,"cost":4.00},"updated_at":"2025-03-10T10:00:00Z"}',
         datetime(2025, 3, 10, 10, 0), "b1"),
        ('{"_id":"m4","product_id":502,"product_brand":"Acme","product_name":"Mystery Gadget","sku":"S2","pricing":{"retail_price":11.00,"cost":4.00},"updated_at":"2025-03-10T10:00:00Z"}',
         datetime(2025, 3, 10, 12, 0), "b2"),
    ]
    repaired_df = repair_products(spark.createDataFrame(raw_rows, schema=prod_schema))
    pfm_df = spark.createDataFrame([("milk", "Milk", "Dairy")], ["product_family_key", "product_family", "department"])

    clean_rows = build_clean_products(repaired_df, pfm_df).collect()
    assert len(clean_rows) == 1
    assert clean_rows[0]["retail_price"] == Decimal("11.00")
    assert clean_rows[0]["product_family"] == "Gadget"
    assert clean_rows[0]["department"] == "Other"