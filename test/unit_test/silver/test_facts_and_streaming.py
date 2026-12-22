from datetime import date, datetime
from decimal import Decimal
from pyspark.sql import functions as F
from schemas_v1 import SCHEMA_VERSION, discover_json_schema
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DecimalType, TimestampType, ArrayType, BooleanType
)
from transforms import (
    repair_transactions,
    repair_unified_orders,
    build_order_headers,
    build_order_lines,
    build_order_promos,
)


def _orders_schema():
    item_struct = StructType([
        StructField("product_id", StringType(), True),
        StructField("qty", IntegerType(), True),
        StructField("unit_price", DecimalType(12, 2), True),
    ])
    return StructType([
        StructField("order_id", StringType(), True),
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_region", StringType(), True),
        StructField("store_id", IntegerType(), True),
        StructField("channel", StringType(), True),
        StructField("payment_method", StringType(), True),
        StructField("shipping_method", StringType(), True),
        StructField("shipping_city", StringType(), True),
        StructField("shipping_state", StringType(), True),
        StructField("shipping_country", StringType(), True),
        StructField("promotion_groups", ArrayType(ArrayType(StringType())), True),
        StructField("items", ArrayType(item_struct), True),
        StructField("event_ts", TimestampType(), True),
        StructField("is_late", BooleanType(), True),
        StructField("is_repaired", BooleanType(), True),
        StructField("_source_feed", StringType(), True),
        StructField("_silver_processed_ts", TimestampType(), True),
    ])


def _sample_latest_orders_df(spark):
    ts = datetime(2025, 3, 15, 12, 5)
    return spark.createDataFrame([
        (
            "O1001", "E2", "order_amended", "C1", "West", 1, "WEB", "CARD",
            "EXPRESS", "Seattle", "WA", "USA",
            [[" save10 ", "VIP20"], ["SAVE10", "", None]],
            [("10", 2, Decimal("25.00")), ("11", 1, Decimal("50.00"))],
            ts, False, False, "json_order_amendments", ts,
        )
    ], schema=_orders_schema())


# --- 11. repair_transactions (2 tests) ---
def test_repair_transactions_repairs_dates_casts_and_null_promo(spark):
    cols = [
        "transaction_id", "transaction_date", "stock_date", "product_id",
        "customer_id", "store_id", "quantity", "payment_method", "channel", "promo_code"
    ]
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    df_in = spark.createDataFrame([
        (" TXN-1 ", "3/5/2025", "2025-03-01", " 10 ", " 99 ", " 2 ", " 4 ", " cash ", " pos ", "none"),
        ("TXN-2", "2025-03-16", "03/12/2025", "11", "100", "3", "2", "CARD", "WEB", "SAVE10"),
    ], schema=schema)

    rows = {r["txn_id_clean"]: r for r in repair_transactions(df_in).collect()}
    assert rows["TXN-1"]["txn_dt"] == date(2025, 3, 5)
    assert rows["TXN-1"]["quantity_int"] == 4
    assert rows["TXN-1"]["promo_code_clean"] is None
    assert rows["TXN-1"]["is_repaired"] is True
    assert rows["TXN-1"]["_error_reasons"] == []

    assert rows["TXN-2"]["promo_code_clean"] == "SAVE10"
    assert rows["TXN-2"]["is_repaired"] is False
    assert rows["TXN-2"]["_error_reasons"] == []


def test_repair_transactions_flags_null_customer_and_non_positive_qty(spark):
    cols = [
        "transaction_id", "transaction_date", "stock_date", "product_id",
        "customer_id", "store_id", "quantity", "payment_method", "channel", "promo_code"
    ]
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    df_in = spark.createDataFrame([
        (None, "bad-date", "2025-03-10", "10", "null", "2", "-3", "CARD", "POS", "SAVE10"),
    ], schema=schema)

    reasons = repair_transactions(df_in).first()["_error_reasons"]
    assert "NULL_TRANSACTION_ID" in reasons
    assert "INVALID_TRANSACTION_DATE" in reasons
    assert "NULL_CUSTOMER_ID" in reasons
    assert "INVALID_QUANTITY_LE_ZERO" in reasons


# --- 12. repair_unified_orders (3 tests) ---
def test_repair_unified_orders_unions_and_normalizes_kafka_and_amendments(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    kafka_df = spark.createDataFrame([
        ('{"event_id":"E1","event_type":"order_placed","order_id":"O1001","customer_id":"C1","store_id":1,"payment":{"method":"card"},"shipping":{"method":"express","city":" Seattle ","state":"WA","country":"USA"},"promo_code":"save10","items":[{"product_id":"10","qty":2,"unit_price":25.00}],"event_time":"2025-03-15T12:00:00Z"}',
         datetime(2025, 3, 15, 12, 1), "b1")
    ], schema=schema)
    amend_df = spark.createDataFrame([
        ('{"event_id":"E2","event_type":"order_amended","order_id":"O1001","customer":{"id":"C1","region":"West"},"payment":{"method":"card"},"promotion_groups":[["SAVE10","VIP20"]],"items":[{"product_id":"10","qty":2,"unit_price":25.00}],"event_time":"2025-03-15T12:05:00Z"}',
         datetime(2025, 3, 15, 12, 6), "b1")
    ], schema=schema)

    rows = {r["event_id"]: r for r in repair_unified_orders(kafka_df, amend_df).collect()}
    assert rows["E1"]["event_type"] == "order_created"
    assert rows["E1"]["channel"] == "UNKNOWN"
    assert rows["E1"]["shipping_method"] == "EXPRESS"
    assert rows["E1"]["shipping_city"] == "Seattle"
    assert rows["E1"]["promotion_groups"] == [["SAVE10"]]
    assert rows["E1"]["is_repaired"] is True
    assert rows["E1"]["_error_reasons"] == []

    assert rows["E2"]["customer_region"] == "West"
    assert rows["E2"]["channel"] == "UNKNOWN"
    assert rows["E2"]["is_repaired"] is True
    assert rows["E2"]["_error_reasons"] == []


def test_repair_unified_orders_allows_cancelled_orders_without_items(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2025, 3, 15, 12, 1)
    kafka_df = spark.createDataFrame([
        ('{"event_id":"E_CANCEL","event_type":"order_cancelled","order_id":"O999","customer_id":"C1","event_time":"2025-03-15T12:00:00Z"}', ts, "b1"),
    ], schema=schema)
    empty_amend = spark.createDataFrame([], schema=schema)

    row = repair_unified_orders(kafka_df, empty_amend).first()
    assert row["event_type"] == "order_cancelled"
    assert row["_error_reasons"] == []


def test_repair_unified_orders_flags_blank_order_id_bad_items_and_corrupt_json(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2025, 3, 15, 12, 1)
    kafka_df = spark.createDataFrame([
        ('{"event_id":"E_BAD","event_type":"order_placed","order_id":"   ","items":[{"product_id":"10","qty":0,"unit_price":-5.00}],"event_time":"2025-03-15T12:00:00Z"}', ts, "b1"),
        ('{"event_id":"E_EMPTY","event_type":"order_created","order_id":"O2","items":[],"event_time":"2025-03-15T12:00:00Z"}', ts, "b1"),
    ], schema=schema)
    amend_df = spark.createDataFrame([
        ('{"event_id":"E_CORRUPT", BROKEN_JSON', ts, "b1"),
    ], schema=schema)

    rows = repair_unified_orders(kafka_df, amend_df).collect()
    assert "MISSING_ORDER_ID" in rows[0]["_error_reasons"]
    assert "INVALID_ITEM_QTY_OR_PRICE" in rows[0]["_error_reasons"]
    assert "EMPTY_OR_NULL_ITEMS" in rows[1]["_error_reasons"]
    assert "MALFORMED_JSON" in rows[2]["_error_reasons"]


# --- 13. build_order_headers (2 tests) ---
def test_build_order_headers_calculates_gross_and_total_qty(spark):
    headers = build_order_headers(_sample_latest_orders_df(spark)).collect()
    assert len(headers) == 1
    assert headers[0]["order_id"] == "O1001"
    assert headers[0]["shipping_method"] == "EXPRESS"
    assert headers[0]["total_qty"] == 3
    assert headers[0]["gross_order_value"] == Decimal("100.00")


def test_build_order_headers_aggregates_multiple_and_cancelled_orders(spark):
    ts = datetime(2025, 3, 15, 12, 5)
    df_in = spark.createDataFrame([
        ("O1", "E1", "order_created", "C1", "East", 1, "WEB", "CARD", "STANDARD", "Boston", "MA", "USA", [], [("1", 3, Decimal("10.25"))], ts, False, False, "kafka_online_orders", ts),
        ("O2", "E2", "order_cancelled", "C2", "West", 2, "APP", "UPI", None, None, None, None, [], None, ts, True, False, "kafka_online_orders", ts),
    ], schema=_orders_schema())

    rows = {r["order_id"]: r for r in build_order_headers(df_in).collect()}
    assert rows["O1"]["total_qty"] == 3
    assert rows["O1"]["gross_order_value"] == Decimal("30.75")
    assert rows["O2"]["total_qty"] == 0
    assert rows["O2"]["gross_order_value"] == Decimal("0.00")


# --- 14. build_order_lines (2 tests) ---
def test_build_order_lines_explodes_items_with_1_based_line_numbers(spark):
    lines = sorted(
        build_order_lines(_sample_latest_orders_df(spark)).collect(),
        key=lambda r: r["line_no"]
    )
    assert len(lines) == 2
    assert lines[0]["line_no"] == 1
    assert lines[0]["product_id"] == "10"
    assert lines[0]["line_gross"] == Decimal("50.00")
    assert lines[1]["line_no"] == 2
    assert lines[1]["product_id"] == "11"
    assert lines[1]["line_gross"] == Decimal("50.00")


def test_build_order_lines_excludes_cancelled_and_preserves_empty_active_orders(spark):
    ts = datetime(2025, 3, 15, 12, 5)
    df_in = spark.createDataFrame([
        ("O_EMPTY", "E9", "order_created", "C1", "West", 1, "WEB", "CARD", None, None, None, None, [], [], ts, False, False, "kafka_online_orders", ts),
        ("O_CANCEL", "E10", "order_cancelled", "C1", "West", 1, "WEB", "CARD", None, None, None, None, [], None, ts, False, False, "kafka_online_orders", ts),
    ], schema=_orders_schema())

    lines = build_order_lines(df_in).collect()
    assert len(lines) == 1
    assert lines[0]["order_id"] == "O_EMPTY"
    assert lines[0]["line_no"] is None


# --- 15. build_order_promos (2 tests) ---
def test_build_order_promos_flattens_normalizes_and_dedups(spark):
    promos = build_order_promos(_sample_latest_orders_df(spark)).collect()
    assert {r["promo_code"] for r in promos} == {"SAVE10", "VIP20"}
    assert len(promos) == 2


def test_build_order_promos_excludes_cancelled_and_empty_promo_orders(spark):
    ts = datetime(2025, 3, 15, 12, 5)
    df_in = spark.createDataFrame([
        ("O_NOPROMO", "E5", "order_created", "C1", "West", 1, "WEB", "CARD", None, None, None, None, [[], ["  ", None]], [("1", 1, Decimal("10.00"))], ts, False, False, "kafka_online_orders", ts),
        ("O_CANCEL", "E6", "order_cancelled", "C1", "West", 1, "WEB", "CARD", None, None, None, None, [["SAVE10"]], None, ts, False, False, "kafka_online_orders", ts),
    ], schema=_orders_schema())

    assert build_order_promos(df_in).count() == 0

def test_repair_unified_orders_flags_missing_product_id_and_missing_event_type(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2026, 12, 14, 10, 30)
    kafka_df = spark.createDataFrame([
        ('{"event_id":"E2001","event_type":"order_created","order_id":"O2001","items":[{"qty":2,"unit_price":100}],"event_time":"2026-12-14T10:30:00Z"}', ts, "b1"),
        ('{"event_id":"E2002","order_id":"O2002","items":[{"product_id":"P10","qty":1,"unit_price":50}],"event_time":"2026-12-14T10:30:00Z"}', ts, "b1"),
    ], schema=schema)
    empty_amend = spark.createDataFrame([], schema=schema)

    rows = {r["event_id"]: r[" _error_reasons".strip()] for r in repair_unified_orders(kafka_df, empty_amend).collect()}
    assert "MISSING_ITEM_PRODUCT_ID" in rows["E2001"]
    assert "MISSING_EVENT_TYPE" in rows["E2002"]


def test_build_order_headers_zeroes_cancelled_order_even_when_items_present(spark):
    ts = datetime(2026, 12, 14, 10, 35)
    df_in = spark.createDataFrame([
        ("O3001", "E3001", "order_cancelled", "C1", "Asia", 1, "WEB", "UPI", None, None, None, None,
         [["WELCOME10"]], [("P10", 2, Decimal("120.00")), ("P20", 1, Decimal("80.00"))],
         ts, False, False, "json_order_amendments", ts),
    ], schema=_orders_schema())

    hdr = build_order_headers(df_in).first()
    assert hdr["total_qty"] == 0
    assert hdr["gross_order_value"] == Decimal("0.00")
    assert build_order_lines(df_in).count() == 0
    assert build_order_promos(df_in).count() == 0

def test_e1001_o1001_nested_json_grains_and_gross_320(spark):
    """End-to-end check on E1001/O1001: 1 header / 2 lines / 3 promos and gross = 320.00 (no double-counting)."""
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2026, 11, 25, 6, 1)
    e1001_payload = (
        '{"event_id":"E1001","event_type":"order_created","order_id":"O1001","store_id":1,'
        '"customer":{"id":"101","region":"Asia"},'
        '"shipping":{"method":"EXPRESS","city":"Seattle","state":"WA","postal_code":"98101","country":"USA"},'
        '"items":[{"product_id":"1","qty":2,"unit_price":120.0},{"product_id":"2","qty":1,"unit_price":80.0}],'
        '"promotion_groups":[["WELCOME10"],["FESTIVE","LOYALTY"]],'
        '"payment":{"method":"UPI"},"event_time":"2026-11-25T06:00:00Z"}'
    )

    kafka_df = spark.createDataFrame([(e1001_payload, ts, "b_e1001")], schema=schema)
    empty_amend = spark.createDataFrame([], schema=schema)

    latest_df = (
        repair_unified_orders(kafka_df, empty_amend)
        .filter(F.size("_error_reasons") == 0)
        .withColumn("is_late", F.lit(False))
        .withColumn("_silver_processed_ts", F.current_timestamp())
    )

    headers = build_order_headers(latest_df).collect()
    lines_df = build_order_lines(latest_df)
    lines = lines_df.collect()
    promos = build_order_promos(latest_df).collect()

    # 1 / 2 / 3 grain assertions
    assert len(headers) == 1
    assert len(lines) == 2
    assert len(promos) == 3
    assert {r["promo_code"] for r in promos} == {"WELCOME10", "FESTIVE", "LOYALTY"}

    # Gross value = 320.00 assertion on both header and exploded lines (proves no double-counting)
    assert headers[0]["total_qty"] == 3
    assert headers[0]["gross_order_value"] == Decimal("320.00")
    lines_gross_sum = lines_df.agg(F.sum("line_gross")).first()[0]
    assert lines_gross_sum == Decimal("320.00")


def test_versioned_schema_and_discover_json_schema(spark):
    """Confirms versioned explicit schema file exists and schema_of_json helper infers nested types."""
    assert SCHEMA_VERSION == "v1.0.0"
    sample = '{"order_id":"O1001","items":[{"product_id":"1","qty":2,"unit_price":120.0}]}'
    inferred = discover_json_schema(spark, sample)
    assert "STRUCT<" in inferred
    assert "ARRAY<STRUCT<" in inferred