from datetime import date, datetime
from decimal import Decimal
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from transforms import (
    repair_product_family_map,
    repair_regions,
    repair_promotions,
    parse_customers_stream,
    repair_customers_audit,
    repair_returns,
)


# --- 5. repair_product_family_map (2 tests) ---
def test_repair_product_family_map_trims_whitespace_and_marks_repaired(spark):
    schema = StructType([
        StructField("product_family", StringType(), True),
        StructField("department", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        ("  Dairy  ", " Fresh "),
        ("Produce", "Fresh"),
    ], schema=schema)

    rows = repair_product_family_map(df_in).collect()
    assert rows[0]["pf_clean"] == "Dairy"
    assert rows[0]["dept_clean"] == "Fresh"
    assert rows[0]["is_repaired"] is True
    assert rows[0]["_error_reasons"] == []

    assert rows[1]["is_repaired"] is False
    assert rows[1]["_error_reasons"] == []


def test_repair_product_family_map_flags_null_and_empty_values(spark):
    schema = StructType([
        StructField("product_family", StringType(), True),
        StructField("department", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        ("   ", None),
        (None, ""),
    ], schema=schema)

    rows = repair_product_family_map(df_in).collect()
    assert "NULL_PRODUCT_FAMILY" in rows[0]["_error_reasons"]
    assert "NULL_DEPARTMENT" in rows[0]["_error_reasons"]
    assert "NULL_PRODUCT_FAMILY" in rows[1]["_error_reasons"]
    assert "NULL_DEPARTMENT" in rows[1]["_error_reasons"]


# --- 6. repair_regions (2 tests) ---
def test_repair_regions_trims_and_casts_valid_rows(spark):
    schema = StructType([
        StructField("region_id", StringType(), True),
        StructField("sales_district", StringType(), True),
        StructField("sales_region", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        (" 10 ", " North ", "West"),
        ("20", "South", "East"),
    ], schema=schema)

    rows = repair_regions(df_in).collect()
    assert rows[0]["region_id_int"] == 10
    assert rows[0]["district_clean"] == "North"
    assert rows[0]["is_repaired"] is True
    assert rows[0]["_error_reasons"] == []

    assert rows[1]["region_id_int"] == 20
    assert rows[1]["is_repaired"] is False
    assert rows[1]["_error_reasons"] == []


def test_repair_regions_flags_invalid_id_and_blank_region(spark):
    schema = StructType([
        StructField("region_id", StringType(), True),
        StructField("sales_district", StringType(), True),
        StructField("sales_region", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        ("bad_id", "South", ""),
        (None, "North", None),
    ], schema=schema)

    rows = repair_regions(df_in).collect()
    assert "INVALID_REGION_ID" in rows[0]["_error_reasons"]
    assert "NULL_SALES_REGION" in rows[0]["_error_reasons"]
    assert "INVALID_REGION_ID" in rows[1]["_error_reasons"]
    assert "NULL_SALES_REGION" in rows[1]["_error_reasons"]


# --- 7. repair_promotions (2 tests) ---
def test_repair_promotions_normalizes_case_and_casts_decimal(spark):
    schema = StructType([
        StructField("promo_code", StringType(), True),
        StructField("promo_name", StringType(), True),
        StructField("discount_type", StringType(), True),
        StructField("discount_value", StringType(), True),
        StructField("start_date", StringType(), True),
        StructField("end_date", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        (" save10 ", " Save 10 ", " percent ", "10.50", "2025-01-01", "2025-01-31"),
        ("FLAT5", "Flat 5", "FLAT", "5.00", "2025-02-01", "2025-02-28"),
    ], schema=schema)

    rows = {r["promo_code_clean"]: r for r in repair_promotions(df_in).collect()}
    assert rows["SAVE10"]["discount_type_clean"] == "PERCENT"
    assert rows["SAVE10"]["discount_val_dec"] == Decimal("10.50")
    assert rows["SAVE10"]["is_repaired"] is True
    assert rows["SAVE10"]["_error_reasons"] == []

    assert rows["FLAT5"]["is_repaired"] is False
    assert rows["FLAT5"]["_error_reasons"] == []


def test_repair_promotions_flags_negative_discount_and_invalid_date_range(spark):
    schema = StructType([
        StructField("promo_code", StringType(), True),
        StructField("promo_name", StringType(), True),
        StructField("discount_type", StringType(), True),
        StructField("discount_value", StringType(), True),
        StructField("start_date", StringType(), True),
        StructField("end_date", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        ("BAD", "Bad Promo", "FLAT", "-5.00", "2025-02-10", "2025-02-01"),
        (None, "Null Promo", "PERCENT", "not_a_num", "bad-date", "2025-02-01"),
    ], schema=schema)

    rows = repair_promotions(df_in).collect()
    assert "INVALID_DISCOUNT_VALUE" in rows[0]["_error_reasons"]
    assert "INVALID_PROMO_DATE_RANGE" in rows[0]["_error_reasons"]
    assert "NULL_PROMO_CODE" in rows[1]["_error_reasons"]
    assert "INVALID_DISCOUNT_VALUE" in rows[1]["_error_reasons"]
    assert "INVALID_PROMO_DATE_RANGE" in rows[1]["_error_reasons"]


# --- 8. parse_customers_stream (2 tests) ---
def test_parse_customers_stream_repairs_defaults_and_blank_email(spark):
    stream_schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    payload = (
        '{"_id":"c1","customer_id":101,"first_name":" Jane ","last_name":" Doe ",'
        '"email":"   ","phone":"555","birthdate":"01/15/1990","acct_open_date":"2022-05-01",'
        '"loyalty":{},"address":{"city":"Pune"},"demographics":{},'
        '"updated_at":"2025-03-15T10:00:00Z"}'
    )
    df_in = spark.createDataFrame([(payload, datetime(2025, 3, 15, 10, 5), "b1")], schema=stream_schema)

    row = parse_customers_stream(df_in).first()
    assert row["customer_id"] == 101
    assert row["first_name"] == "Jane"
    assert row["email"] is None
    assert row["birthdate"] == date(1990, 1, 15)
    assert row["acct_open_date"] == date(2022, 5, 1)
    assert row["loyalty_tier"] == "Normal"
    assert row["loyalty_points"] == 0
    assert row["gender"] == "UNKNOWN"
    assert row["is_homeowner"] is False
    assert row["is_repaired"] is True


def test_parse_customers_stream_preserves_valid_values_null_email_and_corrupt_json(spark):
    stream_schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2025, 3, 15, 10, 5)
    clean_payload = (
        '{"_id":"c2","customer_id":102,"first_name":"Alex","last_name":"Roy",'
        '"email":"ALEX@EXAMPLE.COM","phone":"555","birthdate":"1988-11-20","acct_open_date":"5/1/2021",'
        '"loyalty":{"tier":"Gold","points":250},"address":{"city":"Mumbai"},'
        '"demographics":{"gender":"F","marital_status":"M","homeowner":true,"total_children":2},'
        '"updated_at":"2025-03-15T10:00:00Z"}'
    )
    null_email_payload = (
        '{"_id":"c4","customer_id":104,"first_name":"Sam","last_name":"Lee",'
        '"email":null,"phone":"555","birthdate":"1990-01-01","acct_open_date":"2021-05-01",'
        '"loyalty":{"tier":"Silver","points":50},"address":{"city":"Seattle"},'
        '"demographics":{"gender":"M","marital_status":"S","homeowner":false,"total_children":0},'
        '"updated_at":"2025-03-15T10:00:00Z"}'
    )
    df_in = spark.createDataFrame([
        (clean_payload, ts, "b1"),
        (null_email_payload, ts, "b1"),
        ('{"customer_id": 103, BROKEN', ts, "b1"),
    ], schema=stream_schema)

    rows = parse_customers_stream(df_in).collect()
    assert rows[0]["email"] == "alex@example.com"
    assert rows[0]["loyalty_tier"] == "Gold"
    assert rows[0]["loyalty_points"] == 250
    assert rows[0]["gender"] == "F"
    assert rows[0]["is_homeowner"] is True
    assert rows[0]["is_repaired"] is False
    assert rows[0]["_corrupt"] is None

    assert rows[1]["email"] is None
    assert rows[1]["is_repaired"] is False

    assert rows[2]["_corrupt"] is not None


# --- 9. repair_customers_audit (2 tests) ---
def test_repair_customers_audit_passes_valid_payload(spark):
    audit_schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    df_audit = spark.createDataFrame([
        ('{"customer_id": 303, "updated_at": "2025-03-15T10:00:00Z"}', "b1"),
    ], schema=audit_schema)

    row = repair_customers_audit(df_audit).first()
    assert row["customer_id"] == 303
    assert row["_error_reasons"] == []


def test_repair_customers_audit_flags_malformed_json_and_missing_keys(spark):
    audit_schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    df_audit = spark.createDataFrame([
        ('{"customer_id": 1, "email": "jane@example.com", BROKEN', "b1"),
        ('{"customer_id": 202, "first_name": "Jane", "phone": "555-1234"}', "b1"),
        ('{"updated_at": "2025-03-15T10:00:00Z"}', "b1"),
    ], schema=audit_schema)

    rows = repair_customers_audit(df_audit).collect()
    assert "MALFORMED_JSON" in rows[0]["_error_reasons"]
    assert "jane@example.com" not in rows[0]["raw_payload"]
    assert rows[1]["_error_reasons"] == ["NULL_UPDATED_AT"]
    assert "Jane" not in rows[1]["raw_payload"]
    assert "555-1234" not in rows[1]["raw_payload"]
    assert rows[2]["_error_reasons"] == ["NULL_CUSTOMER_ID"]


# --- 10. repair_returns (2 tests) ---
def test_repair_returns_parses_dates_and_normalizes_reason(spark):
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("return_date", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("return_reason", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        (" TXN-9 ", "03/20/2025", " 10 ", " 2 ", " 1 ", " damaged "),
        ("TXN-11", "2025-03-21", "11", "3", "2", "DEFECT"),
    ], schema=schema)

    rows = {r["txn_id_clean"]: r for r in repair_returns(df_in).collect()}
    assert rows["TXN-9"]["return_dt"] == date(2025, 3, 20)
    assert rows["TXN-9"]["reason_clean"] == "DAMAGED"
    assert rows["TXN-9"]["is_repaired"] is True
    assert rows["TXN-9"]["_error_reasons"] == []

    assert rows["TXN-11"]["return_dt"] == date(2025, 3, 21)
    assert rows["TXN-11"]["is_repaired"] is False
    assert rows["TXN-11"]["_error_reasons"] == []


def test_repair_returns_flags_invalid_date_missing_keys_and_non_positive_qty(spark):
    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("return_date", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("return_reason", StringType(), True),
    ])
    df_in = spark.createDataFrame([
        (None, "bad-date", "bad", None, "0", "DEFECT"),
    ], schema=schema)

    reasons = repair_returns(df_in).first()["_error_reasons"]
    assert "NULL_TRANSACTION_ID" in reasons
    assert "INVALID_RETURN_DATE" in reasons
    assert "NULL_PRODUCT_ID" in reasons
    assert "NULL_STORE_ID" in reasons
    assert "INVALID_RETURN_QTY" in reasons