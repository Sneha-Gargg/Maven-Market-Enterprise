from datetime import datetime
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from transforms import repair_transactions, repair_inventory_audit, to_quarantine


# --- 16. repair_inventory_audit (2 tests) ---
def test_repair_inventory_audit_passes_valid_events(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2025, 3, 15, 10, 0)
    df_in = spark.createDataFrame([
        ('{"event_id":"INV-1","event_type":"RESTOCK","product_id":1,"store_id":2,"qty_delta":5,"event_time":"2025-03-15T10:00:00Z"}', ts, "b1"),
        ('{"event_id":"INV-2","event_type":"RESTOCK","product_id":1,"store_id":2,"qty_delta":-3,"event_time":"2025-03-15T10:05:00Z"}', ts, "b1"),
    ], schema=schema)

    rows = repair_inventory_audit(df_in).collect()
    assert rows[0]["event_id"] == "INV-1"
    assert rows[0]["_error_reasons"] == []
    assert rows[1]["qty_delta"] == -3
    assert rows[1]["_error_reasons"] == []


def test_repair_inventory_audit_flags_corrupt_json_zero_qty_and_missing_fields(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    ts = datetime(2025, 3, 15, 10, 0)
    df_in = spark.createDataFrame([
        ('{"event_id":"INV-9", BROKEN_JSON', ts, "b1"),
        ('{"event_id":"INV-10","product_id":1,"store_id":2,"qty_delta":0,"event_time":"2025-03-15T10:00:00Z"}', ts, "b1"),
        ('{"event_id":"INV-11","product_id":1,"qty_delta":5,"event_time":"bad-ts"}', ts, "b1"),
    ], schema=schema)

    rows = repair_inventory_audit(df_in).collect()
    assert "MALFORMED_JSON" in rows[0]["_error_reasons"]
    assert "INVALID_QTY_DELTA" in rows[1]["_error_reasons"]
    assert "MISSING_PRODUCT_OR_STORE_ID" in rows[2]["_error_reasons"]
    assert "INVALID_EVENT_TIME" in rows[2]["_error_reasons"]


# --- 17. to_quarantine (2 tests) ---
def test_to_quarantine_formats_csv_bad_rows_and_excludes_valid_rows(spark):
    cols = [
        "transaction_id", "transaction_date", "stock_date", "product_id",
        "customer_id", "store_id", "quantity", "payment_method", "channel", "promo_code", "_batch_id"
    ]
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    df_in = spark.createDataFrame([
        ("TXN-OK", "2025-03-15", "2025-03-10", "10", "1", "1", "2", "CASH", "POS", None, "b_99"),
        (None, "bad-date", "2025-03-10", "10", "1", "1", "2", "CASH", "POS", None, "b_99"),
    ], schema=schema)

    df_q = to_quarantine(repair_transactions(df_in), "bronze.csv_transactions", "transaction_id")
    rows = df_q.collect()

    assert len(rows) == 1
    assert rows[0]["source_table"] == "bronze.csv_transactions"
    assert rows[0]["record_key"] == "NULL_KEY"
    assert "NULL_TRANSACTION_ID" in rows[0]["error_reason"]
    assert "INVALID_TRANSACTION_DATE" in rows[0]["error_reason"]
    assert rows[0]["_batch_id"] == "b_99"


def test_to_quarantine_preserves_raw_payload_and_handles_empty_dataframe(spark):
    schema = StructType([
        StructField("raw_payload", StringType(), True),
        StructField("_ingest_ts", TimestampType(), True),
        StructField("_batch_id", StringType(), True),
    ])
    bad_inv = spark.createDataFrame([
        ('{"event_id":"INV-10","product_id":1,"store_id":2,"qty_delta":0,"event_time":"2025-03-15T10:00:00Z"}',
         datetime(2025, 3, 15, 10, 0), "b1"),
    ], schema=schema)
    q_row = to_quarantine(
        repair_inventory_audit(bad_inv), "bronze.kafka_inventory_events", "event_id", raw_col="raw_payload"
    ).first()
    assert q_row["record_key"] == "INV-10"
    assert '"INV-10"' in q_row["raw_payload"]

    empty_df = spark.createDataFrame([], schema=schema)
    assert to_quarantine(
        repair_inventory_audit(empty_df), "bronze.kafka_inventory_events", "event_id", raw_col="raw_payload"
    ).count() == 0