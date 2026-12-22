"""
Explicit versioned JSON schemas for Silver production parsing (Req 126).

Production DLT jobs always parse with these explicit DDL contracts.
Use `discover_json_schema()` only during development or schema-drift checks.
"""
from pyspark.sql import SparkSession, functions as F

SCHEMA_VERSION = "v1.0.0"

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

SCHEMA_REGISTRY = {
    "version": SCHEMA_VERSION,
    "mongo_customers": CUSTOMER_JSON_SCHEMA,
    "mongo_products": PRODUCT_JSON_SCHEMA,
    "kafka_online_orders": KAFKA_ORDER_DDL,
    "json_order_amendments": AMENDMENT_ORDER_DDL,
    "kafka_inventory_events": INV_JSON_SCHEMA,
}


def discover_json_schema(spark: SparkSession, sample_json: str) -> str:
    """Dev-time schema discovery helper using Spark schema_of_json (Req 126)."""
    return (
        spark.range(1)
        .select(F.schema_of_json(F.lit(sample_json)).alias("inferred_schema"))
        .first()["inferred_schema"]
    )