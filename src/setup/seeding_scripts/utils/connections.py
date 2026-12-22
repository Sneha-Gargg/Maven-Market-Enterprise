import math
from urllib.parse import quote_plus


def _is_missing(val) -> bool:
    if val is None:
        return True
    if isinstance(val, float) and math.isnan(val):
        return True
    return str(val).strip() == ""


def clean_str(val, default="Unknown"):
    if _is_missing(val):
        return default
    return str(val).strip()


def clean_int(val, default=0):
    if _is_missing(val):
        return default
    try:
        return int(float(val))
    except (ValueError, TypeError):
        return default


def clean_float(val, default=0.0):
    if _is_missing(val):
        return default
    try:
        return round(float(val), 2)
    except (ValueError, TypeError):
        return default


def get_mongo_client(dbutils, secret_scope: str, secret_key: str = "mongodb-connectionstring"):
    from pymongo import MongoClient

    raw_uri = dbutils.secrets.get(scope=secret_scope, key=secret_key)
    prefix, rest = raw_uri.split("://", 1)
    creds, host_part = rest.rsplit("@", 1)
    username, password = creds.split(":", 1)
    encoded_uri = f"{prefix}://{quote_plus(username)}:{quote_plus(password)}@{host_part}"
    return MongoClient(encoded_uri)


def get_mongo_db(
    dbutils,
    secret_scope: str,
    db_name: str = "maven_market",
    secret_key: str = "mongodb-connectionstring",
):
    return get_mongo_client(dbutils, secret_scope, secret_key)[db_name]


def get_kafka_producer(
    dbutils,
    secret_scope: str,
    client_id: str = "maven-lakehouse-producer",
):
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": dbutils.secrets.get(scope=secret_scope, key="kafka-bootstrap"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms":   "PLAIN",
        "sasl.username":     dbutils.secrets.get(scope=secret_scope, key="kafka-api-key"),
        "sasl.password":     dbutils.secrets.get(scope=secret_scope, key="kafka-api-secret"),
        "client.id":         client_id,
        "acks":              "all",
    })


def get_kafka_jaas_config(dbutils, secret_scope: str):
    bootstrap_servers = dbutils.secrets.get(scope=secret_scope, key="kafka-bootstrap")
    kafka_api_key     = dbutils.secrets.get(scope=secret_scope, key="kafka-api-key")
    kafka_api_secret  = dbutils.secrets.get(scope=secret_scope, key="kafka-api-secret")

    jaas_config = (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="{kafka_api_key}" password="{kafka_api_secret}";'
    )
    return bootstrap_servers, jaas_config