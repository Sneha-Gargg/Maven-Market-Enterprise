import math
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# Allow importing env/seeding_scripts/utils/connections.py from repo root
SEEDING_DIR = Path(__file__).resolve().parents[2] / "env" / "seeding_scripts"
if str(SEEDING_DIR) not in sys.path:
    sys.path.insert(0, str(SEEDING_DIR))

from utils.connections import (  # noqa: E402
    clean_float,
    clean_int,
    clean_str,
    get_kafka_jaas_config,
    get_kafka_producer,
    get_mongo_client,
    get_mongo_db,
)


class FakeDbutils:
    def __init__(self, secrets_map: dict):
        self.secrets = MagicMock()
        self.secrets.get.side_effect = lambda scope, key: secrets_map[(scope, key)]


# =========================================================
# 1. Data-Cleaning Helper Tests
# =========================================================
@pytest.mark.parametrize(
    "raw, default, expected",
    [
        ("  Seattle  ", "Unknown", "Seattle"),
        ("", "Unknown", "Unknown"),
        ("   ", "Unknown", "Unknown"),
        (None, "Unknown", "Unknown"),
        (float("nan"), "Fallback", "Fallback"),
        (12345, "Unknown", "12345"),
    ],
)
def test_clean_str(raw, default, expected):
    assert clean_str(raw, default=default) == expected


@pytest.mark.parametrize(
    "raw, default, expected",
    [
        ("42", 0, 42),
        ("42.9", 0, 42),
        (7, 0, 7),
        (None, -1, -1),
        ("", 5, 5),
        (float("nan"), 3, 3),
        ("not_a_number", 9, 9),
    ],
)
def test_clean_int(raw, default, expected):
    assert clean_int(raw, default=default) == expected


@pytest.mark.parametrize(
    "raw, default, expected",
    [
        ("12.345", 0.0, 12.35),
        ("9.1", 0.0, 9.1),
        (4, 0.0, 4.0),
        (None, 1.5, 1.5),
        ("   ", 2.0, 2.0),
        (float("nan"), 9.99, 9.99),
        ("bad_float", 0.0, 0.0),
    ],
)
def test_clean_float(raw, default, expected):
    assert clean_float(raw, default=default) == expected


def test_clean_float_never_returns_nan():
    result = clean_float(float("nan"), default=0.0)
    assert not math.isnan(result)


# =========================================================
# 2. MongoDB Connection & Password URL-Encoding Tests
# =========================================================
def test_get_mongo_client_url_encodes_special_chars(monkeypatch):
    captured = {}

    class DummyMongoClient:
        def __init__(self, uri):
            captured["uri"] = uri

        def __getitem__(self, name):
            return {"db_name": name, "uri": captured["uri"]}

    fake_pymongo = types.SimpleNamespace(MongoClient=DummyMongoClient)
    monkeypatch.setitem(sys.modules, "pymongo", fake_pymongo)

    fake_dbutils = FakeDbutils(
        {
            (
                "kv-pysparksurvivors",
                "mongodb-connectionstring",
            ): "mongodb+srv://admin@user:p@ss:w#rd/1@cluster0.mongodb.net/?retryWrites=true"
        }
    )

    client = get_mongo_client(fake_dbutils, "kv-pysparksurvivors")
    assert isinstance(client, DummyMongoClient)
    assert (
        captured["uri"]
        == "mongodb+srv://admin%40user:p%40ss%3Aw%23rd%2F1@cluster0.mongodb.net/?retryWrites=true"
    )

    db = get_mongo_db(fake_dbutils, "kv-pysparksurvivors", db_name="maven_market")
    assert db["db_name"] == "maven_market"


# =========================================================
# 3. Kafka Producer & Spark JAAS Configuration Tests
# =========================================================
def test_get_kafka_jaas_config():
    fake_dbutils = FakeDbutils(
        {
            ("kv-pysparksurvivors", "kafka-bootstrap"): "pkc-123.eastus.azure.confluent.cloud:9092",
            ("kv-pysparksurvivors", "kafka-api-key"): "APIKEY123",
            ("kv-pysparksurvivors", "kafka-api-secret"): "APISECRET456",
        }
    )

    bootstrap, jaas = get_kafka_jaas_config(fake_dbutils, "kv-pysparksurvivors")
    assert bootstrap == "pkc-123.eastus.azure.confluent.cloud:9092"
    assert 'username="APIKEY123"' in jaas
    assert 'password="APISECRET456"' in jaas
    assert "PlainLoginModule required" in jaas


def test_get_kafka_producer_builds_expected_config(monkeypatch):
    captured = {}

    class DummyProducer:
        def __init__(self, conf):
            captured["conf"] = conf

    fake_confluent = types.SimpleNamespace(Producer=DummyProducer)
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_confluent)

    fake_dbutils = FakeDbutils(
        {
            ("kv-pysparksurvivors", "kafka-bootstrap"): "pkc-123.eastus.azure.confluent.cloud:9092",
            ("kv-pysparksurvivors", "kafka-api-key"): "APIKEY123",
            ("kv-pysparksurvivors", "kafka-api-secret"): "APISECRET456",
        }
    )

    producer = get_kafka_producer(
        fake_dbutils,
        secret_scope="kv-pysparksurvivors",
        client_id="test-client",
    )
    assert isinstance(producer, DummyProducer)
    assert captured["conf"] == {
        "bootstrap.servers": "pkc-123.eastus.azure.confluent.cloud:9092",
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": "APIKEY123",
        "sasl.password": "APISECRET456",
        "client.id": "test-client",
        "acks": "all",
    }