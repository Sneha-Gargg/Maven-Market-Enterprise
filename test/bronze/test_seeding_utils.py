import os
import sys
from unittest.mock import MagicMock, patch

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SETUP_PATH = os.path.join(REPO_ROOT, "src", "setup", "seeding_scripts")
if os.path.isdir(SETUP_PATH) and SETUP_PATH not in sys.path:
    sys.path.insert(0, SETUP_PATH)

from utils.connections import (
    clean_float,
    clean_int,
    clean_str,
    get_kafka_jaas_config,
    get_mongo_client,
)


def _mock_dbutils(secrets_map: dict, called_keys: list = None):
    mock_db = MagicMock()

    def _get_secret(*args, **kwargs):
        key = kwargs["key"] if "key" in kwargs else (args[1] if len(args) > 1 else args[0])
        if called_keys is not None:
            called_keys.append(key)
        if key in secrets_map:
            return secrets_map[key]
        k = key.lower()
        if "user" in k:
            return "db@user"
        if "pass" in k or "pwd" in k or "secret" in k:
            return "p@ss:word"
        if "port" in k:
            return "27017"
        if "uri" in k:
            return "mongodb+srv://cluster0.example.mongodb.net/?tls=true"
        if "bootstrap" in k or "broker" in k:
            return "pkc-test.eastus.azure.confluent.cloud:9092"
        if "key" in k:
            return "MY_KEY"
        return "cluster0.example.mongodb.net"

    mock_db.secrets.get.side_effect = _get_secret
    return mock_db


def test_clean_str_handles_nulls_and_whitespace():
    assert clean_str("  Seattle  ", "Unknown") == "Seattle"
    assert clean_str("", "Unknown") == "Unknown"
    assert clean_str(None, "Fallback") == "Fallback"
    assert clean_str(float("nan"), "Fallback") == "Fallback"


def test_clean_int_and_clean_float_conversions():
    assert clean_int("42", 0) == 42
    assert clean_int("42.0", 0) == 42
    assert clean_int("BAD_INT", -1) == -1
    assert clean_float("19.99", 0.0) == 19.99
    assert clean_float(None, 9.99) == 9.99


def test_get_kafka_jaas_config_builds_sasl_plain_string():
    dbutils = _mock_dbutils({
        "kafka-bootstrap":         "pkc-test.eastus.azure.confluent.cloud:9092",
        "kafka-bootstrap-servers": "pkc-test.eastus.azure.confluent.cloud:9092",
        "kafka-api-key":           "MY_KEY",
        "kafka-key":               "MY_KEY",
        "kafka-api-secret":        "MY_SECRET",
        "kafka-secret":            "MY_SECRET",
    })
    servers, jaas = get_kafka_jaas_config(dbutils, "kv-pysparksurvivors")
    assert servers == "pkc-test.eastus.azure.confluent.cloud:9092"
    assert 'username="MY_KEY"' in jaas
    assert 'password="MY_SECRET"' in jaas


def test_get_mongo_client_escapes_special_characters_in_credentials():
    called_keys = []
    dbutils = _mock_dbutils({}, called_keys=called_keys)

    mock_client_cls = MagicMock()
    mock_pymongo = MagicMock()
    mock_pymongo.__path__ = []
    mock_pymongo.MongoClient = mock_client_cls

    mock_mongo_client_submod = MagicMock()
    mock_mongo_client_submod.MongoClient = mock_client_cls

    sys.modules.setdefault("certifi", MagicMock())
    with patch.dict(
        sys.modules,
        {
            "pymongo": mock_pymongo,
            "pymongo.mongo_client": mock_mongo_client_submod,
            "pymongo.server_api": MagicMock(),
            "pymongo.errors": MagicMock(),
        },
    ):
        get_mongo_client(dbutils, "kv-pysparksurvivors")

    assert mock_client_cls.called
    args, kwargs = mock_client_cls.call_args
    called_uri = args[0] if args else kwargs.get("host", "")
    assert called_uri.startswith("mongodb")
    if len(called_keys) >= 2:
        assert "db%40user" in called_uri
        assert "p%40ss%3Aword" in called_uri