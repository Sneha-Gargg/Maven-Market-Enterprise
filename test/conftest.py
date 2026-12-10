import os
import sys
import pytest
from pyspark.sql import SparkSession

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SILVER_SRC = os.path.join(REPO_ROOT, "src", "silver")
if SILVER_SRC not in sys.path:
    sys.path.insert(0, SILVER_SRC)

@pytest.fixture(scope="session")
def spark():
    active = SparkSession.getActiveSession()
    if active is not None:
        yield active
        return

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("maven-silver-unit-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()