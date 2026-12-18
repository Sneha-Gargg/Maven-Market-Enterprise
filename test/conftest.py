import os
import sys
import pytest
from pyspark.sql import SparkSession

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for layer in ("bronze", "silver", "gold", os.path.join("setup", "seeding_scripts"), "setup"):
    layer_path = os.path.join(REPO_ROOT, "src", layer)
    if os.path.isdir(layer_path) and layer_path not in sys.path:
        sys.path.insert(0, layer_path)


@pytest.fixture(scope="session")
def spark():
    spark_session = (
        SparkSession.builder
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield spark_session
