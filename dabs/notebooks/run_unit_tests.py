# Databricks notebook source
# MAGIC %pip install -q pytest==8.3.4 chispa

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
import os
import sys
from pathlib import Path
import pytest

sys.dont_write_bytecode = True
dbutils.widgets.text("repo_root", "")
root = Path(dbutils.widgets.get("repo_root")).resolve()
assert (root / "test/unit_test/conftest.py").is_file(), "Invalid deployed repo_root"
for relative in ("", "src/bronze", "src/silver", "src/gold", "src/setup", "src/setup/seeding_scripts"):
    sys.path.insert(0, str(root / relative))
os.chdir(root)
# Execute the supplied tests without relying on the original runner's '..' CWD.
result = pytest.main([str(root / "test/unit_test"), "-v", "-p", "no:cacheprovider", "--basetemp=/tmp/maven-market-pytest"])
assert result == 0, f"Unit tests failed with exit code {result}"
