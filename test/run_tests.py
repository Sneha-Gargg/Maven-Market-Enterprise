# Databricks notebook source
import os
import sys
from pathlib import Path
import pytest

dbutils.widgets.text("repo_root", "")
configured = dbutils.widgets.get("repo_root").strip()
candidates = [Path(configured)] if configured else []
current = Path(os.getcwd()).resolve()
candidates.extend((current, *current.parents))
repo = next((p for p in candidates if (p / "test" / "conftest.py").is_file()), None)
assert repo is not None, "Cannot locate synced tests; supply repo_root"
sys.dont_write_bytecode = True
exit_code = pytest.main([str(repo / "test"), "-q", "-p", "no:cacheprovider"])
assert exit_code == 0, f"Unit tests failed with exit code {exit_code}"
print("[PASS] Transformation unit tests passed.")
