# Databricks notebook source
"""Prepare operations tables and the supplied semantic sales view after refresh."""
from pathlib import Path

dbutils.widgets.text("catalog", "maven_dev")
dbutils.widgets.text("local_tz", "Asia/Kolkata")
dbutils.widgets.text("repo_root", "")
catalog = dbutils.widgets.get("catalog").strip()
assert catalog in ("maven_dev", "maven_test", "maven_prod")
root = Path(dbutils.widgets.get("repo_root"))
dbutils.notebook.run(str(root / "src/ops/01_ops_bootstrap"), 900,
                    {"catalog": catalog, "local_tz": dbutils.widgets.get("local_tz")})
query = (root / "resources/sql/semantic_sales_view.sql").read_text(encoding="utf-8")
spark.sql(query.replace("__CATALOG__", catalog)).collect()
print(f"Prepared {catalog}.ops and the supplied semantic sales view")
