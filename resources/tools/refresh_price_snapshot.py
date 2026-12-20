"""Refresh public Azure USD list prices; never export billing usage/account IDs.

The deployment operator needs SELECT on the non-sensitive list_prices table.
Runtime service principals use the committed snapshot and filtered usage view.
"""
import argparse
import json
import subprocess
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TARGET = ROOT / "resources/data/azure_list_prices.json"
FIELDS = {"sku_name", "cloud", "usage_unit", "currency_code", "price_start_time", "price_end_time", "price_usd"}
QUERY = """SELECT sku_name,cloud,usage_unit,currency_code,
 CAST(price_start_time AS STRING) AS price_start_time,
 CAST(price_end_time AS STRING) AS price_end_time,
 CAST(pricing.default AS STRING) AS price_usd
 FROM system.billing.list_prices
 WHERE upper(cloud)='AZURE' AND currency_code='USD'
 AND (price_end_time IS NULL OR price_end_time>=current_timestamp()-INTERVAL 30 DAYS)
 ORDER BY sku_name,price_start_time"""

def validate(snapshot):
    age = datetime.now(timezone.utc) - datetime.fromisoformat(snapshot["captured_at"])
    assert -300 <= age.total_seconds() <= 30 * 86400, "Public price snapshot must be refreshed (30-day limit)"
    assert snapshot["prices"], "Empty price snapshot"
    assert all(set(row) == FIELDS and row["currency_code"] == "USD" and row["cloud"].upper() == "AZURE"
               for row in snapshot["prices"]), "Unexpected price schema or sensitive fields"
    return len(snapshot["prices"])

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--databricks-cli", default="databricks")
    parser.add_argument("--profile", default="maven-dev-deploy")
    parser.add_argument("--warehouse-id", default="88267ce6d68e6365")
    parser.add_argument("--check", action="store_true", help="Validate existing snapshot offline")
    args = parser.parse_args()
    if args.check:
        print(f"PASS: {validate(json.loads(TARGET.read_text(encoding='utf-8')))} public price rows, current and account/usage-free")
        return

    def call(*words):
        p = subprocess.run([args.databricks_cli, *words, "-p", args.profile, "-o", "json"], capture_output=True, text=True, encoding="utf-8")
        if p.returncode:
            raise RuntimeError(p.stderr.strip())
        return json.loads(p.stdout)

    with tempfile.TemporaryDirectory(prefix="maven-public-prices-") as folder:
        request = Path(folder) / "request.json"
        request.write_text(json.dumps({"warehouse_id": args.warehouse_id, "statement": QUERY,
                                      "wait_timeout": "0s", "on_wait_timeout": "CONTINUE",
                                      "format": "JSON_ARRAY", "disposition": "INLINE"}), encoding="utf-8")
        result = call("api", "post", "/api/2.0/sql/statements", "--json", "@"+str(request))
        deadline = time.monotonic() + 600
        while result["status"]["state"] in ("PENDING", "RUNNING") and time.monotonic() < deadline:
            time.sleep(5)
            result = call("api", "get", "/api/2.0/sql/statements/"+result["statement_id"])
    if result["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(str(result["status"]))
    assert not result["manifest"].get("truncated"), "Incomplete price result; snapshot not changed"
    columns = [c["name"] for c in result["manifest"]["schema"]["columns"]]
    rows = [dict(zip(columns, row)) for row in result["result"]["data_array"]]
    assert len(rows) == result["manifest"]["total_row_count"], "Chunked result requires review; snapshot not changed"
    snapshot = {"captured_at": datetime.now(timezone.utc).isoformat(), "source": "system.billing.list_prices",
                "scope": "Public Azure USD list prices, current and last 30 days; excludes account IDs, negotiated discounts and all usage records.",
                "prices": rows}
    count = validate(snapshot)
    TARGET.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    print(f"Refreshed {count} public prices. Stop the warehouse when finished with manual validation.")

if __name__ == "__main__":
    main()
