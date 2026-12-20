# Databricks notebook source
"""Release existing TEST demo files after the first successful baseline update.

Never writes DEV/PROD, src, raw archives or ingestion checkpoints. Fixed output
names and hash checks make retries idempotent without overwriting other files.
"""
import csv
import hashlib
import io
import json
from datetime import datetime, timezone
from pathlib import Path

dbutils.widgets.text("catalog", "maven_test")
assert dbutils.widgets.get("catalog") == "maven_test", "Demo staging is TEST only"
landing = Path("/Volumes/maven_test/landing/synthetic_files")
ledger = Path("/Volumes/maven_test/landing/_checkpoints/dabs_test_demos/v1.json")
specs = (
    ("transactions_schema_evo.csv", "transactions/dabs_test_schema_evolution_v1.csv"),
    ("kafka_rescued_data_demo.json", "kafka_online_orders/dabs_test_rescued_data_v1.json"),
)
payloads = {name: (landing / "test_drops" / name).read_bytes() for name, _ in specs}
rows = list(csv.DictReader(io.StringIO(payloads["transactions_schema_evo.csv"].decode("utf-8"))))
assert {r["transaction_id"] for r in rows} == {"TXN-2026-999001", "TXN-2026-999002"}
assert len(rows) == 2 and all(r.get("loyalty_tier") for r in rows)
envelope = json.loads(payloads["kafka_rescued_data_demo.json"])
assert envelope["kafka_partition"] == "NOT_AN_INT_PARTITION"
assert json.loads(envelope["raw_payload"])["event_id"] == "EVT-RESCUE-DEMO"
hashes = {name: hashlib.sha256(data).hexdigest() for name, data in payloads.items()}

if ledger.exists():
    evidence = json.loads(ledger.read_text(encoding="utf-8"))
    assert evidence["catalog"] == "maven_test" and evidence["source_sha256"] == hashes
    assert evidence["baseline_has_loyalty_tier"] is False, "Missing schema-evolution baseline proof"
else:
    transactions = spark.table("maven_test.bronze.csv_transactions")
    assert "loyalty_tier" not in transactions.columns, "Run TEST baseline before introducing the evolution fixture"
    assert transactions.limit(1).count() == 1, "Baseline transactions were not loaded"
    assert spark.table("maven_test.bronze.kafka_online_orders").limit(1).count() == 1
    evidence = {
        "catalog": "maven_test",
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "baseline_has_loyalty_tier": False,
        "baseline_columns": transactions.columns,
        "source_sha256": hashes,
        "destinations": [relative for _, relative in specs],
    }
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with ledger.open("x", encoding="utf-8") as stream:
        json.dump(evidence, stream, indent=2)

for name, relative in specs:
    destination = landing / relative
    if destination.exists():
        assert hashlib.sha256(destination.read_bytes()).hexdigest() == hashes[name], "Existing TEST demo file differs"
    else:
        with destination.open("xb") as stream:
            stream.write(payloads[name])
print("PASS: baseline schema recorded; two TEST demos released for the next incremental pipeline update")
