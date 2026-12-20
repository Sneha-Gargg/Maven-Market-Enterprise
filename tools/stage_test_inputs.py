"""Copy a captured landing snapshot into empty TEST folders, never modifying DEV.

No raw archives, checkpoints, tables, Mongo collections or Kafka topics are changed.
This tests ingestion from landed files through Gold; it does not claim TEST
MongoDB/Kafka connectivity. Existing target files must match exactly on resume.
"""
import argparse
import concurrent.futures
import copy
import csv
import hashlib
import json
import subprocess
from pathlib import Path

FOLDERS = (
    "calendar", "kafka_inventory_events", "kafka_online_orders", "mongo_customers", "mongo_products",
    "order_amendments", "product_family_map", "promotions", "regions", "returns", "stores", "transactions",
)
SOURCE = "/Volumes/maven_dev/landing/synthetic_files"
TARGET = "/Volumes/maven_test/landing/synthetic_files"
DEMO_FILES = ("transactions_schema_evo.csv", "kafka_rescued_data_demo.json")

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--databricks-cli", default="databricks")
    parser.add_argument("--profile", default="maven-dev-deploy")
    parser.add_argument("--evidence-dir", type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="Explicitly stage the TEST input files; otherwise list the plan only")
    parser.add_argument("--cases-only", action="store_true", help="Add deterministic TEST edge cases from an already captured, hash-verified fixture")
    args = parser.parse_args()
    out = args.evidence_dir.resolve()
    out.mkdir(parents=True, exist_ok=True)

    def cli(*words, optional_missing=False):
        p = subprocess.run([args.databricks_cli, *words, "-p", args.profile], capture_output=True, text=True, encoding="utf-8")
        if p.returncode:
            if optional_missing and "directory being accessed is not found" in p.stderr.lower():
                return {"contents": []}
            raise RuntimeError(p.stderr.strip())
        return json.loads(p.stdout) if words[:2] == ("api", "get") else p.stdout

    def listing(path, optional=False):
        items = cli("api", "get", "/api/2.0/fs/directories" + path, "-o", "json", optional_missing=optional)
        assert not items.get("next_page_token"), "Paginated directories require review before copying"
        return items.get("contents", [])

    def stage_demos():
        # Keep demonstrations outside watched folders until TEST's first update
        # has established a baseline schema. The TEST-only job releases them.
        cli("fs", "mkdir", "dbfs:" + TARGET + "/test_drops")
        records = []
        existing = {x["name"] for x in listing(TARGET + "/test_drops")}
        for name in DEMO_FILES:
            local = out / "captured/test_drops" / name
            local.parent.mkdir(parents=True, exist_ok=True)
            source = SOURCE + "/test_drops/" + name
            target = TARGET + "/test_drops/" + name
            cli("fs", "cp", "dbfs:" + source, str(local), "--overwrite")
            digest = hashlib.sha256(local.read_bytes()).hexdigest()
            if name in existing:
                previous = out / "existing_test/test_drops" / name
                previous.parent.mkdir(parents=True, exist_ok=True)
                cli("fs", "cp", "dbfs:" + target, str(previous), "--overwrite")
                assert hashlib.sha256(previous.read_bytes()).hexdigest() == digest, "Existing TEST demo differs: " + name
            else:
                cli("fs", "cp", str(local), "dbfs:" + target)
            records.append({"source": source, "target": target, "sha256": digest, "bytes": local.stat().st_size})
        (out / "demo_manifest.json").write_text(json.dumps({"mode": "inactive_source_generated_demos", "files": records}, indent=2), encoding="utf-8")
        print("Staged/verified two source-generated demos in TEST's inactive test_drops folder.")

    def stage_cases():
        base = None
        for path in (out / "captured/order_amendments").glob("*"):
            for line in path.read_text(encoding="utf-8").splitlines():
                try:
                    event = json.loads(line)
                except ValueError:
                    continue
                if event.get("order_id") == "O1001" and len(event.get("items") or []) == 2:
                    base = event
                    break
        assert base is not None, "Captured O1001 fixture is required"
        events = [json.dumps(base)]
        additive = copy.deepcopy(base)
        additive["dabs_optional_field"] = "preserve_unknown_fields_in_bronze"
        events.append(json.dumps(additive))
        for case in ("NEGQTY", "EMPTYITEMS", "NULLITEMS", "MISSINGKEY"):
            event = copy.deepcopy(base)
            event.update(event_id="DAB-TEST-" + case, order_id="DAB-TEST-" + case)
            if case == "NEGQTY":
                event["items"][0]["qty"] = -1
            elif case == "EMPTYITEMS":
                event["items"] = []
            elif case == "NULLITEMS":
                event["items"] = None
            else:
                event.pop("order_id", None)
            events.append(json.dumps(event))
        events.append('{"event_id":"DAB-TEST-MALFORMED","order_id":')
        extra_dir = out / "test_edge_cases"
        extra_dir.mkdir(exist_ok=True)
        json_file = extra_dir / "dabs_test_edge_cases_v1.json"
        json_file.write_text("\n".join(events) + "\n", encoding="utf-8")
        original = next((out / "captured/transactions").glob("*.csv"))
        with original.open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            columns = reader.fieldnames
            row = next(reader)
        row.update(transaction_id="DAB-TEST-BADQTY", quantity="0")
        csv_file = extra_dir / "dabs_test_bad_quantity_v1.csv"
        with csv_file.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns)
            writer.writeheader()
            writer.writerow(row)
        records = []
        for folder, local in (("order_amendments", json_file), ("transactions", csv_file)):
            target = TARGET + "/" + folder + "/" + local.name
            digest = hashlib.sha256(local.read_bytes()).hexdigest()
            existing = {x["name"] for x in listing(TARGET + "/" + folder, True)}
            if local.name in existing:
                previous = extra_dir / ("remote_" + local.name)
                cli("fs", "cp", "dbfs:" + target, str(previous), "--overwrite")
                assert hashlib.sha256(previous.read_bytes()).hexdigest() == digest, "Existing TEST edge-case file differs"
            else:
                cli("fs", "cp", str(local), "dbfs:" + target)
            records.append({"target": target, "sha256": digest, "bytes": local.stat().st_size})
        (out / "edge_cases_manifest.json").write_text(json.dumps({"files": records, "cases": ["duplicate_event_id", "unknown_optional_field", "negative_order_quantity", "empty_items", "null_items", "missing_order_id", "malformed_json", "zero_pos_quantity"]}, indent=2), encoding="utf-8")
        print("Staged/verified two TEST-only edge-case files: duplicates, optional field, malformed/missing JSON and invalid quantities/arrays.")

    if args.cases_only:
        assert args.apply, "--cases-only requires --apply"
        manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
        assert manifest["source"] == SOURCE and manifest["target"] == TARGET
        for item in manifest["files"]:
            local = out / "captured" / item["relative_path"]
            assert hashlib.sha256(local.read_bytes()).hexdigest() == item["sha256"], "Captured fixture changed"
        stage_cases()
        stage_demos()
        return

    files = []
    for folder in FOLDERS:
        source_items = listing(SOURCE + "/" + folder)
        target_items = {x["name"]: x for x in listing(TARGET + "/" + folder, True) if not x["name"].startswith((".", "_"))}
        assert source_items, "Missing source fixture folder: " + folder
        for item in source_items:
            if item["name"].startswith((".", "_")):
                continue
            assert not item.get("is_directory"), "Unexpected nested fixture directory: " + item["path"]
            relative = folder + "/" + item["name"]
            assert Path(relative).parts[0] in FOLDERS and ".." not in Path(relative).parts
            files.append({"relative_path": relative, "source": item["path"], "target": TARGET + "/" + relative,
                          "target_exists": item["name"] in target_items})
        expected_names = {x["name"] for x in source_items if not x["name"].startswith((".", "_"))}
        extras = {
            "order_amendments": {"dabs_test_edge_cases_v1.json"},
            "transactions": {"dabs_test_bad_quantity_v1.csv", "dabs_test_schema_evolution_v1.csv"},
            "kafka_online_orders": {"dabs_test_rescued_data_v1.json"},
        }
        require_names = expected_names | extras.get(folder, set())
        assert set(target_items) <= require_names, "TEST has unrelated input files; refusing to mix fixtures"
    (out / "plan.json").write_text(json.dumps(files, indent=2), encoding="utf-8")
    print(f"Plan: {len(files)} landed files in {len(FOLDERS)} folders; source read-only; destination TEST only.")
    if not args.apply:
        return
    for folder in FOLDERS:
        cli("fs", "mkdir", "dbfs:" + TARGET + "/" + folder)

    def copy_one(item):
        relative = item["relative_path"]
        local = out / "captured" / relative
        local.parent.mkdir(parents=True, exist_ok=True)
        cli("fs", "cp", "dbfs:" + item["source"], str(local), "--overwrite")
        digest = hashlib.sha256(local.read_bytes()).hexdigest()
        if item["target_exists"]:
            current = out / "existing_test" / relative
            current.parent.mkdir(parents=True, exist_ok=True)
            cli("fs", "cp", "dbfs:" + item["target"], str(current), "--overwrite")
            assert hashlib.sha256(current.read_bytes()).hexdigest() == digest, "Existing TEST fixture differs: " + relative
            action = "verified_existing"
        else:
            # No --overwrite is permitted for the remote TEST write.
            cli("fs", "cp", str(local), "dbfs:" + item["target"])
            action = "copied_new"
        return {**item, "sha256": digest, "bytes": local.stat().st_size, "action": action}

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        result = list(pool.map(copy_one, files))
    manifest = {"source": SOURCE, "target": TARGET, "mode": "captured_landing_snapshot",
                "external_source_connectivity_tested": False, "files": result}
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"Staged/verified {len(result)} files, {sum(x['bytes'] for x in result):,} bytes; no overwrites or source changes.")
    stage_cases()
    stage_demos()

if __name__ == "__main__":
    main()
