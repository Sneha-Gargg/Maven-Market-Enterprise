import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ops"))
from _test_fixture_rules import validate_test_destination, load_snapshot_documents, build_fixture_events
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
from check_bundle import merge


class TestFixtureSafety(unittest.TestCase):
    def test_dev_and_prod_targets_are_rejected(self):
        for catalog in ("maven_dev", "maven_prod"):
            with self.assertRaises(ValueError):
                validate_test_destination(catalog, "maven_market_test", "online-orders-test", "inventory-events-test")

    def test_dev_source_reuse_is_rejected(self):
        for values in (("maven_test", "maven_market", "online-orders-test", "inventory-events-test"),
                       ("maven_test", "maven_market_test", "online-orders", "inventory-events-test")):
            with self.assertRaises(ValueError):
                validate_test_destination(*values)

    def test_snapshot_replays_use_latest_document(self):
        with tempfile.TemporaryDirectory() as folder:
            p = Path(folder)
            (p / "a.jsonl").write_text(json.dumps({"_id": "a", "updated_at": "2025-01-01", "value": 1}) + "\n")
            (p / "b.jsonl").write_text(json.dumps({"_id": "a", "updated_at": "2026-01-01", "value": 2}) + "\n")
            self.assertEqual(load_snapshot_documents(p), [{"_id": "a", "updated_at": "2026-01-01", "value": 2}])

    def test_unidentified_snapshot_documents_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "a.jsonl").write_text('{"customer_id": 1}\n')
            with self.assertRaises(ValueError):
                load_snapshot_documents(folder)

    def test_bounded_events_have_stable_ids_and_valid_prices(self):
        args = ([{"customer_id": 101}], [{"product_id": 1, "pricing": {"retail_price": -5}},
                                         {"product_id": 10, "pricing": {"retail_price": 20}}], "2026-12-18T00:00:00Z")
        a = build_fixture_events(*args)
        self.assertEqual(a, build_fixture_events(*args))
        self.assertEqual(len(a), 2)
        self.assertEqual(a[0]["items"][0]["product_id"], "10")
        self.assertNotEqual(a[0]["order_id"], "O1001")

    def test_target_tasks_retain_inherited_workflow(self):
        base = {"tasks": [{"task_key": "preflight", "notebook_task": {"notebook_path": "check"}},
                          {"task_key": "load", "depends_on": [{"task_key": "preflight"}]}]}
        target = {"tasks": [{"task_key": "preflight", "depends_on": [{"task_key": "prepare"}]},
                            {"task_key": "prepare", "notebook_task": {"notebook_path": "fixture"}}]}
        combined = {t["task_key"]: t for t in merge(base, target)["tasks"]}
        self.assertEqual(set(combined), {"preflight", "prepare", "load"})
        self.assertEqual(combined["preflight"]["notebook_task"]["notebook_path"], "check")
        self.assertNotIn("depends_on", base["tasks"][0])


if __name__ == "__main__":
    unittest.main()
