"""Publication boundaries for the existing master. No workspace calls."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import sys
from types import ModuleType
import unittest
from unittest.mock import patch

RESOURCES = Path(__file__).resolve().parents[2] / "resources"
spec = importlib.util.spec_from_file_location("master_release", RESOURCES / "master_release.py")
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)
spec = importlib.util.spec_from_file_location("gold_governance", RESOURCES / "gold_governance.py")
governance = importlib.util.module_from_spec(spec)
spec.loader.exec_module(governance)


def report(**changes):
    values = dict(reason="APPROVED", collector_rate=0.99, checked=100, passed=99,
                  critical=0, comparisons=4, gap=0, update_id="current")
    values.update(changes)
    return values


class TestMasterRelease(unittest.TestCase):
    def test_first_release_attaches_missing_policies_without_replacing_existing_ones(self):
        for catalog, principal in (
            ("maven_test", "c1abb3fe-0dd5-4cb1-a704-1e995184bb08"),
            ("maven_prod", "2c645c45-35ce-4f2e-8bc1-8f4dcfbf13a8"),
        ):
            fresh = list(governance.gold_policy_statements(
                catalog, principal, existing_row_filters={}, existing_column_masks={}))
            creates = [sql for sql in fresh if sql.startswith("CREATE FUNCTION IF NOT EXISTS")]
            self.assertEqual(len(creates), 5)
            self.assertTrue(all(f"session_user() = '{principal}'" in sql for sql in creates))
            self.assertEqual(sum(" SET ROW FILTER " in sql for sql in fresh), len(governance.REGIONAL_TABLES))
            self.assertEqual(sum(" SET MASK " in sql for sql in fresh), len(governance.COLUMN_MASKS))
            self.assertTrue(all(f"{catalog}." in sql for sql in fresh))

            table = SimpleNamespace(
                name="dim_customer", row_filter=None, columns=[
                    SimpleNamespace(name="email", mask=SimpleNamespace(function_name=f"{catalog}.governance.mask_pii_str"))
                ])
            filters, masks = governance.gold_policy_attachments([table])
            partial = list(governance.gold_policy_statements(
                catalog, principal, existing_functions={"mask_pii_str"},
                existing_row_filters=filters, existing_column_masks=masks))
            self.assertEqual(len(partial), len(fresh) - 2)
            self.assertTrue(all("ALTER COLUMN email SET MASK" not in sql for sql in partial))

    def test_boundary(self):
        self.assertEqual(release.decision(report(), 0.99), ("APPROVED", 0.99))
        for row in (report(passed=98), report(critical=1), report(gap=0.01), report(gap=-0.01),
                    report(comparisons=3), report(checked=0), report(reason="MISSING_OR_STALE_UPDATE")):
            self.assertEqual(release.decision(row, 0.99)[1], 0)
        for missing in (None, -1, 0.98):
            self.assertEqual(release.decision(report(), missing)[1], 0)

    def test_reject_partial_or_out_of_order_run(self):
        keys = ["preflight", "unit_tests", "extract_mongodb", "drain_kafka", "medallion",
                "bootstrap_ops", "verify_gold_governance", "integration_tests", "collect_metrics"]
        run = dict(start_time=0, tasks=[dict(task_key=k, start_time=i*2, end_time=i*2+1,
                                             state=dict(result_state="SUCCESS")) for i, k in enumerate(keys)])
        self.assertEqual(len(release.task_windows(run)), len(keys))
        run["tasks"][2]["state"]["result_state"] = "EXCLUDED"
        with self.assertRaises(ValueError):
            release.task_windows(run)
        run["tasks"][2]["state"]["result_state"] = "SUCCESS"
        run["tasks"][4]["start_time"] = 1
        with self.assertRaises(ValueError):
            release.task_windows(run)

    def test_dashboard_projections(self):
        setup = list(release.provision_sql("maven_dev"))
        self.assertEqual(len(setup), len(release.COLUMNS) + 1)
        for (name, columns), ddl in zip(release.COLUMNS.items(), setup[1:]):
            self.assertIn("v_approved_" + name, ddl)
            self.assertIn("ops.master_dashboard_snapshot", ddl)
            self.assertEqual("rls_sales_region(" in ddl, "sales_region" in columns)
            self.assertEqual("mask_fin(" in ddl, "gross_profit" in columns)
        self.assertEqual(set(release.COLUMNS["dim_customer"].split()), {"customer_sk", "customer_id", "loyalty_tier"})

        filters = {"dim_customer": "maven_dev.governance.rls_dim_customer_dev_runtime",
                   "agg_customer_loyalty": "maven_dev.governance.rls_country_dev_runtime"}
        secured = list(release.provision_sql("maven_dev", customer_filters=filters))
        self.assertIn("struct(customer_sk, customer_id, loyalty_tier, country)", secured[0])
        customer = next(query for query in secured if ".v_approved_dim_customer AS" in query)
        self.assertIn("rls_dim_customer_dev_runtime(s.dim_customer.country, s.dim_customer.customer_sk)", customer)
        self.assertNotIn("country AS country", customer)
        loyalty = next(query for query in secured if ".v_approved_agg_customer_loyalty AS" in query)
        self.assertIn("rls_country_dev_runtime(s.agg_customer_loyalty.country)", loyalty)
        with self.assertRaisesRegex(ValueError, "Unexpected customer reporting policy"):
            release.reporting_query("maven_dev", "dim_customer", "maven_test.governance.rls_dim_customer")

    def test_landed_input_run_requires_all_non_live_tasks(self):
        keys = ["preflight", "unit_tests", "medallion", "bootstrap_ops",
                "verify_gold_governance", "integration_tests", "collect_metrics"]
        run = dict(start_time=0, tasks=[dict(task_key=key, start_time=i * 2, end_time=i * 2 + 1,
                                             state=dict(result_state="SUCCESS")) for i, key in enumerate(keys)])
        self.assertEqual(list(release.task_windows(run, require_live_sources=False)), keys)
        with self.assertRaisesRegex(ValueError, "extract_mongodb"):
            release.task_windows(run)
        run["tasks"][3]["state"]["result_state"] = "EXCLUDED"
        with self.assertRaisesRegex(ValueError, "bootstrap_ops"):
            release.task_windows(run, require_live_sources=False)

    def test_publish_notebook_writes_only_after_current_approval(self):
        code = (RESOURCES / "notebooks/publish_master.py").read_text(encoding="utf8")
        tasks = [dict(task_key=k, state={"result_state": "SUCCESS"}) for k in
                 ("runtime_evidence", "collect_scoped_cost", "smoke_tests", "check_dq_pass_rate_gate")]
        for action, reason, latest, allowed in [
            ("check", "PASS_RATE_BELOW_99_PERCENT", "current", False),
            ("check", "APPROVED", "current", True),
            ("hold", "PASS_RATE_BELOW_99_PERCENT", "current", False),
            ("publish", "MISSING_GATE", "current", False),
            ("publish", "APPROVED", "newer", False),
            ("publish", "APPROVED", "current", True),
        ]:
            calls = []
            def sql(query):
                calls.append(query)
                return SimpleNamespace(first=lambda: SimpleNamespace(asDict=report), collect=lambda: [])
            values = {"decision": reason, "pass_rate": 0.99, "release_update": "current"}
            params = {"action": action, "repo_root": str(RESOURCES.parent), "job_run_id": "7",
                      "catalog": "maven_dev", "pipeline_id": "pipeline"}
            utils = SimpleNamespace(
                widgets=SimpleNamespace(text=lambda *a: None, get=params.get),
                jobs=SimpleNamespace(taskValues=SimpleNamespace(get=lambda **kw: values[kw["key"]])),
                notebook=SimpleNamespace(exit=lambda result: None))
            sdk = ModuleType("databricks.sdk")
            sdk.WorkspaceClient = lambda: SimpleNamespace(
                api_client=SimpleNamespace(do=lambda *a, **kw: {"tasks": tasks}),
                tables=SimpleNamespace(get=lambda name: SimpleNamespace(row_filter=None)),
                pipelines=SimpleNamespace(get=lambda pid: SimpleNamespace(
                    latest_updates=[SimpleNamespace(update_id=latest)])))
            with patch.dict(sys.modules, {"databricks.sdk": sdk, "master_release": release}), \
                    patch.object(sys, "path", sys.path.copy()), \
                    patch.object(release, "gate_sql", return_value="gate"), \
                    patch.object(release, "provision_sql", return_value=["create snapshot", "create views"]), \
                    patch.object(release, "publish_sql", return_value="write"):
                def execute():
                    exec(code, {"spark": SimpleNamespace(sql=sql), "dbutils": utils})
                if allowed:
                    execute()
                else:
                    with self.assertRaises(RuntimeError):
                        execute()
            self.assertEqual(calls.count("write"), int(allowed and action == "publish"))
            if allowed and action == "publish":
                self.assertEqual(calls[-3:], ["create snapshot", "create views", "write"])
            else:
                self.assertNotIn("create snapshot", calls)
            if action == "check":
                self.assertEqual(calls, [])
