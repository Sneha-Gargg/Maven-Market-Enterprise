import importlib.util
from pathlib import Path
import unittest

path = Path(__file__).resolve().parents[1] / "ops" / "quality_rules.py"
spec = importlib.util.spec_from_file_location("quality_rules", path)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class QualityDecisionTests(unittest.TestCase):
    def decision(self, **overrides):
        values = dict(checked=100, passed=99, failed=1, critical_failures=0,
                      pipeline_completed=True, reconciliation_passed=True)
        values.update(overrides)
        return module.evaluate_quality(**values)

    def test_boundary_includes_exactly_99_percent(self):
        self.assertTrue(self.decision()["quality_ok"])

    def test_below_threshold_is_rejected(self):
        self.assertFalse(self.decision(passed=98, failed=2)["quality_ok"])

    def test_missing_evaluations_are_unknown_and_rejected(self):
        result = self.decision(checked=0, passed=0, failed=0)
        self.assertIsNone(result["pass_rate"])
        self.assertFalse(result["quality_ok"])

    def test_critical_failure_rejects_high_pass_rate(self):
        self.assertFalse(self.decision(critical_failures=1)["quality_ok"])

    def test_stale_or_failed_pipeline_cannot_pass(self):
        self.assertFalse(self.decision(pipeline_completed=False)["quality_ok"])

    def test_reconciliation_is_required(self):
        self.assertFalse(self.decision(reconciliation_passed=False)["quality_ok"])

    def test_inconsistent_or_missing_counts_cannot_pass(self):
        for overrides in ({"passed": 101}, {"failed": -1}, {"checked": None}):
            with self.subTest(overrides=overrides):
                self.assertFalse(self.decision(**overrides)["quality_ok"])


if __name__ == "__main__":
    unittest.main()
