"""Pure, fail-closed decision shared by the job quality check and local tests."""
from math import isfinite


def evaluate_quality(*, checked, passed, failed, critical_failures,
                     pipeline_completed, reconciliation_passed, threshold=0.99):
    counts = (checked, passed, failed, critical_failures)
    valid = all(isinstance(n, int) and not isinstance(n, bool) and n >= 0 for n in counts)
    valid = valid and checked > 0 and passed + failed == checked
    rate = passed / checked if valid else None
    allowed = (
        valid and isfinite(threshold) and 0 <= threshold <= 1
        and pipeline_completed is True and reconciliation_passed is True
        and critical_failures == 0 and rate >= threshold
    )
    return {"pass_rate": rate, "quality_ok": bool(allowed)}
