"""A detector must finish visibly when its account-store read fails."""
from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common.account_combined_jobs import AccountCombinedJobs  # noqa: E402
from common.account_health_jobs import AccountHealthJobs  # noqa: E402
from common.account_plan_jobs import AccountPlanJobs  # noqa: E402
from common.trial_eligibility_jobs import TrialEligibilityJobs  # noqa: E402


class DetectorWorkerFailureTests(unittest.TestCase):
    def test_storage_read_failure_ends_each_detector_in_failed_state(self):
        cases = (
            (AccountHealthJobs, "common.account_health_jobs"),
            (TrialEligibilityJobs, "common.trial_eligibility_jobs"),
            (AccountPlanJobs, "common.account_plan_jobs"),
            (AccountCombinedJobs, "common.account_combined_jobs"),
        )
        with tempfile.TemporaryDirectory() as directory:
            for manager_type, module in cases:
                with self.subTest(detector=manager_type.__name__):
                    manager = manager_type(path=Path(directory) / "accounts.sqlite3")
                    with (
                        patch(f"{module}.load_account_records_by_keys", side_effect=RuntimeError("account store unavailable")),
                        patch(f"{module}.configured_health_proxy_candidates", return_value=[])
                        if module in {"common.account_health_jobs", "common.account_combined_jobs"}
                        else patch(f"{module}.release_process_memory"),
                    ):
                        manager.start([{"key": "email:one@example.invalid", "email": "one@example.invalid"}], concurrency=1)
                        deadline = time.monotonic() + 3
                        snapshot = manager.active()
                        while snapshot["status"] not in {"failed", "completed", "stopped"} and time.monotonic() < deadline:
                            time.sleep(0.01)
                            snapshot = manager.active()
                    self.assertEqual(snapshot["status"], "failed")
                    message = snapshot.get("failure_message") or snapshot.get("error") or ""
                    self.assertIn("account store unavailable", message)

    def test_health_job_keeps_the_account_failure_reason(self):
        with tempfile.TemporaryDirectory() as directory:
            manager = AccountHealthJobs(path=Path(directory) / "accounts.sqlite3")
            with (
                patch("common.account_health_jobs.configured_health_proxy_candidates", return_value=[]),
                patch("common.account_health_jobs.load_account_records_by_keys", return_value={
                    "email:one@example.invalid": {"email": "one@example.invalid"},
                }),
                patch("common.account_health_jobs.check_account", return_value={
                    "email": "one@example.invalid",
                    "health_status": "invalid",
                    "health_error": "account_deactivated",
                }),
                patch("common.account_health_jobs.upsert_account_records"),
            ):
                manager.start([{"key": "email:one@example.invalid", "email": "one@example.invalid"}], concurrency=1)
                deadline = time.monotonic() + 3
                snapshot = manager.active()
                while snapshot["status"] not in {"completed", "failed", "stopped"} and time.monotonic() < deadline:
                    time.sleep(0.01)
                    snapshot = manager.active()
            self.assertEqual(snapshot["status"], "completed")
            self.assertEqual(snapshot["items"][-1]["error"], "account_deactivated")


if __name__ == "__main__":
    unittest.main()
