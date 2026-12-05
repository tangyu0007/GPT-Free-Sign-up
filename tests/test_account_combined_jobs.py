"""Combined health + offer checks reuse one account response and persist once."""
from __future__ import annotations

import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common.account_combined_jobs import AccountCombinedJobs


class AccountCombinedJobTests(unittest.TestCase):
    def test_filtered_loader_runs_after_job_is_returned_and_can_be_stopped(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        manager = AccountCombinedJobs(path=Path(directory.name) / "accounts.sqlite3")
        loader_started = threading.Event()
        release_loader = threading.Event()

        def slow_loader():
            loader_started.set()
            release_loader.wait(3)
            return [{"key": "email:late@example.com", "email": "late@example.com"}]

        started_at = time.monotonic()
        snapshot = manager.start_from_loader(slow_loader, concurrency=200)
        self.assertEqual(snapshot["concurrency"], 200)
        elapsed = time.monotonic() - started_at
        self.assertLess(elapsed, 0.5)
        self.assertEqual(snapshot["status"], "preparing")
        self.assertEqual(snapshot["total"], 0)
        self.assertTrue(loader_started.wait(1))

        stopped = manager.stop(snapshot["job_id"])
        self.assertEqual(stopped["status"], "stopping")
        release_loader.set()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            snapshot = manager.active()
            if snapshot["status"] == "stopped":
                break
            time.sleep(0.01)
        self.assertEqual(snapshot["status"], "stopped")
        self.assertEqual(snapshot["done"], 0)

    def test_filtered_loader_failure_is_reported_in_job(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        manager = AccountCombinedJobs(path=Path(directory.name) / "accounts.sqlite3")

        snapshot = manager.start_from_loader(
            lambda: (_ for _ in ()).throw(RuntimeError("database busy")),
            concurrency=100,
        )
        deadline = time.monotonic() + 3
        while snapshot["status"] == "preparing" and time.monotonic() < deadline:
            time.sleep(0.01)
            snapshot = manager.active()
        self.assertEqual(snapshot["status"], "failed")
        self.assertIn("database busy", snapshot["error"])

    def test_combined_job_reuses_health_account_info_for_offer(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "accounts.sqlite3"
        key = "email:both@example.com"
        account_info = {
            "account": {"plan_type": "free", "is_deactivated": False},
            "entitlement": {"has_active_subscription": False},
            "eligible_promo_campaigns": {
                "plus": {"id": "plus-1-month-free", "state": "eligible"},
            },
        }
        persisted = []

        def check(record, **kwargs):
            self.assertTrue(kwargs["include_account_check_info"])
            self.assertFalse(kwargs["persist"])
            return {
                **record,
                "health_status": "alive",
                "access_token": "refreshed-at",
                "_account_check_info": account_info,
                "_account_check_proxy": "socks5://proxy.example:1080",
            }

        manager = AccountCombinedJobs(path=path)
        with patch(
            "common.account_combined_jobs.load_account_records_by_keys",
            return_value={key: {"email": "both@example.com", "access_token": "old-at"}},
        ), patch(
            "common.account_combined_jobs.check_account", side_effect=check,
        ) as health_check, patch(
            "common.account_combined_jobs.check_trial_eligibility_from_account_info",
            return_value={
                "eligibility_status": "eligible",
                "label": "零元优惠",
                "reason": "zero_coupon_eligible",
                "promo_campaign_id": "plus-1-month-free",
                "has_promotion": True,
                "promotion_count": 1,
                "checked_at": "2026-11-23T00:00:00Z",
                "proxy_mode": "proxy",
            },
        ) as offer_check, patch(
            "common.account_combined_jobs.upsert_account_records",
            side_effect=lambda records, _path, **_: persisted.extend(
                dict(record) for record in records
            ) or [],
        ) as persist_batch:
            snapshot = manager.start([{"key": key, "email": "both@example.com"}], concurrency=1)
            deadline = time.monotonic() + 3
            while snapshot["status"] not in {"completed", "stopped"} and time.monotonic() < deadline:
                time.sleep(0.01)
                snapshot = manager.active()

        self.assertEqual(snapshot["status"], "completed")
        self.assertEqual(snapshot["health_alive"], 1)
        self.assertEqual(snapshot["offer_eligible"], 1)
        self.assertEqual(health_check.call_count, 1)
        self.assertEqual(offer_check.call_count, 1)
        self.assertEqual(persist_batch.call_count, 1)
        self.assertFalse(persist_batch.call_args.kwargs["include_records"])
        self.assertIs(offer_check.call_args.args[1], account_info)
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0]["health_status"], "alive")
        self.assertEqual(persisted[0]["trial_eligibility_status"], "eligible")
        self.assertNotIn("_account_check_info", persisted[0])
        self.assertNotIn("_account_check_proxy", persisted[0])


if __name__ == "__main__":
    unittest.main()
