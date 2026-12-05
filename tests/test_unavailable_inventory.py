"""Temporary delivery failures and server verification are not invalid mailboxes."""
from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app


def slot(index: int, **fields) -> dict:
    return {"email": f"mailbox-{index}@icloud.com", "state": "available", "enabled": True,
            "registered": False, "aliases": [], **fields}


class UnavailableInventoryTests(unittest.TestCase):
    def test_production_pool_never_waits_for_full_mailbox_issue_scan(self):
        engine = {
            "count_pool_capacity": lambda *_args, **_kwargs: self.fail(
                "production pool must use the background capacity snapshot"
            ),
            "query_account_public_page": lambda *_args, **_kwargs: {},
            "load_mailbox_account_public_views": lambda *_args, **_kwargs: [],
        }
        with patch.object(app, "engine_or_none", return_value=engine), \
                patch.object(app, "effective_config", return_value={"mail": {}}), \
                patch.object(app, "_status_metrics"), \
                patch.object(app, "_STATUS_METRICS_CACHE", {"pool": {
                    "total": 12, "total_slots": 24, "available": 3,
                }}), \
                patch.object(app, "_STATUS_METRICS_UPDATED_AT", 1.0), \
                patch.object(app, "_STATUS_METRICS_REFRESHING", True), \
                patch.object(app, "_MAILBOX_ROWS_CACHE", []), \
                patch.object(app, "_MAILBOX_ROWS_CACHE_REFRESHING", False), \
                patch.object(app, "_icloud_mailbox_issue_counts") as issue_scan:
            result = json.loads(app.api_pool(mail_type="icloud_api").body)
        self.assertTrue(result["issues_loading"])
        self.assertEqual(result["available"], 3)
        self.assertTrue(result["capacity_refreshing"])
        self.assertFalse(result["capacity_loading"])
        issue_scan.assert_not_called()

    def test_production_pool_returns_loading_without_waiting_for_first_snapshot(self):
        engine = {
            "count_pool_capacity": lambda *_args, **_kwargs: self.fail(
                "request thread must never build production capacity"
            ),
            "query_account_public_page": lambda *_args, **_kwargs: {},
            "load_mailbox_account_public_views": lambda *_args, **_kwargs: [],
        }
        with patch.object(app, "engine_or_none", return_value=engine), \
                patch.object(app, "effective_config", return_value={"mail": {}}), \
                patch.object(app, "_status_metrics"), \
                patch.object(app, "_STATUS_METRICS_CACHE", {}), \
                patch.object(app, "_STATUS_METRICS_UPDATED_AT", 0.0), \
                patch.object(app, "_STATUS_METRICS_REFRESHING", True), \
                patch.object(app, "_MAILBOX_ROWS_CACHE", []), \
                patch.object(app, "_MAILBOX_ROWS_CACHE_REFRESHING", False):
            result = json.loads(app.api_pool(mail_type="icloud_api").body)
        self.assertTrue(result["capacity_loading"])
        self.assertTrue(result["capacity_refreshing"])
        self.assertEqual(result["available"], 0)

    def test_five_saved_accounts_four_blocked_and_two_timeouts_have_distinct_counts(self):
        rows = [slot(index, state="used", registered=True, registration_state="complete") for index in range(5)]
        rows.extend(slot(index, state="used", registration_blocked=True) for index in range(5, 9))
        rows.extend(slot(index, state="failed", pickup_quarantined=True) for index in range(9, 11))
        self.assertEqual(app._mailbox_issue_counts(rows), {"unavailable": 0, "pending_check": 2, "verification_required": 4})
        self.assertEqual(app._unavailable_mailbox_count(rows), 0)

    def test_after_failed_addresses_are_deleted_only_saved_accounts_count_zero(self):
        rows = [slot(index, state="used", registered=True, registration_state="complete") for index in range(5)]
        self.assertEqual(app._mailbox_issue_counts(rows), {"unavailable": 0, "pending_check": 0, "verification_required": 0})

    def test_active_and_pending_accounts_are_not_candidates_for_deletion(self):
        rows = [slot(1, state="in_use", pickup_quarantined=True),
                slot(2, state="used", registered=True, registration_state="security_pending", pickup_quarantined=True),
                slot(3, state="failed", deleted=True)]
        self.assertEqual(app._mailbox_issue_counts(rows), {"unavailable": 0, "pending_check": 0, "verification_required": 0})

    def test_each_full_address_is_counted_once_in_its_most_specific_category(self):
        duplicate = slot(1, state="failed", pickup_quarantined=True, registration_blocked=True)
        rows = [slot(2, aliases=[duplicate]), duplicate,
                slot(3, state="cooldown"), slot(4, state="token_invalid"), slot(5, enabled=False)]
        self.assertEqual(app._mailbox_issue_counts(rows), {"unavailable": 2, "pending_check": 1, "verification_required": 1})

    def test_unconfirmed_failures_are_pending_review_instead_of_permanently_invalid(self):
        rows = [slot(1, state="failed", reason="unknown network failure"),
                slot(2, state="cooldown"), slot(3, state="used"),
                slot(4, state="pickup_pending"), slot(5, pickup_quarantined=True)]
        self.assertEqual(app._mailbox_issue_counts(rows), {"unavailable": 0, "pending_check": 5, "verification_required": 0})

    def test_confirmed_credential_and_ownership_errors_count_as_unavailable(self):
        reasons = ["pickup_unauthorized", "pickup_not_found", "pickup_invalid_url", "pickup_ownership_mismatch"]
        rows = [slot(index, state="failed", pickup_reason_code=reason) for index, reason in enumerate(reasons)]
        rows.extend([slot(4, state="token_invalid"), slot(5, enabled=False)])
        self.assertEqual(app._mailbox_issue_counts(rows), {"unavailable": 6, "pending_check": 0, "verification_required": 0})

    def test_hard_error_overrides_a_duplicate_temporary_delivery_state(self):
        temporary = slot(1, state="failed", pickup_quarantined=True)
        confirmed = slot(1, state="failed", pickup_reason_code="pickup_unauthorized")
        self.assertEqual(app._mailbox_issue_counts([slot(2, aliases=[temporary]), confirmed]),
                         {"unavailable": 1, "pending_check": 0, "verification_required": 0})

    def test_status_overrides_reserved_capacity_using_visible_mailbox_states(self):
        saved = [slot(index, state="used", registered=True, registration_state="complete") for index in range(5)]
        failed = [slot(index, state="used", registration_blocked=True) for index in range(5, 9)]
        failed.extend(slot(index, state="failed", pickup_quarantined=True) for index in range(9, 11))
        engine = {"count_pool_capacity": lambda *_args, **_kwargs: {"total": 9, "total_slots": 11, "available": 0},
                  "load_account_public_views": lambda *_args: [], "ACCOUNTS_FILE": "fixture.sqlite3",
                  "GROUPS_FILE": "fixture-groups.json", "list_groups": lambda *_args: [],
                  "count_accounts": lambda *_args: 5, "registration_metric_summary": lambda *_args: {},
                  "account_health_counts": lambda *_args: {}}
        with patch.object(app, "engine_or_none", return_value=engine), patch.object(app, "effective_config", return_value={}), patch.object(app, "reconcile_task_outcomes"), patch("mailbox_panel.list_icloud_mailboxes", return_value=saved + failed) as catalogue:
            result = json.loads(app.api_status().body)
        self.assertNotIn("status_error", result)
        self.assertEqual({key: result["pool"][key] for key in ("unavailable", "pending_check", "verification_required")},
                         {"unavailable": 0, "pending_check": 2, "verification_required": 4})
        self.assertEqual(result["pool"]["total_slots"], 11)
        self.assertEqual(result["account_count"], 5)
        catalogue.assert_called_once()

    def test_pool_and_status_agree_before_and_after_failed_addresses_are_deleted(self):
        saved = [slot(index, state="used", registered=True, registration_state="complete") for index in range(5)]
        failed = [slot(index, state="used", registration_blocked=True) for index in range(5, 9)]
        failed.extend(slot(index, state="failed", pickup_quarantined=True) for index in range(9, 11))
        engine = {"count_pool_capacity": lambda *_args, **_kwargs: {"total": 9, "total_slots": 11, "available": 0},
                  "load_account_public_views": lambda *_args: [], "ACCOUNTS_FILE": "fixture.sqlite3",
                  "GROUPS_FILE": "fixture-groups.json", "list_groups": lambda *_args: [],
                  "count_accounts": lambda *_args: 5, "registration_metric_summary": lambda *_args: {},
                  "account_health_counts": lambda *_args: {}}
        with patch.object(app, "engine_or_none", return_value=engine), patch.object(app, "effective_config", return_value={}), patch.object(app, "reconcile_task_outcomes"), patch("mailbox_panel.list_icloud_mailboxes") as catalogue:
            cases = [
                (saved + failed, {"unavailable": 0, "pending_check": 2, "verification_required": 4}),
                (saved, {"unavailable": 0, "pending_check": 0, "verification_required": 0}),
                (saved + [slot(11, state="token_invalid")], {"unavailable": 1, "pending_check": 0, "verification_required": 0}),
            ]
            for rows, expected in cases:
                catalogue.return_value = rows
                status = json.loads(app.api_status().body)
                self.assertEqual({key: status["pool"][key] for key in expected}, expected)
                for provider in [None, "auto", "icloud", "icloud_api"]:
                    with self.subTest(remaining=len(rows), provider=provider):
                        pool = json.loads(app.api_pool(mail_type=provider).body)
                        self.assertEqual({key: pool[key] for key in expected}, expected)
            catalogue.reset_mock()
            pool = json.loads(app.api_pool(mail_type="outlook_token").body)
            self.assertEqual(pool["unavailable"], 11)
            catalogue.assert_not_called()


if __name__ == "__main__":
    unittest.main()
