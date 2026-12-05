"""Mailbox group facets use the search scope, independent of page and filter."""
from __future__ import annotations

import copy
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app


def slot(email: str, **fields) -> dict:
    return {"email": email, "state": "available", "enabled": True, "registered": False,
            "aliases": [], **fields}


class MailboxFilterCountsTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            slot("owner@icloud.com", aliases=[slot("owner+used@icloud.com", state="used", registered=True)]),
            slot("busy@icloud.com", state="in_use", aliases=[
                slot("busy+pending@icloud.com", state="failed", issue_kind="pending_check", reason="recipient metadata"),
                slot("busy+other@icloud.com", state="pickup_pending", issue_kind="pending_check")]),
            slot("expired@icloud.com", state="token_invalid", issue_kind="unavailable"),
            slot("blocked@icloud.com", state="used", registration_blocked=True, issue_kind="verification_required"),
            slot("timeout@icloud.com", pickup_quarantined=True, issue_kind="pending_check"),
            slot("disabled@icloud.com", enabled=False, issue_kind="unavailable"),
            slot("saved@icloud.com", registered=True),
        ]
        patcher = patch.object(app, "_icloud_mailbox_rows", return_value=self.rows)
        patcher.start()
        self.addCleanup(patcher.stop)

    def request(self, **params):
        return json.loads(app.api_icloud_mailbox_list(page=params.pop("page", 1),
            page_size=params.pop("page_size", 10), **params).body)

    def test_facets_count_groups_once_and_support_overlapping_primary_alias_states(self):
        response = self.request(page_size=1)
        self.assertEqual(response["state_counts"], {"all": 7, "available": 1, "used": 2,
            "in_use": 1, "pending_check": 2, "unavailable": 2, "pickup_timeout": 1,
            "verification_required": 1, "failed": 2})
        self.assertEqual(len(response["items"]), 1)
        self.assertEqual(response["total"], 7)

    def test_each_button_total_matches_its_count_and_pagination_does_not_change_facets(self):
        baseline = self.request()["state_counts"]
        for state, count in baseline.items():
            with self.subTest(state=state):
                response = self.request(state=state, page_size=1)
                self.assertEqual(response["total"], count)
                self.assertEqual(response["state_counts"], baseline)
                if count > 1:
                    second = self.request(state=state, page=2, page_size=1)
                    self.assertEqual(second["state_counts"], baseline)
                    self.assertNotEqual(response["items"][0]["email"], second["items"][0]["email"])

    def test_search_matches_alias_or_reason_before_computing_all_facets(self):
        before = copy.deepcopy(self.rows)
        for query in ["BUSY+PENDING", "recipient metadata"]:
            with self.subTest(query=query):
                response = self.request(q=query, state="pending_check")
                self.assertEqual(response["total"], 1)
                self.assertEqual(response["state_counts"]["all"], 1)
                self.assertEqual(response["state_counts"]["pending_check"], 1)
                self.assertEqual(response["state_counts"]["failed"], 1)
                self.assertEqual(response["state_counts"]["available"], 0)
                self.assertEqual(response["items"][0]["email"], "busy@icloud.com")
        self.assertEqual(self.rows, before)

    def test_available_excludes_registered_disabled_quarantined_and_blocked_slots(self):
        response = self.request(state="available")
        self.assertEqual([row["email"] for row in response["items"]], ["owner@icloud.com"])
        self.assertEqual(response["state_counts"]["available"], 1)

    def test_empty_search_retains_all_zero_count_keys(self):
        response = self.request(q="does-not-exist")
        self.assertEqual(response["items"], [])
        self.assertEqual(response["total"], 0)
        self.assertEqual(len(response["state_counts"]), 9)
        self.assertTrue(all(value == 0 for value in response["state_counts"].values()))

    def test_supplier_outage_is_unavailable_without_entering_deletion_queue(self):
        rows = [slot(
            "supplier@icloud.com", state="pickup_pending",
            reason="pickup_service_unavailable: 取件服务无响应",
            issue_kind="supplier_unavailable",
        )]
        self.assertEqual(app._mailbox_issue_counts(rows), {
            "pending_check": 0, "verification_required": 0, "unavailable": 1,
        })
        with patch.object(app, "_icloud_mailbox_rows", return_value=rows):
            self.assertEqual(self.request(state="pending_check")["total"], 0)
            self.assertEqual(self.request(state="unavailable")["total"], 1)


if __name__ == "__main__":
    unittest.main()
