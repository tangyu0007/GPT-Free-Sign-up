"""Mailbox inventory and alias priority, isolated from live accounts and services."""
from __future__ import annotations

import hashlib
import json
import sys
import unittest
from contextlib import ExitStack, nullcontext
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
import mail
from common.mailbox_pickup_health import pickup_health_key

PRIMARY = "first@icloud.com"
SECONDARY = "second@icloud.com"
ALIAS = mail.split_mailbox_address(PRIMARY)
SECOND_ALIAS = mail.split_mailbox_address(SECONDARY)
CREDENTIAL = "https://pickup.example.invalid/fixture-only"
CONFIG = {"mail": {"providers": [
    {"type": "icloud_api", "enable": True, "mailboxes": "\n".join(f"{email}----{CREDENTIAL}" for email in [PRIMARY, SECONDARY])},
    {"type": "outlook_token", "mailboxes": "other@example.invalid----fixture----fixture----fixture"},
]}}


class MailboxCapacityTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.state = {}
        self.health = {}
        self.known = self.stack.enter_context(patch.object(mail, "_known_mailbox_bindings", return_value={}))
        self.stack.enter_context(patch.object(mail, "reconcile_registered_mailbox_states", return_value=0))
        self.stack.enter_context(patch.object(mail, "_load_state", return_value=self.state))
        self.stack.enter_context(patch.object(mail, "pickup_health_snapshot", return_value=self.health))

    def capacity(self, **kwargs):
        return mail.count_pool_capacity(CONFIG["mail"], provider_type="icloud_api", **kwargs)

    def quarantine(self, email):
        self.health[pickup_health_key(email, "icloud_api", "icloud_api#1")] = {
            "email": email, "status": "timeout", "reason_code": "code_wait_timeout",
            "credential_digest": hashlib.sha256(CREDENTIAL.encode()).hexdigest(),
        }

    def status(self):
        capacity = MagicMock(wraps=mail.count_pool_capacity)
        engine = {"count_pool_capacity": capacity, "list_groups": lambda _path: [],
                  "GROUPS_FILE": "fixture-groups.json", "ACCOUNTS_FILE": "fixture-accounts.sqlite3",
                  "load_account_public_views": lambda *_: [],
                  "count_accounts": lambda _path: 17, "account_health_counts": lambda _path: {},
                  "registration_metric_summary": lambda _path: {"average_elapsed_seconds": 12.5, "duration_samples": 2, "average_traffic_bytes": 1024, "traffic_samples": 2}}
        with patch.object(app, "engine_or_none", return_value=engine), patch.object(app, "effective_config", return_value=CONFIG), patch("mailbox_panel.registration_history", return_value={}), patch("common.mailbox_pickup_health.pickup_health_snapshot", return_value=self.health):
            result = json.loads(app.api_status().body)
        capacity.assert_called_once_with(CONFIG["mail"], provider_type="icloud_api")
        self.assertNotIn("status_error", result)
        return result

    def test_each_inbox_alias_precedes_its_own_primary_in_batch_inventory(self):
        result = self.capacity()
        self.assertEqual(result["emails"], [ALIAS, SECOND_ALIAS])
        self.assertEqual(result["primary_available"], 0)
        self.assertEqual(result["split_available"], 2)
        self.assertEqual(result["available"], 2)
        self.assertEqual(result["total_slots"], 4)

    def test_used_aliases_are_skipped_and_primaries_remain_available(self):
        self.state.update({ALIAS: {"state": "used"}, SECOND_ALIAS: {"state": "used"}})
        self.assertEqual(self.capacity()["emails"], [PRIMARY, SECONDARY])

    def test_quarantined_aliases_are_not_returned_or_restored_by_priority(self):
        self.quarantine(ALIAS)
        self.quarantine(SECOND_ALIAS)
        result = self.capacity()
        self.assertEqual(result["emails"], [PRIMARY, SECONDARY])
        self.assertEqual(result["split_available"], 0)
        self.assertEqual(len(self.health), 2)

    def test_only_explicit_existing_login_can_retry_a_quarantined_mailbox(self):
        self.state[PRIMARY] = {"state": "used"}
        self.quarantine(PRIMARY)
        with (
            patch.object(mail, "_load_state_unlocked", return_value=self.state),
            patch.object(mail, "_save_state_unlocked"),
            patch.object(mail, "_with_state_file_lock", side_effect=nullcontext),
        ):
            with self.assertRaisesRegex(RuntimeError, "收码超时"):
                mail.create_mailbox(
                    CONFIG["mail"], PRIMARY,
                    provider_type="icloud_api", allow_used=True,
                )
            mailbox = mail.create_mailbox(
                CONFIG["mail"], PRIMARY,
                provider_type="icloud_api", allow_used=True,
                allow_quarantined_existing=True,
            )
        self.assertEqual(mailbox["address"], PRIMARY)
        self.assertEqual(self.state[PRIMARY]["state"], "in_use")

    def test_registered_alias_is_never_reallocated(self):
        self.known.return_value = {ALIAS: "registered_account"}
        self.assertEqual(self.capacity()["emails"], [PRIMARY, SECOND_ALIAS])

    def test_registered_primary_is_overlaid_without_waiting_for_state_reconciliation(self):
        self.known.return_value = {PRIMARY: "registered_account"}
        result = self.capacity()
        self.assertNotIn(PRIMARY, result["emails"])
        self.assertIn(ALIAS, result["emails"])
        self.assertEqual(self.state, {})

    def test_live_alias_reservation_hides_every_sibling_until_it_finishes(self):
        self.state[ALIAS] = {
            "state": "in_use",
            "updated_at": "2099-01-01 00:00:00+0800",
        }
        with patch.object(
            mail,
            "_mailbox_live_reservation_bases",
            wraps=mail._mailbox_live_reservation_bases,
        ) as build_index:
            result = self.capacity()
        self.assertEqual(result["emails"], [SECOND_ALIAS])
        self.assertEqual(result["available"], 1)
        self.assertEqual(build_index.call_count, 1)

    def test_completed_alias_promotes_its_primary_without_waiting_for_other_inboxes(self):
        self.state[ALIAS] = {"state": "used"}
        result = self.capacity()
        self.assertEqual(result["emails"], [PRIMARY, SECOND_ALIAS])
        self.assertEqual(result["available"], 2)

    def test_explicit_primary_request_stays_exact(self):
        result = self.capacity(fixed_email=PRIMARY)
        self.assertEqual(result["emails"], [PRIMARY])
        self.assertEqual(result["fixed_email_mode"], "exact_primary")

    def test_auto_retry_reservation_is_hidden_from_main_pool_and_exactly_claimable(self):
        self.state[ALIAS] = {
            "state": mail.AUTO_RETRY_RESERVED_STATE,
            "reason": "auto_retry_reserved:pending_check",
        }
        foreground = self.capacity()
        self.assertNotIn(ALIAS, foreground["emails"])
        retry_mail = {
            **CONFIG["mail"],
            "_retry_reserved_email": ALIAS,
        }
        background = mail.count_pool_capacity(
            retry_mail,
            provider_type="icloud_api",
            fixed_email=ALIAS,
            fixed_alias_count=1,
        )
        self.assertEqual(background["emails"], [ALIAS])
        self.assertEqual(background["available"], 1)
        self.assertEqual(background["fixed_email_mode"], "exact_alias")

    def test_status_uses_only_icloud_and_counts_accounts_from_the_library(self):
        result = self.status()
        self.assertEqual(result["pool"]["primary_available"], 0)
        self.assertEqual(result["pool"]["split_available"], 2)
        self.assertEqual(result["pool"]["total_slots"], 4)
        self.assertEqual(result["pool"]["unavailable"], 0)
        self.assertEqual(result["pool"]["pending_check"], 0)
        self.assertEqual(result["pool"]["verification_required"], 0)
        self.assertEqual(result["account_count"], 17)
        self.assertEqual(result["registration_averages"]["average_elapsed_seconds"], 12.5)

    def test_used_and_quarantined_unregistered_alias_is_one_pending_review_address(self):
        self.state[ALIAS] = {"state": "used"}
        self.quarantine(ALIAS)
        result = self.status()["pool"]
        self.assertEqual(result["primary_available"], 1)
        self.assertEqual(result["split_available"], 1)
        self.assertEqual(result["unavailable"], 0)
        self.assertEqual(result["pending_check"], 1)
        self.assertEqual(result["verification_required"], 0)

    def test_empty_inventory_has_no_negative_or_unknown_counts(self):
        result = app._pool_summary({})
        for key in ["primary_available", "split_available", "unavailable", "available", "total_slots"]:
            self.assertEqual(result[key], 0)


if __name__ == "__main__":
    unittest.main()
