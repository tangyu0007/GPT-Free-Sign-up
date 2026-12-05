"""Exact-address removal preserves sibling accounts and their inbox credentials."""
from __future__ import annotations

import copy
import json
import sys
import unittest
from contextlib import ExitStack, nullcontext
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import mail
import mailbox_panel as panel

PRIMARY = "removed-owner@icloud.com"
ALIAS = mail.split_mailbox_address(PRIMARY)
OTHER = "retained-owner@icloud.com"
OTHER_ALIAS = mail.split_mailbox_address(OTHER)
CREDENTIAL = "https://pickup.example.invalid/deletion-fixture"
CONFIG = {"mail": {"providers": [{
    "type": "icloud_api", "enable": True,
    "mailboxes": "\n".join(f"{address}----{CREDENTIAL}" for address in [PRIMARY, OTHER]),
}]}}


def deleted():
    return {"state": "used", "deleted": True, "reason": "user_deleted_mailbox"}


class DeletedMailboxTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.state = {}
        self.history = {}
        self.known = self.stack.enter_context(patch.object(mail, "_known_mailbox_bindings", return_value={}))
        self.stack.enter_context(patch.object(mail, "reconcile_registered_mailbox_states", return_value=0))
        self.stack.enter_context(patch.object(mail, "_load_state", return_value=self.state))
        self.stack.enter_context(patch.object(mail, "_load_state_unlocked", return_value=self.state))
        self.saved = self.stack.enter_context(patch.object(mail, "_save_state_unlocked"))
        # The allocator must never lock or write the real mailbox-state file.
        self.stack.enter_context(patch.object(mail, "_with_state_file_lock", side_effect=nullcontext))
        self.stack.enter_context(patch.object(mail, "pickup_health_snapshot", return_value={}))
        self.stack.enter_context(patch.object(mail, "pickup_health_quarantined", return_value=False))
        self.stack.enter_context(patch("common.mailbox_pickup_health.pickup_health_snapshot", return_value={}))
        self.stack.enter_context(patch.object(panel, "registration_history", return_value=self.history))

    def provider(self):
        provider = object.__new__(mail.ICloudApiProvider)
        provider.pool = [{"email": PRIMARY, "api_key": CREDENTIAL}]
        provider.name = "icloud_api"
        provider.label = "Deletion fixture"
        provider.provider_ref = "icloud_api#1"
        provider.api_base = "https://pickup.example.invalid"
        return provider

    def capacity(self, **kwargs):
        return mail.count_pool_capacity(CONFIG["mail"], provider_type="icloud_api", **kwargs)

    def rows(self, accounts=()):
        return panel.list_icloud_mailboxes(CONFIG, list(accounts), ROOT / "engine")

    def test_deleted_marker_rejects_even_an_otherwise_available_entry(self):
        self.assertFalse(mail._entry_available({"state": "available", "deleted": True}))
        self.assertTrue(mail._entry_available({"state": "available"}))

    def test_allow_used_never_reallocates_a_deleted_address(self):
        self.state[ALIAS] = deleted()
        before = copy.deepcopy(self.state)
        for allow_used in [False, True]:
            with self.subTest(allow_used=allow_used):
                with self.assertRaisesRegex(RuntimeError, "slot unavailable"):
                    self.provider().create_mailbox(ALIAS, allow_used=allow_used)
        self.assertEqual(self.state, before)
        self.saved.assert_not_called()

    def test_successful_alias_keeps_shared_credentials_after_primary_removal(self):
        self.state.update({PRIMARY: deleted(), ALIAS: {"state": "used"}})
        mailbox = self.provider().create_mailbox(ALIAS, allow_used=True)
        self.assertEqual(mailbox["address"], ALIAS)
        self.assertEqual(mailbox["login_address"], PRIMARY)
        self.assertEqual(mailbox["api_key"], CREDENTIAL)
        self.assertEqual(mailbox["provider_ref"], "icloud_api#1")
        self.assertEqual(self.state[PRIMARY], deleted())
        self.assertEqual(self.state[ALIAS]["state"], "in_use")

    def test_live_sibling_otp_transaction_blocks_exact_primary_allocation(self):
        self.state[ALIAS] = {
            "state": "in_use",
            "updated_at": "2099-01-01 00:00:00+0800",
        }
        with self.assertRaisesRegex(RuntimeError, "slot unavailable"):
            self.provider().create_mailbox(PRIMARY)
        self.assertNotIn(PRIMARY, self.state)

    def test_primary_becomes_claimable_after_alias_transaction_finishes(self):
        self.state[ALIAS] = {"state": "used"}
        mailbox = self.provider().create_mailbox(PRIMARY)
        self.assertEqual(mailbox["address"], PRIMARY)
        self.assertEqual(self.state[PRIMARY]["state"], "in_use")

    def test_worker_release_preserves_deleted_primary_and_releases_its_live_sibling(self):
        self.state.update({PRIMARY: deleted(), ALIAS: {"state": "in_use"}})
        mail._release_state(PRIMARY, any_state=True)
        self.assertEqual(self.state[PRIMARY], deleted())
        self.saved.assert_not_called()
        mail._release_state(ALIAS, any_state=True)
        self.assertNotIn(ALIAS, self.state)
        self.assertEqual(self.state[PRIMARY], deleted())
        self.saved.assert_called_once()

    def test_panel_release_and_bulk_release_never_remove_a_deleted_tombstone(self):
        self.state.update({PRIMARY: deleted(), ALIAS: {"state": "failed"}, OTHER: {"state": "failed"}})
        changed = mail.update_mailbox_states([PRIMARY, ALIAS], action="release", states=["used", "failed"])
        self.assertEqual(changed, 1)
        self.assertEqual(self.state[PRIMARY], deleted())
        self.assertNotIn(ALIAS, self.state)
        self.assertEqual(self.state[OTHER]["state"], "failed")
        # Empty address selection is the existing "release every matching row" API.
        changed = mail.update_mailbox_states([], action="release")
        self.assertEqual(changed, 1)
        self.assertEqual(self.state, {PRIMARY: deleted()})
        self.assertEqual(self.saved.call_count, 2)

    def test_capacity_counts_only_retained_primary_and_successful_sibling_alias(self):
        self.state.update({PRIMARY: deleted(), ALIAS: {"state": "used"}, OTHER_ALIAS: deleted()})
        self.known.return_value = {ALIAS: "registered_account"}
        result = self.capacity()
        self.assertEqual(result["total"], 2)  # Both inbox credentials are retained.
        self.assertEqual(result["total_slots"], 2)
        self.assertEqual(result["available"], 1)
        self.assertEqual(result["primary_available"], 1)
        self.assertEqual(result["split_available"], 0)
        self.assertEqual(result["split_total"], 1)
        self.assertEqual(result["split_used"], 1)
        self.assertEqual(result["used"], 0)
        self.assertEqual(result["emails"], [OTHER])

    def test_explicit_deleted_address_has_no_registration_capacity(self):
        self.state.update({PRIMARY: deleted(), OTHER_ALIAS: deleted()})
        for address in [PRIMARY, OTHER_ALIAS]:
            with self.subTest(address=address):
                result = self.capacity(fixed_email=address)
                self.assertEqual(result["emails"], [])
                self.assertEqual(result["available"], 0)
                self.assertEqual(result["total_slots"], 0)
                self.assertEqual(result["split_total"], 0)

    def test_deleted_generated_alias_cannot_reappear_from_saved_history(self):
        self.state[ALIAS] = deleted()
        self.history[ALIAS] = {"session_established": True, "received": True}
        rows = self.rows()
        addresses = {slot["email"] for row in rows for slot in [row, *row["aliases"]]}
        self.assertNotIn(ALIAS, addresses)
        self.assertIn(PRIMARY, addresses)
        self.assertIn(OTHER_ALIAS, addresses)

    def test_deleted_primary_promotes_saved_alias_without_exposing_credentials(self):
        self.state[PRIMARY] = deleted()
        account = {"email": ALIAS, "registration_state": "complete", "has_password": True,
                   "has_totp": True, "has_access_token": True, "session_token": "private-session-fixture"}
        rows = self.rows(accounts=[account])
        promoted = next(row for row in rows if row["email"] == ALIAS)
        self.assertTrue(promoted["is_alias"])
        self.assertTrue(promoted["registered"])
        self.assertTrue(promoted["account_saved"])
        self.assertEqual(promoted["registration_state"], "complete")
        self.assertEqual(promoted["provider_ref"], "icloud_api#1")
        self.assertEqual(promoted["aliases"], [])
        serialized = json.dumps(rows)
        self.assertNotIn(PRIMARY + '"', serialized)
        self.assertNotIn(CREDENTIAL, serialized)
        self.assertNotIn("private-session-fixture", serialized)
        self.assertIn(OTHER, serialized)

    def test_group_with_every_address_deleted_is_absent_from_the_list(self):
        self.state.update({PRIMARY: deleted(), ALIAS: deleted()})
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["email"], OTHER)
        self.assertEqual(rows[0]["aliases"][0]["email"], OTHER_ALIAS)


if __name__ == "__main__":
    unittest.main()
