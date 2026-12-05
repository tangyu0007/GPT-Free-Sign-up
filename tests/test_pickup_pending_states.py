"""Pickup failures retain an exact-address review state without losing accounts."""
from __future__ import annotations

import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import mail
from common import mailbox_pickup_health as health

PRIMARY = "pickup-owner@icloud.com"
ALIAS = mail.split_mailbox_address(PRIMARY)
OTHER = "healthy-owner@icloud.com"
OTHER_ALIAS = mail.split_mailbox_address(OTHER)
CREDENTIAL = "https://pickup.example.invalid/pending-state-fixture"
REF = "icloud_api#1"
CONFIG = {"providers": [{"type": "icloud_api", "enable": True,
                         "mailboxes": "\n".join(f"{address}----{CREDENTIAL}" for address in [PRIMARY, OTHER])}]}


class PickupPendingStateTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.path = Path(self.directory.name)
        self.stack.enter_context(patch.object(mail, "STATE_FILE", self.path / "mailbox-state.json"))
        self.stack.enter_context(patch.object(health, "PICKUP_HEALTH_FILE", self.path / "pickup-health.json"))
        self.stack.enter_context(patch.dict(health._CACHE, {}, clear=True))
        self.stack.enter_context(patch.object(mail, "_known_mailbox_bindings", return_value={}))
        self.stack.enter_context(patch.object(mail, "reconcile_registered_mailbox_states", return_value=0))
        self.stack.enter_context(patch.object(mail, "_http_session", side_effect=AssertionError("Offline test forbids HTTP")))
        self.box = {"address": ALIAS, "provider": "icloud_api", "provider_ref": REF, "api_key": CREDENTIAL}
        mail._set_state(ALIAS, "in_use")

    def state(self, address=ALIAS):
        # Reloading the JSON through the real loader verifies restart durability.
        return mail._load_state().get(address)

    def quarantined(self, address=ALIAS):
        return health.pickup_health_quarantined(address, "icloud_api", REF, credential=CREDENTIAL)

    def capacity(self):
        return mail.count_pool_capacity(CONFIG, provider_type="icloud_api")

    def test_a_real_code_timeout_retains_review_state_and_exact_address_quarantine(self):
        mail.mark_mailbox_result(self.box, success=False, error="等待注册验证码超时")
        self.assertEqual(self.state()["state"], "pickup_pending")
        self.assertFalse(mail._entry_available(self.state()))
        self.assertTrue(self.quarantined())
        self.assertFalse(self.quarantined(PRIMARY))
        snapshot = health.pickup_health_snapshot()
        self.assertEqual(len(snapshot), 1)
        record = next(iter(snapshot.values()))
        self.assertEqual(record["email"], ALIAS)
        self.assertEqual(record["reason_code"], "code_wait_timeout")
        self.assertNotIn(CREDENTIAL, (self.path / "pickup-health.json").read_text(encoding="utf-8"))

    def test_missing_recipient_metadata_is_reviewable_without_quarantining_the_inbox(self):
        errors = [mail.PickupRecipientMetadataError("pickup_recipient_metadata_required: 缺少当前地址的真实收件人"),
                  "pickup_recipient_metadata_required: 邮件未返回真实收件人"]
        with patch.object(mail, "pickup_health_record_code_timeout", wraps=mail.pickup_health_record_code_timeout) as quarantine:
            for error in errors:
                with self.subTest(error_type=type(error).__name__):
                    mail.mark_mailbox_result(self.box, success=False, error=error)
                    self.assertEqual(self.state()["state"], "pickup_pending")
                    self.assertFalse(self.quarantined())
            quarantine.assert_not_called()
        self.assertFalse((self.path / "pickup-health.json").exists())

    def test_transient_pickup_http_errors_do_not_become_sticky_timeout_quarantines(self):
        with patch.object(mail, "pickup_health_record_code_timeout", wraps=mail.pickup_health_record_code_timeout) as quarantine, patch.object(mail, "_release_state", wraps=mail._release_state) as release:
            for status in [408, 429, 503]:
                with self.subTest(status=status):
                    mail.mark_mailbox_result(self.box, success=False, error=f"等待注册验证码超时；最近取件错误：HTTP {status}")
                    self.assertEqual(self.state()["state"], "pickup_pending")
                    self.assertFalse(self.quarantined())
            quarantine.assert_not_called()
            release.assert_not_called()

    def test_standard_timeout_code_with_service_failure_uses_the_same_review_path(self):
        # The public timeout classifier also recognizes this machine-readable form.
        error = "verification_code_timeout: latest pickup response HTTP 503"
        self.assertTrue(health.is_mailbox_code_timeout(error))
        mail.mark_mailbox_result(self.box, success=False, error=error)
        self.assertEqual(self.state()["state"], "pickup_pending")
        self.assertFalse(self.quarantined())

    def test_an_established_account_stays_used_for_every_later_otp_failure(self):
        box = {**self.box, "_registration_session_established": True}
        errors = ["等待补密码验证码超时", "等待补密码验证码超时；HTTP 503",
                  mail.PickupRecipientMetadataError("pickup_recipient_metadata_required: 等待完整邮件已到时限")]
        with patch.object(mail, "pickup_health_record_code_timeout", wraps=mail.pickup_health_record_code_timeout) as quarantine:
            for error in errors:
                with self.subTest(error_type=type(error).__name__):
                    mail.mark_mailbox_result(box, success=False, error=error)
                    self.assertEqual(self.state()["state"], "used")
                    self.assertFalse(self.quarantined())
            quarantine.assert_not_called()

    def test_pending_primary_does_not_disable_its_healthy_alias_or_another_inbox(self):
        mail._save_state({PRIMARY: {"state": "pickup_pending", "updated_at": "1970-01-01T00:00:00+00:00"}})
        result = self.capacity()
        self.assertFalse(mail._entry_available(self.state(PRIMARY)))
        self.assertNotIn(PRIMARY, result["emails"])
        self.assertEqual(set(result["emails"]), {ALIAS, OTHER_ALIAS})
        self.assertEqual(result["available"], 2)

    def test_pending_alias_does_not_disable_its_healthy_primary(self):
        mail.mark_mailbox_result(self.box, success=False, error="等待注册验证码超时")
        result = self.capacity()
        self.assertNotIn(ALIAS, result["emails"])
        self.assertEqual(set(result["emails"]), {PRIMARY, OTHER_ALIAS})
        self.assertEqual(result["available"], 2)

    def test_normal_worker_finalization_retains_pending_but_releases_live_reservations(self):
        mail._save_state({ALIAS: {"state": "pickup_pending"}, PRIMARY: {"state": "in_use"}})
        mail._release_state(ALIAS)
        mail._release_state(PRIMARY)
        self.assertEqual(self.state()["state"], "pickup_pending")
        self.assertIsNone(self.state(PRIMARY))

    def test_stop_cleanup_retains_pending_while_releasing_failed_and_active_siblings(self):
        mail._save_state({ALIAS: {"state": "pickup_pending"}, PRIMARY: {"state": "failed"}, OTHER: {"state": "in_use"}})
        changed = mail.release_all_in_use(include_failed=True)
        self.assertEqual(changed, 2)
        self.assertEqual(mail._load_state(), {ALIAS: {"state": "pickup_pending", "reason": "", "updated_at": ""}})

    def test_failed_cleanup_retains_pending_while_releasing_stale_siblings(self):
        mail._save_state({ALIAS: {"state": "pickup_pending"}, PRIMARY: {"state": "failed"},
                          OTHER: {"state": "in_use", "updated_at": "1970-01-01T00:00:00+00:00"}})
        changed = mail.release_failed_mailboxes(include_stale_in_use=True)
        self.assertEqual(changed, 2)
        self.assertEqual(self.state()["state"], "pickup_pending")
        self.assertEqual(set(mail._load_state()), {ALIAS})

    def test_other_provider_timeout_keeps_its_existing_failed_state_semantics(self):
        box = {"address": "legacy@example.invalid", "provider": "outlook_token", "provider_ref": "outlook_token#1",
               "refresh_token": "offline-fixture-refresh"}
        mail.mark_mailbox_result(box, success=False, error="等待注册验证码超时")
        self.assertEqual(self.state(box["address"])["state"], "failed")

    def test_explicit_single_address_restore_releases_only_that_pending_address(self):
        mail._save_state({ALIAS: {"state": "pickup_pending"}, OTHER: {"state": "pickup_pending"}})
        changed = mail.update_mailbox_states([ALIAS], action="release", states=["failed", "cooldown", "token_invalid", "pickup_pending"])
        self.assertEqual(changed, 1)
        self.assertIsNone(self.state(ALIAS))
        self.assertEqual(self.state(OTHER)["state"], "pickup_pending")


if __name__ == "__main__":
    unittest.main()
