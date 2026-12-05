from __future__ import annotations

import json
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
import mail
import mailbox_panel as panel
from fastapi import HTTPException
from common.mailbox_pickup_health import pickup_health_key
from common import mailbox_pickup_health as health

PRIMARY = "owner@icloud.com"
ALIAS = mail.split_mailbox_address(PRIMARY)
SECRET = "https://pickup.example.invalid/private-fixture-credential"
CFG = {"mail": {"providers": [
    {"type": "outlook_token", "mailboxes": "other@example.invalid----pw----client----token"},
    {"type": "icloud_api", "enable": True, "mailboxes": PRIMARY + "----" + SECRET},
]}}
REF = "icloud_api#2"


class MailboxPanelTests(unittest.TestCase):
    def rows(self, state=None, history=None, accounts=None, health=None):
        with patch.object(mail, "_load_state", return_value=state or {}), patch.object(panel, "registration_history", return_value=history or {}), patch("common.mailbox_pickup_health.pickup_health_snapshot", return_value=health or {}):
            return panel.list_icloud_mailboxes(CFG, accounts or [], ROOT / "engine")

    def test_only_icloud_primary_and_its_alias_are_listed_without_private_credentials(self):
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["email"], PRIMARY)
        self.assertEqual(rows[0]["aliases"][0]["email"], ALIAS)
        self.assertNotIn(SECRET, json.dumps(rows))
        self.assertNotIn("outlook_token", json.dumps(rows))
        self.assertFalse(rows[0]["aliases"][0]["has_usage_record"])

    def test_established_session_history_is_security_pending_rather_than_bad_mail(self):
        rows = self.rows(state={ALIAS: {"state": "failed", "reason": "等待补密码验证码超时"}}, history={ALIAS: {"session_established": True, "received": True, "error": "等待补密码验证码超时"}})
        alias = rows[0]["aliases"][0]
        self.assertTrue(alias["registered"])
        self.assertEqual(alias["state"], "used")
        self.assertEqual(alias["registration_state"], "security_pending")
        self.assertFalse(alias["can_restore"])
        self.assertIn("第二轮", alias["reason"])

    def test_initial_registration_timeout_remains_visible_and_can_be_restored(self):
        import hashlib
        health = {pickup_health_key(ALIAS, "icloud_api", REF): {"status": "timeout", "reason": "实际等待验证码超时", "credential_digest": hashlib.sha256(SECRET.encode()).hexdigest()}}
        rows = self.rows(state={ALIAS: {"state": "failed"}}, health=health)
        self.assertTrue(rows[0]["aliases"][0]["pickup_quarantined"])
        self.assertTrue(rows[0]["aliases"][0]["can_restore"])
        self.assertFalse(rows[0]["aliases"][0]["registered"])

    def test_supplier_outage_is_not_a_mailbox_deletion_candidate(self):
        rows = self.rows(state={ALIAS: {
            "state": "failed",
            "reason": "pickup_service_unavailable: 取件服务本轮请求均失败",
        }})
        self.assertEqual(rows[0]["aliases"][0]["issue_kind"], "supplier_unavailable")

    def test_reason_and_account_fields_cannot_leak_pickup_or_account_tokens(self):
        rows = self.rows(state={PRIMARY: {"state": "failed", "reason": "failed at " + SECRET}}, accounts=[{"email": PRIMARY, "access_token": "fixture-private-token", "registration_state": "security_pending"}])
        text = json.dumps(rows)
        self.assertNotIn(SECRET, text)
        self.assertNotIn("fixture-private-token", text)

    def test_alias_view_never_uses_the_primary_inbox_code_or_missing_recipient(self):
        provider = MagicMock()
        provider.is_pickup_url.return_value = True
        provider.request_pickup.return_value = {"messages": [
            {"subject": "Primary", "to": [PRIMARY], "code": "111111"},
            {"subject": "Alias", "to": [ALIAS], "code": "222222", "text": "<script>fixture</script>"},
            {"subject": "No recipient", "code": "333333"},
            {"subject": "Scoped only", "to": [ALIAS], "code": "444444", "_recipient_scope_only": True},
        ]}
        with patch.object(mail, "ICloudApiProvider", return_value=provider):
            result = panel.read_icloud_messages(CFG, ALIAS, REF)
        self.assertEqual([item["code"] for item in result["items"]], ["222222"])
        self.assertIn("收件人", result["note"])
        provider.close.assert_called_once()

    def test_foreign_mailbox_is_rejected_before_any_pickup_request(self):
        with patch.object(mail, "ICloudApiProvider") as provider:
            with self.assertRaises(ValueError):
                panel.read_icloud_messages(CFG, "foreign@example.invalid")
            provider.assert_not_called()

    def test_direct_recheck_releases_only_after_a_new_message_to_exact_address(self):
        provider = MagicMock()
        provider.is_pickup_url.return_value = True
        now = datetime.now(timezone.utc)
        older = (now - timedelta(minutes=30)).isoformat()
        newer = (now - timedelta(minutes=5)).isoformat()
        with tempfile.TemporaryDirectory() as directory, patch.object(
            health, "PICKUP_HEALTH_FILE", Path(directory) / "pickup.json",
        ), patch.object(mail, "ICloudApiProvider", return_value=provider):
            health.pickup_health_update([{
                "email": address, "provider_ref": REF, "credential": SECRET,
                "status": "timeout", "reason_code": "code_wait_timeout",
                "checked_at": (now - timedelta(minutes=10)).isoformat(),
            } for address in (PRIMARY, ALIAS)])
            provider.request_pickup.return_value = {"messages": [
                {"id": "old", "to": [ALIAS], "_recipient_explicit": True, "received_at": older},
                {"id": "sibling", "to": [PRIMARY], "_recipient_explicit": True, "received_at": newer},
                {"id": "scope-only", "to": [ALIAS], "received_at": newer},
            ]}
            self.assertFalse(panel.read_icloud_messages(CFG, ALIAS, REF, confirm_delivery=True)["quarantine_cleared"])
            provider.request_pickup.return_value["messages"].append({
                "id": "fresh", "to": [ALIAS], "_recipient_explicit": True, "received_at": newer,
            })
            self.assertTrue(panel.read_icloud_messages(CFG, ALIAS, REF, confirm_delivery=True)["quarantine_cleared"])
            self.assertFalse(health.pickup_health_quarantined(ALIAS, "icloud_api", REF, credential=SECRET))
            self.assertTrue(health.pickup_health_quarantined(PRIMARY, "icloud_api", REF, credential=SECRET))

    def test_restore_targets_only_one_address_and_credential_bound_record(self):
        with patch.object(mail, "update_mailbox_states") as release, patch("common.mailbox_pickup_health.pickup_health_update") as health:
            panel.restore_icloud_mailbox(CFG, ALIAS, REF)
        release.assert_called_once_with([ALIAS], action="release", states=["failed", "cooldown", "token_invalid", "pickup_pending"])
        self.assertEqual(health.call_args.args[0][0]["email"], ALIAS)
        self.assertEqual(health.call_args.args[0][0]["provider_ref"], REF)
        self.assertEqual(health.call_args.args[0][0]["reason_code"], "pickup_manual_restore")

    def test_registered_mailbox_cannot_be_released_into_new_registration(self):
        with patch.object(app.JOB, "snapshot", return_value={"running": False}), patch.object(app, "_icloud_mailbox_rows", return_value=[{"email": PRIMARY, "provider_ref": REF, "registered": True, "aliases": []}]), patch.object(panel, "restore_icloud_mailbox") as restore:
            with self.assertRaises(HTTPException) as error:
                app.api_icloud_restore(app.MailboxActionPayload(email=PRIMARY, provider_ref=REF))
            self.assertEqual(error.exception.status_code, 409)
            restore.assert_not_called()

    def test_search_matches_alias_and_paginates_primary_rows(self):
        row = {"email": PRIMARY, "state": "used", "aliases": [{"email": ALIAS, "state": "failed"}]}
        with patch.object(app, "_icloud_mailbox_rows", return_value=[row, {"email": "next@icloud.com", "state": "available", "aliases": []}]):
            result = json.loads(app.api_icloud_mailbox_list(q=ALIAS, state="all", page=1, page_size=1).body)
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["email"], PRIMARY)

    def test_mailbox_inventory_uses_the_indexed_mailbox_account_loader(self):
        lightweight = MagicMock(return_value=[{"email": PRIMARY}])
        filtered = MagicMock(return_value=[{"email": PRIMARY}])
        full = MagicMock()
        expected = [{"email": PRIMARY, "aliases": []}]
        with patch.object(app, "engine", return_value={
            "ACCOUNTS_FILE": ROOT / "fixture-accounts.sqlite3",
            "load_mailbox_account_recovery_views": lightweight,
            "load_mailbox_account_public_views": filtered,
            "load_account_public_views": full,
        }), patch.object(app, "effective_config", return_value=CFG), patch.object(
            panel, "icloud_primary_addresses", return_value=[PRIMARY],
        ), patch.object(panel, "list_icloud_mailboxes", return_value=expected):
            self.assertEqual(app._load_icloud_mailbox_rows(), expected)
        lightweight.assert_called_once_with([PRIMARY], ROOT / "fixture-accounts.sqlite3")
        filtered.assert_not_called()
        full.assert_not_called()

    def test_mailbox_inventory_reuses_the_first_completed_snapshot(self):
        expected = [{"email": PRIMARY, "aliases": []}]
        with app._MAILBOX_ROWS_CACHE_LOCK:
            app._MAILBOX_ROWS_CACHE = []
            app._MAILBOX_ROWS_CACHE_UPDATED_AT = 0.0
            app._MAILBOX_ROWS_CACHE_REFRESHING = False
        self.addCleanup(setattr, app, "_MAILBOX_ROWS_CACHE", [])
        with patch.object(app, "_load_icloud_mailbox_rows", return_value=expected) as loader:
            self.assertEqual(app._icloud_mailbox_rows(), expected)
            self.assertEqual(app._icloud_mailbox_rows(), expected)
        loader.assert_called_once()

    def test_parallel_recovery_workers_share_the_empty_inventory_build(self):
        expected = [{"email": PRIMARY, "aliases": []}]
        calls = []

        def load_once():
            calls.append(time.monotonic())
            time.sleep(0.08)
            return expected

        with app._MAILBOX_ROWS_CACHE_LOCK:
            app._MAILBOX_ROWS_CACHE = []
            app._MAILBOX_ROWS_CACHE_UPDATED_AT = 0.0
            app._MAILBOX_ROWS_CACHE_REFRESHING = False
        self.addCleanup(setattr, app, "_MAILBOX_ROWS_CACHE", [])
        with patch.object(app, "_load_icloud_mailbox_rows", side_effect=load_once):
            with ThreadPoolExecutor(max_workers=10) as executor:
                rows = list(executor.map(
                    lambda _index: app._icloud_mailbox_rows(), range(10),
                ))
        self.assertEqual(rows, [expected] * 10)
        self.assertEqual(len(calls), 1)

    def test_mailbox_frontend_coalesces_overlapping_inventory_requests(self):
        script = (ROOT / "web/mailboxes.js").read_text(encoding="utf-8")
        self.assertIn("if (loadPending)", script)
        self.assertIn("if (key !== activeLoadKey) loadQueued = true", script)
        self.assertIn("if (key !== loadKey()) { loadQueued = true; return; }", script)
        self.assertNotIn("const token = ++sequence", script)


if __name__ == "__main__":
    unittest.main()
