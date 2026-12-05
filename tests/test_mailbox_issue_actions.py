"""Explicit mailbox maintenance preserves accounts and full-address ownership."""
from __future__ import annotations

import copy
import hashlib
import json
import os
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
import mail
import mailbox_panel as panel
from common import mailbox_pickup_health as health
from common import account_store
from fastapi import HTTPException

PRIMARY = "protected-owner@icloud.com"
ALIAS = mail.split_mailbox_address(PRIMARY)
OTHER = "password-checkpoint@icloud.com"
OTHER_ALIAS = mail.split_mailbox_address(OTHER)
BUSY = "busy-owner@icloud.com"
BUSY_ALIAS = mail.split_mailbox_address(BUSY)
REF = "icloud_api#1"
CREDENTIAL = "https://pickup.example.invalid/issue-action-fixture"
CFG = {"mail": {"providers": [{"type": "icloud_api", "enable": True,
    "mailboxes": "\n".join(f"{email}----{CREDENTIAL}" for email in [PRIMARY, OTHER, BUSY])}]}}


class MailboxIssueActionTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        directory = self.stack.enter_context(tempfile.TemporaryDirectory())
        self.path = Path(directory)
        self.state_path = self.path / "mailbox-state.json"
        self.health_path = self.path / "mailbox-health.json"
        self.backups = self.path / "issue-action-backups"
        self.stack.enter_context(patch.object(mail, "STATE_FILE", self.state_path))
        self.stack.enter_context(patch.object(health, "PICKUP_HEALTH_FILE", self.health_path))
        self.stack.enter_context(patch.object(panel, "registration_history", return_value={}))
        self.accounts = [
            {"email": PRIMARY, "registration_state": "complete", "has_password": True, "has_access_token": True},
            {"email": OTHER, "registration_state": "registration_incomplete", "has_password": True},
        ]
        self.original_cfg = copy.deepcopy(CFG)

    def state(self, values):
        mail._save_state(values)

    def timeout(self, email, credential=CREDENTIAL, status="timeout", reason="code_wait_timeout"):
        health.pickup_health_update([{"email": email, "provider_type": "icloud_api", "provider_ref": REF,
            "credential": credential, "status": status, "reason_code": reason}])

    def action(self, action, **kwargs):
        return panel.act_on_mailbox_issues(CFG, self.accounts, self.path / "engine", action=action,
            backup_root=self.backups, **kwargs)

    def test_release_resets_only_pending_address_and_its_matching_quarantine(self):
        self.state({PRIMARY: {"state": "used"}, ALIAS: {"state": "pickup_pending", "reason": "metadata missing"},
                    OTHER: {"state": "failed"}, OTHER_ALIAS: {"state": "used", "reason": "existing_account_mfa_credentials_missing"},
                    BUSY: {"state": "in_use"}, BUSY_ALIAS: {"state": "used", "deleted": True}})
        self.timeout(ALIAS)
        self.timeout(PRIMARY)
        before = mail._load_state()
        original_health = health.pickup_health_for(PRIMARY, "icloud_api", REF)
        result = self.action("release")
        after = mail._load_state()
        self.assertEqual(result["released"], 1)
        self.assertEqual(result["deleted"], 0)
        self.assertEqual(result["skipped"], 1)  # Official MFA is not releasable.
        self.assertNotIn(ALIAS, after)
        self.assertEqual({key: value for key, value in before.items() if key != ALIAS}, after)
        self.assertEqual(health.pickup_health_for(PRIMARY, "icloud_api", REF), original_health)
        cleared = health.pickup_health_for(ALIAS, "icloud_api", REF)
        self.assertEqual(cleared["status"], "pending_live_test")
        self.assertEqual(cleared["reason_code"], "pickup_manual_restore")
        self.assertTrue(cleared.get("manual_restored_at"))
        self.assertEqual(CFG, self.original_cfg)

    def test_password_only_accounts_and_active_reservations_are_never_released_or_deleted(self):
        self.state({PRIMARY: {"state": "failed"}, OTHER: {"state": "pickup_pending"},
                    BUSY: {"state": "in_use"}})
        self.timeout(PRIMARY)
        self.timeout(OTHER)
        self.timeout(BUSY)
        before_state, before_health = self.state_path.read_bytes(), self.health_path.read_bytes()
        for action in ["release", "delete"]:
            result = self.action(action)
            self.assertEqual(result["released"], 0)
            self.assertEqual(result["deleted"], 0)
            self.assertEqual(self.state_path.read_bytes(), before_state)
            self.assertEqual(self.health_path.read_bytes(), before_health)
        self.assertFalse(self.backups.exists())

    def test_unknown_used_address_and_official_verification_are_skipped_on_release(self):
        self.state({ALIAS: {"state": "used", "reason": "unconfirmed old reservation"},
                    OTHER_ALIAS: {"state": "used", "reason": "registration_identity_verification_required"}})
        before = self.state_path.read_bytes()
        result = self.action("release")
        self.assertEqual(result["released"], 0)
        self.assertEqual(result["skipped"], 2)
        self.assertEqual(self.state_path.read_bytes(), before)

    def test_delete_marks_full_addresses_but_preserves_sibling_credentials_and_accounts(self):
        self.state({PRIMARY: {"state": "used", "provider_ref": REF},
                    ALIAS: {"state": "pickup_pending", "provider_ref": REF, "label": "retained metadata"},
                    OTHER_ALIAS: {"state": "used", "reason": "existing_account_mfa_credentials_missing"}})
        before_accounts = copy.deepcopy(self.accounts)
        result = self.action("delete")
        state = mail._load_state()
        self.assertEqual(result["deleted"], 2)
        for address in [ALIAS, OTHER_ALIAS]:
            self.assertTrue(state[address]["deleted"])
            self.assertEqual(state[address]["state"], "used")
            self.assertEqual(state[address]["reason"], "user_deleted_mailbox")
            self.assertTrue(state[address]["deleted_at"])
        self.assertEqual(state[ALIAS]["label"], "retained metadata")
        self.assertFalse(state[PRIMARY].get("deleted"))
        self.assertEqual(self.accounts, before_accounts)
        self.assertEqual(CFG, self.original_cfg)
        slots = [slot for row in panel.list_icloud_mailboxes(CFG, self.accounts, self.path / "engine") for slot in [row, *row["aliases"]]]
        self.assertNotIn(ALIAS, {slot["email"] for slot in slots})
        self.assertIn(PRIMARY, {slot["email"] for slot in slots})

    def test_automatic_delete_targets_only_the_exhausted_full_address(self):
        self.state({ALIAS: {"state": "pickup_pending"},
                    BUSY_ALIAS: {"state": "pickup_pending"}})
        result = self.action(
            "delete",
            only_emails={ALIAS},
            deletion_reason="auto_retry_exhausted_after_3",
        )
        state = mail._load_state()
        self.assertEqual(result["deleted"], 1)
        self.assertTrue(state[ALIAS]["deleted"])
        self.assertEqual(state[ALIAS]["reason"], "auto_retry_exhausted_after_3")
        self.assertFalse(state[BUSY_ALIAS].get("deleted"))
        manifest = json.loads(
            (next(self.backups.iterdir()) / "action.json").read_text(encoding="utf-8")
        )
        self.assertEqual(manifest["emails"], [ALIAS])
        self.assertEqual(manifest["reason"], "auto_retry_exhausted_after_3")

    def test_exhausted_account_recycle_preserves_account_and_sibling_mailbox(self):
        self.state({PRIMARY: {"state": "used", "provider_ref": REF},
                    ALIAS: {"state": "available", "provider_ref": REF}})
        before_accounts = copy.deepcopy(self.accounts)
        result = panel.recycle_exhausted_account_mailbox(
            CFG,
            self.accounts,
            self.path / "engine",
            email=PRIMARY,
            backup_root=self.backups,
        )
        state = mail._load_state()
        self.assertTrue(result["recycled"])
        self.assertTrue(state[PRIMARY]["deleted"])
        self.assertEqual(state[PRIMARY]["reason"], "secondary_recovery_exhausted_after_3")
        self.assertFalse(state[ALIAS].get("deleted"))
        self.assertEqual(self.accounts, before_accounts)
        self.assertIn(CREDENTIAL, json.dumps(CFG))

        again = panel.recycle_exhausted_account_mailbox(
            CFG,
            self.accounts,
            self.path / "engine",
            email=PRIMARY,
            backup_root=self.backups,
        )
        self.assertTrue(again["recycled"])
        self.assertTrue(again["already_recycled"])

    def test_identity_terminal_recycle_preserves_saved_account_with_distinct_reason(self):
        self.state({PRIMARY: {"state": "used", "provider_ref": REF},
                    ALIAS: {"state": "available", "provider_ref": REF}})
        before_accounts = copy.deepcopy(self.accounts)
        result = panel.recycle_exhausted_account_mailbox(
            CFG,
            self.accounts,
            self.path / "engine",
            email=PRIMARY,
            backup_root=self.backups,
            deletion_reason="identity_verification_required",
        )
        state = mail._load_state()
        self.assertTrue(result["recycled"])
        self.assertTrue(state[PRIMARY]["deleted"])
        self.assertEqual(state[PRIMARY]["reason"], "identity_verification_required")
        self.assertFalse(state[ALIAS].get("deleted"))
        self.assertEqual(self.accounts, before_accounts)

    def test_unapproved_terminal_reason_still_protects_saved_account(self):
        self.state({PRIMARY: {"state": "used", "provider_ref": REF}})
        result = panel.act_on_mailbox_issues(
            CFG,
            self.accounts,
            self.path / "engine",
            action="delete",
            backup_root=self.backups,
            only_emails={PRIMARY},
            include_all_selected=True,
            exhausted_account_emails={PRIMARY},
            deletion_reason="plain_http_403",
        )
        self.assertEqual(result["deleted"], 0)
        self.assertFalse(mail._load_state()[PRIMARY].get("deleted"))

    def test_exhausted_orphan_recycles_without_current_cdk_credential(self):
        orphan = "removed-by-cdk-replacement@icloud.com"
        orphan_accounts = [{
            "email": orphan,
            "registration_state": "security_pending",
            "has_password": True,
        }]
        before_accounts = copy.deepcopy(orphan_accounts)
        self.state({orphan: {
            "state": "used",
            "provider_ref": "legacy-icloud-ref",
            "label": "preserved audit field",
        }})

        result = panel.recycle_exhausted_account_mailbox(
            CFG,
            orphan_accounts,
            self.path / "engine",
            email=orphan,
            backup_root=self.backups,
            provider_ref="icloud_api#9",
        )

        self.assertTrue(result["recycled"])
        self.assertTrue(result["orphaned"])
        state = mail._load_state()[orphan]
        self.assertTrue(state["deleted"])
        self.assertEqual(state["state"], "used")
        self.assertEqual(state["reason"], "secondary_recovery_exhausted_after_3")
        self.assertEqual(state["provider_ref"], "icloud_api#9")
        self.assertEqual(state["label"], "preserved audit field")
        self.assertEqual(orphan_accounts, before_accounts)
        recycled = panel.list_recycled_icloud_mailboxes(CFG)
        item = next(row for row in recycled if row["email"] == orphan)
        self.assertFalse(item["restorable"])
        backup = next(self.backups.iterdir())
        manifest = json.loads((backup / "action.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["emails"], [orphan])
        self.assertEqual(manifest["action"], "delete_orphaned_exhausted_mailbox")

    def test_configured_in_use_mailbox_is_never_force_recycled(self):
        self.state({PRIMARY: {"state": "in_use", "provider_ref": REF}})
        result = panel.recycle_exhausted_account_mailbox(
            CFG,
            self.accounts,
            self.path / "engine",
            email=PRIMARY,
            backup_root=self.backups,
            provider_ref=REF,
        )
        self.assertFalse(result["recycled"])
        self.assertEqual(result["deleted"], 0)
        self.assertFalse(mail._load_state()[PRIMARY].get("deleted"))
        self.assertFalse(self.backups.exists())

    def test_generic_delete_still_cannot_recycle_a_saved_account(self):
        self.state({PRIMARY: {"state": "used", "provider_ref": REF}})
        result = self.action(
            "delete",
            only_emails={PRIMARY},
            include_all_selected=True,
            deletion_reason="user_deleted_mailbox",
        )
        self.assertEqual(result["deleted"], 0)
        self.assertFalse(mail._load_state()[PRIMARY].get("deleted"))

    def test_recycle_bin_lists_deleted_address_without_credential_and_restores_it(self):
        self.state({ALIAS: {
            "state": "used", "deleted": True,
            "reason": "auto_retry_exhausted_after_3",
            "deleted_at": "2026-11-20T01:02:03Z",
            "provider_ref": REF,
        }})
        with patch.object(panel, "_catalogue", wraps=panel._catalogue) as catalogue, \
                patch.object(panel, "_resolve", side_effect=AssertionError(
                    "recycle listing must not rescan the catalogue per address"
                )) as resolve:
            items = panel.list_recycled_icloud_mailboxes(CFG)
        catalogue.assert_called_once()
        resolve.assert_not_called()
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["email"], ALIAS)
        self.assertTrue(items[0]["is_alias"])
        self.assertTrue(items[0]["restorable"])
        self.assertNotIn(CREDENTIAL, json.dumps(items, ensure_ascii=False))

        result = panel.restore_recycled_icloud_mailbox(CFG, ALIAS, REF)
        self.assertEqual(result["restored"], 1)
        self.assertEqual(result["mailbox_requeued"], 1)
        restored_state = mail._load_state()[ALIAS]
        self.assertEqual(restored_state["state"], "pickup_pending")
        self.assertEqual(restored_state["reason"], "recycle_restore_scheduled_review")
        self.assertFalse(restored_state.get("deleted"))
        restored_health = health.pickup_health_for(ALIAS, "icloud_api", REF)
        self.assertEqual(restored_health["status"], "pending_live_test")
        self.assertEqual(restored_health["reason_code"], "pickup_manual_restore")
        self.assertEqual(panel.list_recycled_icloud_mailboxes(CFG), [])
        rows = panel.list_icloud_mailboxes(CFG, self.accounts, self.path / "engine")
        alias = next(slot for row in rows for slot in row.get("aliases", []) if slot["email"] == ALIAS)
        self.assertEqual(alias["issue_kind"], "pending_check")

    def test_bulk_recycle_restore_commits_state_and_health_once(self):
        self.state({
            PRIMARY: {
                "state": "used", "deleted": True,
                "reason": "auto_retry_exhausted_after_3", "provider_ref": REF,
            },
            ALIAS: {
                "state": "used", "deleted": True,
                "reason": "auto_retry_exhausted_after_3", "provider_ref": REF,
            },
        })
        items = [
            {"email": PRIMARY, "provider_ref": REF},
            {"email": ALIAS, "provider_ref": REF},
        ]
        with patch.object(mail, "_save_state_unlocked", wraps=mail._save_state_unlocked) as save, \
                patch.object(health, "pickup_health_update", wraps=health.pickup_health_update) as update:
            result = panel.restore_recycled_icloud_mailboxes(CFG, items)
        self.assertEqual(result["restored"], 2)
        self.assertEqual(save.call_count, 1)
        self.assertEqual(update.call_count, 1)
        self.assertNotIn(CREDENTIAL, json.dumps(result, ensure_ascii=False))
        state = mail._load_state()
        self.assertFalse(state[PRIMARY].get("deleted"))
        self.assertFalse(state[ALIAS].get("deleted"))

    def test_recycle_bin_keeps_orphan_tombstone_visible_but_not_restorable(self):
        orphan = "missing-source@icloud.com"
        self.state({orphan: {"state": "used", "deleted": True, "reason": "user_deleted_mailbox"}})
        items = panel.list_recycled_icloud_mailboxes(CFG)
        self.assertEqual(items[0]["email"], orphan)
        self.assertFalse(items[0]["restorable"])
        with self.assertRaisesRegex(ValueError, "不在已导入"):
            panel.restore_recycled_icloud_mailbox(CFG, orphan)

    def test_pickup_probe_keeps_reachable_mailbox_out_of_recycle_decision(self):
        provider = unittest.mock.Mock()
        provider.is_pickup_url.return_value = True
        provider.request_pickup.return_value = {"ok": True, "messages": []}
        with patch.object(mail, "ICloudApiProvider", return_value=provider):
            result = panel.probe_icloud_mailbox(CFG, PRIMARY, REF)
        self.assertTrue(result["reachable"])
        self.assertFalse(result["permanent"])
        health_row = health.pickup_health_for(PRIMARY, "icloud_api", REF, credential=CREDENTIAL)
        self.assertEqual(health_row["status"], "pending_live_test")
        provider.close.assert_called_once()

    def test_pickup_probe_only_marks_stable_credential_failures_permanent(self):
        provider = unittest.mock.Mock()
        provider.is_pickup_url.return_value = True
        provider.request_pickup.side_effect = mail.ICloudApiError("取件服务 HTTP 410")
        with patch.object(mail, "ICloudApiProvider", return_value=provider):
            result = panel.probe_icloud_mailbox(CFG, PRIMARY, REF)
        self.assertTrue(result["permanent"])
        self.assertEqual(result["reason_code"], "pickup_not_found")
        health_row = health.pickup_health_for(PRIMARY, "icloud_api", REF, credential=CREDENTIAL)
        self.assertEqual(health_row["status"], "unavailable")

    def test_pickup_probe_does_not_call_transient_service_failure_permanent(self):
        provider = unittest.mock.Mock()
        provider.is_pickup_url.return_value = True
        provider.request_pickup.side_effect = mail.ICloudApiError("取件服务 HTTP 503")
        with patch.object(mail, "ICloudApiProvider", return_value=provider):
            result = panel.probe_icloud_mailbox(CFG, PRIMARY, REF)
        self.assertFalse(result["reachable"])
        self.assertFalse(result["permanent"])
        self.assertEqual(health.pickup_health_for(PRIMARY, "icloud_api", REF), {})

    def test_bulk_clear_moves_unprotected_imported_group_to_recycle_bin(self):
        result = panel.recycle_imported_icloud_mailboxes(
            CFG,
            self.accounts,
            self.path / "engine",
            {BUSY},
            backup_root=self.backups,
        )
        state = mail._load_state()
        self.assertGreaterEqual(result["deleted"], 1)
        self.assertTrue(state[BUSY]["deleted"])
        self.assertEqual(state[BUSY]["reason"], "user_cleared_imported_mailboxes")
        recycled = panel.list_recycled_icloud_mailboxes(CFG)
        self.assertIn(BUSY, {item["email"] for item in recycled})
        self.assertNotIn(CREDENTIAL, json.dumps(recycled, ensure_ascii=False))

    def test_established_mailbox_checkpoint_is_protected_even_without_saved_account(self):
        self.state({ALIAS: {
            "state": "used", "reason": "post_registration_security_pending: checkpoint pending",
        }})
        result = self.action(
            "delete", only_emails={ALIAS}, deletion_reason="auto_retry_exhausted_after_3",
        )
        self.assertEqual(result["deleted"], 0)
        self.assertFalse(mail._load_state()[ALIAS].get("deleted"))
        self.assertFalse(self.backups.exists())

    def test_background_reservation_cannot_replace_a_foreground_in_use_slot(self):
        self.state({ALIAS: {"state": "in_use", "reason": "foreground fixture"}})
        before = self.state_path.read_bytes()
        with self.assertRaisesRegex(RuntimeError, "original_retry_mailbox_unavailable"):
            panel.prepare_icloud_registration_retry(CFG, ALIAS, REF)
        self.assertEqual(self.state_path.read_bytes(), before)

    def test_restored_available_mailbox_cannot_be_reserved_by_a_stale_retry(self):
        self.state({ALIAS: {"state": "pickup_pending"}})
        self.timeout(ALIAS)
        panel.restore_icloud_mailbox(CFG, ALIAS, REF)
        before = self.state_path.read_bytes()
        with self.assertRaisesRegex(panel.MailboxRetryNoLongerPending, "original_retry_issue_changed"):
            panel.prepare_icloud_registration_retry(CFG, ALIAS, REF)
        self.assertEqual(self.state_path.read_bytes(), before)

    def test_forced_restored_review_can_reserve_an_available_mailbox(self):
        self.state({})
        resolved = panel.prepare_icloud_registration_retry(
            CFG, ALIAS, REF, "restored_review",
        )
        self.assertEqual(resolved, REF)
        entry = mail._load_state()[ALIAS]
        self.assertEqual(entry["state"], mail.AUTO_RETRY_RESERVED_STATE)
        self.assertIn("restored_review", entry["reason"])

    def test_release_does_not_clear_another_credential_bound_health_record(self):
        self.state({ALIAS: {"state": "pickup_pending"}})
        self.timeout(ALIAS, credential="https://pickup.example.invalid/old-credential")
        before = self.health_path.read_bytes()
        result = self.action("release")
        self.assertEqual(result["released"], 1)
        self.assertEqual(self.health_path.read_bytes(), before)
        self.assertNotIn(ALIAS, mail._load_state())

    def test_repeat_actions_are_idempotent_and_noop_does_not_create_another_backup(self):
        for action in ["release", "delete"]:
            with self.subTest(action=action):
                self.state({ALIAS: {"state": "pickup_pending"}})
                first = self.action(action)
                backup_count = len(list(self.backups.iterdir()))
                second = self.action(action)
                self.assertEqual(first["released"] + first["deleted"], 1)
                self.assertEqual(second["released"] + second["deleted"], 0)
                self.assertEqual(len(list(self.backups.iterdir())), backup_count)

    def test_backup_contains_original_bytes_before_any_mutation_and_private_permissions(self):
        self.state({ALIAS: {"state": "pickup_pending", "reason": "fixture"}})
        self.timeout(ALIAS)
        original_state, original_health = self.state_path.read_bytes(), self.health_path.read_bytes()
        self.action("release")
        saved = next(self.backups.iterdir())
        self.assertEqual((saved / "outlook_token_state.json").read_bytes(), original_state)
        self.assertEqual((saved / "mailbox_pickup_health.json").read_bytes(), original_health)
        manifest = json.loads((saved / "action.json").read_text(encoding="utf-8"))
        self.assertEqual(manifest["emails"], [ALIAS])
        self.assertNotIn(CREDENTIAL, json.dumps(manifest))
        self.assertNotIn(
            CREDENTIAL.encode("utf-8"),
            b"\n".join(path.read_bytes() for path in saved.iterdir()),
        )
        if os.name != "nt":
            self.assertTrue(all(path.stat().st_mode & 0o777 == 0o600 for path in saved.iterdir()))

    def test_persistent_backups_can_be_disabled_without_skipping_the_action(self):
        self.state({ALIAS: {"state": "pickup_pending", "reason": "fixture"}})
        self.timeout(ALIAS)
        with patch.dict(os.environ, {"MAILBOX_ISSUE_BACKUPS_ENABLED": "0"}):
            result = self.action("release")
        self.assertEqual(result["released"], 1)
        self.assertEqual(result["backup_path"], "")
        self.assertFalse(self.backups.exists())
        self.assertNotIn(ALIAS, mail._load_state())

    def test_health_write_failure_rolls_back_state_and_does_not_claim_success(self):
        self.state({ALIAS: {"state": "pickup_pending"}})
        self.timeout(ALIAS)
        before_state, before_health = self.state_path.read_bytes(), self.health_path.read_bytes()
        with patch.object(health, "_write", side_effect=OSError("fixture write failed")):
            with self.assertRaises(OSError):
                self.action("release")
        self.assertEqual(json.loads(self.state_path.read_text()), json.loads(before_state))
        self.assertEqual(self.health_path.read_bytes(), before_health)

    def test_current_automatic_target_is_skipped_without_touching_its_state(self):
        self.state({ALIAS: {"state": "pickup_pending"}})
        result = self.action("release", active_email=ALIAS)
        self.assertEqual(result["released"], 0)
        self.assertEqual(result["skipped"], 1)
        self.assertEqual(mail._load_state()[ALIAS]["state"], "pickup_pending")

    def test_busy_api_rejects_actions_before_service_or_configuration_reads(self):
        job = app.JobState()
        job.running = True
        with patch.object(app, "JOB", job), patch.object(app, "engine", return_value={}), patch.object(app, "effective_config") as cfg, patch.object(panel, "act_on_mailbox_issues") as service:
            with self.assertRaises(HTTPException) as error:
                app.api_mailbox_issue_action(app.MailboxIssueActionPayload(action="delete"))
        self.assertEqual(error.exception.status_code, 409)
        cfg.assert_not_called()
        service.assert_not_called()

    def test_api_passes_active_worker_and_backup_location_without_credentials(self):
        engine = {"ACCOUNTS_FILE": "fixture-accounts", "load_account_public_views": lambda *_: self.accounts}
        automatic = type("AutomaticFixture", (), {"snapshot": lambda _self: {"active": True, "email": ALIAS}})()
        expected = {"ok": True, "released": 0, "deleted": 0, "skipped": 1, "message": "fixture"}
        with patch.object(app, "JOB", app.JobState()), patch.object(app, "engine", return_value=engine), patch.object(app, "effective_config", return_value=CFG), patch.object(app, "DATA_DIR", self.path), patch.object(app, "IDLE_RECOVERY", automatic), patch.object(panel, "act_on_mailbox_issues", return_value=expected) as service:
            response = app.api_mailbox_issue_action(app.MailboxIssueActionPayload(action=" RELEASE "))
        self.assertEqual(json.loads(response.body), expected)
        self.assertEqual(service.call_args.kwargs["active_email"], ALIAS)
        self.assertEqual(service.call_args.kwargs["backup_root"], self.path / "issue_action_backups")
        self.assertEqual(service.call_args.kwargs["action"], "release")

    def test_recycle_restore_requeues_preserved_account_for_secondary_completion(self):
        accounts_path = self.path / "accounts.json"
        account_store.upsert_account_record({
            "email": PRIMARY,
            "registration_state": "security_pending",
            "password": "fixture-private-password",
            "secondary_recovery_attempts": 3,
            "identity_recovery_attempts": 3,
            "recovery_disposition": "recycled",
            "recovery_next_attempt_at": 9999,
        }, accounts_path)
        engine = {"ACCOUNTS_FILE": accounts_path}
        wake = type("Wake", (), {"set": lambda self: setattr(self, "called", True)})()
        automatic = type("Automatic", (), {
            "wake": wake,
            "reset_mailbox_retries": lambda self, emails: setattr(self, "reset_emails", list(emails)) or 1,
            "schedule_restored_mailbox_reviews": lambda self, rows: setattr(self, "scheduled_rows", list(rows)) or len(rows),
        })()
        restored = {"ok": True, "restored": 1, "email": PRIMARY, "message": "fixture"}
        with patch.object(app, "JOB", app.JobState()), \
                patch.object(app, "engine", return_value=engine), \
                patch.object(app, "effective_config", return_value=CFG), \
                patch.object(app, "IDLE_RECOVERY", automatic), \
                patch.object(panel, "restore_recycled_icloud_mailbox", return_value=restored), \
                patch.object(mail, "update_mailbox_states", return_value=1) as states:
            response = app.api_mailbox_recycle_restore(
                app.MailboxRecycleRestorePayload(email=PRIMARY, provider_ref=REF)
            )
        payload = json.loads(response.body)
        self.assertEqual(payload["account_requeued"], 1)
        self.assertIn("副线程补全", payload["message"])
        record = account_store.load_accounts(accounts_path)[0]
        self.assertEqual(record["recovery_disposition"], "")
        self.assertEqual(record["secondary_recovery_attempts"], 0)
        self.assertEqual(record["identity_recovery_attempts"], 0)
        self.assertEqual(record["recovery_next_attempt_at"], 0)
        self.assertEqual(record["password"], "fixture-private-password")
        self.assertTrue(wake.called)
        self.assertEqual(automatic.reset_emails, [PRIMARY])
        self.assertFalse(hasattr(automatic, "scheduled_rows"))
        states.assert_called_once_with([PRIMARY], action="used")

    def test_recycle_restore_persists_forced_review_for_mailbox_without_account(self):
        accounts_path = self.path / "accounts.json"
        engine = {"ACCOUNTS_FILE": accounts_path}
        wake = type("Wake", (), {"set": lambda self: setattr(self, "called", True)})()
        automatic = type("Automatic", (), {
            "wake": wake,
            "reset_mailbox_retries": lambda self, emails: setattr(self, "reset_emails", list(emails)) or 0,
            "schedule_restored_mailbox_reviews": lambda self, rows: setattr(self, "scheduled_rows", list(rows)) or len(rows),
        })()
        restored = {"ok": True, "restored": 1, "mailbox_requeued": 1,
                    "email": ALIAS, "provider_ref": REF, "message": "fixture"}
        with patch.object(app, "JOB", app.JobState()), \
                patch.object(app, "engine", return_value=engine), \
                patch.object(app, "effective_config", return_value=CFG), \
                patch.object(app, "IDLE_RECOVERY", automatic), \
                patch.object(panel, "restore_recycled_icloud_mailbox", return_value=restored):
            response = app.api_mailbox_recycle_restore(
                app.MailboxRecycleRestorePayload(email=ALIAS, provider_ref=REF)
            )
        payload = json.loads(response.body)
        self.assertEqual(payload["account_requeued"], 0)
        self.assertEqual(payload["mailbox_requeued"], 1)
        self.assertEqual(automatic.reset_emails, [ALIAS])
        self.assertEqual(automatic.scheduled_rows, [{"email": ALIAS, "provider_ref": REF}])

    def test_bulk_recycle_restore_requeues_accounts_in_one_batch(self):
        accounts_path = self.path / "accounts.json"
        account_store.upsert_account_record({
            "email": PRIMARY,
            "registration_state": "security_pending",
            "password": "fixture-private-password",
            "secondary_recovery_attempts": 3,
            "recovery_disposition": "recycled",
        }, accounts_path)
        automatic = type("Automatic", (), {
            "reset_mailbox_retries": lambda self, emails: setattr(self, "reset_emails", list(emails)) or len(emails),
            "schedule_restored_mailbox_reviews": lambda self, rows: setattr(self, "scheduled_rows", list(rows)) or len(rows),
        })()
        restored = {
            "restored": 2,
            "items": [
                {"email": PRIMARY, "provider_ref": REF},
                {"email": ALIAS, "provider_ref": REF},
            ],
            "skipped": 0,
            "errors": [],
        }
        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": accounts_path}), \
                patch.object(app, "effective_config", return_value=CFG), \
                patch.object(app, "IDLE_RECOVERY", automatic), \
                patch.object(panel, "restore_recycled_icloud_mailboxes", return_value=restored), \
                patch.object(mail, "update_mailbox_states", return_value=1) as states:
            result = app._restore_recycled_mailboxes_and_requeue([
                {"email": PRIMARY, "provider_ref": REF},
                {"email": ALIAS, "provider_ref": REF},
            ])
        self.assertEqual(result["restored"], 2)
        self.assertEqual(result["account_requeued"], 1)
        self.assertEqual(result["mailbox_requeued"], 1)
        self.assertEqual(automatic.reset_emails, [PRIMARY, ALIAS])
        self.assertEqual(automatic.scheduled_rows, [{"email": ALIAS, "provider_ref": REF}])
        record = account_store.load_accounts(accounts_path)[0]
        self.assertEqual(record["recovery_disposition"], "")
        self.assertEqual(record["secondary_recovery_attempts"], 0)
        self.assertEqual(record["password"], "fixture-private-password")
        states.assert_called_once_with({PRIMARY}, action="used")

    def test_bulk_recycle_restore_requeues_every_restorable_email(self):
        wake = type("Wake", (), {"set": lambda self: setattr(self, "called", True)})()
        automatic = type("Automatic", (), {
            "wake": wake,
            "snapshot": lambda self: {"active": False},
        })()
        items = [
            {"email": PRIMARY, "provider_ref": REF, "restorable": True},
            {"email": ALIAS, "provider_ref": REF, "restorable": True},
            {"email": "orphan@icloud.com", "provider_ref": "", "restorable": False},
        ]
        result = {
            "restored": 2,
            "account_requeued": 1,
            "mailbox_requeued": 1,
            "skipped": 0,
            "failed": 0,
            "errors": [],
        }
        with patch.object(app, "JOB", app.JobState()), \
                patch.object(app, "effective_config", return_value=CFG), \
                patch.object(app, "IDLE_RECOVERY", automatic), \
                patch.object(panel, "list_recycled_icloud_mailboxes", return_value=items), \
                patch.object(app, "_restore_recycled_mailboxes_and_requeue", return_value=result) as restore:
            response = app.api_mailbox_recycle_restore_all()
        payload = json.loads(response.body)
        self.assertEqual(payload["total"], 3)
        self.assertEqual(payload["restored"], 2)
        self.assertEqual(payload["account_requeued"], 1)
        self.assertEqual(payload["mailbox_requeued"], 1)
        self.assertEqual(payload["skipped"], 1)
        restore.assert_called_once_with(items[:2])
        self.assertIn("10 分钟", payload["message"])
        self.assertTrue(wake.called)


if __name__ == "__main__":
    unittest.main()
