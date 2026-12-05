"""Offline checks for idle scheduling, checkpoint handoff and retry backoff."""
from __future__ import annotations

import asyncio
from contextlib import nullcontext
import json
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
import account_recovery
from common import account_store
from idle_recovery import (
    IdleRecovery, RECOVERY_NO_PROGRESS_LIMIT, RECOVERY_RESUME_WORKERS, SECONDARY_RETRY_INTERVAL_SECONDS,
)

EMAIL = "pending@icloud.com"


def confirmed_used_mailbox(email: str) -> dict:
    return {"email": email, "issue_kind": "pending_check", "state": "used",
            "reason": "registered_account"}


class BackgroundRegistrationRetryTests(unittest.TestCase):
    def test_missing_account_is_a_failed_attempt_and_restores_issue_bucket(self):
        async def failed(_cfg, **kwargs):
            self.assertEqual(kwargs["fixed_email"], EMAIL)
            self.assertEqual(kwargs["total"], 1)
            kwargs["task_event"](1, "failed", error="fixture retry failed")
            return []

        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json", "run_register": failed}), \
                patch.object(app, "effective_config", side_effect=lambda: {}), \
                patch.object(app, "resolve_group", return_value="fixture"), \
                patch("account_recovery.find_account", return_value={}), \
                patch("mailbox_panel.prepare_icloud_registration_retry", return_value="icloud_api#1"), \
                patch("mailbox_panel.finish_icloud_registration_retry") as finish:
            result = app._background_retry_mailbox_registration(
                EMAIL, "icloud_api#1", "pending_check",
                stop_check=lambda: False, task_event=lambda *_args, **_kwargs: None,
            )

        self.assertFalse(result["success"])
        self.assertFalse(result["account_saved"])
        self.assertFalse(result["cancelled"])
        self.assertEqual(result["error"], "fixture retry failed")
        finish.assert_called_once_with({}, EMAIL, "icloud_api#1", "pending_check", "fixture retry failed")

    def test_existing_account_is_handed_off_before_reserving_the_mailbox(self):
        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json"}), \
                patch("account_recovery.find_account", return_value={"email": EMAIL}), \
                patch("mailbox_panel.prepare_icloud_registration_retry") as prepare:
            result = app._background_retry_mailbox_registration(
                EMAIL, "icloud_api#1", "pending_check",
                stop_check=lambda: False, task_event=lambda *_args, **_kwargs: None,
            )
        self.assertTrue(result["account_saved"])
        prepare.assert_not_called()

    def test_proxy_transport_failure_is_structured_as_a_non_business_attempt(self):
        async def failed(_cfg, **kwargs):
            kwargs["task_event"](1, "failed", error="curl: (28) proxy timeout")
            return []

        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json", "run_register": failed}), \
                patch.object(app, "effective_config", side_effect=lambda: {}), \
                patch.object(app, "resolve_group", return_value="fixture"), \
                patch("account_recovery.find_account", return_value={}), \
                patch("mailbox_panel.prepare_icloud_registration_retry", return_value="icloud_api#1"), \
                patch("mailbox_panel.finish_icloud_registration_retry"):
            result = app._background_retry_mailbox_registration(
                EMAIL, "icloud_api#1", "pending_check",
                stop_check=lambda: False, task_event=lambda *_args, **_kwargs: None,
            )

        self.assertFalse(result["success"])
        self.assertEqual(result["recovery_outcome"], "proxy_transport")
        self.assertEqual(result["recovery_retry_kind"], "proxy_transport")

    def test_unavailable_proxy_pool_is_structured_as_no_attempt(self):
        async def failed(_cfg, **_kwargs):
            raise RuntimeError(
                "registration_proxy_pool_unavailable: 代理已启用但没有可用线路"
            )

        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json", "run_register": failed}), \
                patch.object(app, "effective_config", side_effect=lambda: {}), \
                patch.object(app, "resolve_group", return_value="fixture"), \
                patch("account_recovery.find_account", return_value={}), \
                patch("mailbox_panel.prepare_icloud_registration_retry", return_value="icloud_api#1"), \
                patch("mailbox_panel.finish_icloud_registration_retry"):
            result = app._background_retry_mailbox_registration(
                EMAIL, "icloud_api#1", "pending_check",
                stop_check=lambda: False, task_event=lambda *_args, **_kwargs: None,
            )

        self.assertFalse(result["success"])
        self.assertEqual(result["recovery_outcome"], "no_attempt")
        self.assertEqual(result["recovery_retry_kind"], "no_attempt")

    def test_unavailable_pickup_source_does_not_consume_mailbox_retry(self):
        async def failed(_cfg, **_kwargs):
            raise RuntimeError("pickup_service_unavailable: 取件来源无响应")

        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json", "run_register": failed}), \
                patch.object(app, "effective_config", side_effect=lambda: {}), \
                patch.object(app, "resolve_group", return_value="fixture"), \
                patch("account_recovery.find_account", return_value={}), \
                patch("mailbox_panel.prepare_icloud_registration_retry", return_value="icloud_api#1"), \
                patch("mailbox_panel.finish_icloud_registration_retry"):
            result = app._background_retry_mailbox_registration(
                EMAIL, "icloud_api#1", "pending_check",
                stop_check=lambda: False, task_event=lambda *_args, **_kwargs: None,
            )

        self.assertEqual(result["recovery_outcome"], "no_attempt")
        self.assertEqual(result["recovery_retry_kind"], "no_attempt")

    def test_deletion_rechecks_accounts_after_acquiring_the_same_email(self):
        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json"}), \
                patch("account_recovery.find_account", return_value={"email": EMAIL}), \
                patch("mailbox_panel.act_on_mailbox_issues") as delete:
            result = app._background_delete_retry_mailbox(EMAIL, "icloud_api#1")
        self.assertEqual(result, {"deleted": 0, "account_saved": True})
        delete.assert_not_called()

    def test_background_issue_deletion_uses_one_guarded_batch_for_due_mailboxes(self):
        second = "second-issue@icloud.com"
        app._BACKGROUND_ISSUE_RECENTLY_DELETED.clear()
        batch = Mock(return_value={
            "deleted": 2,
            "changed_emails": [EMAIL, second],
        })
        recovery = Mock()
        recovery.due_issue_mailbox_deletion_emails.return_value = {EMAIL, second}
        with patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.json",
                    "load_account_public_views_for_emails": lambda _emails, _path: [],
                }), \
                patch.object(app, "IDLE_RECOVERY", recovery), \
                patch.object(app, "_delete_mailbox_issues_now", batch), \
                patch.object(app, "JOB", app.JobState()), \
                patch("account_recovery.find_account", return_value=None):
            first = app._background_delete_retry_mailbox(EMAIL, "icloud_api#1")
            later = app._background_delete_retry_mailbox(second, "icloud_api#1")
        app._BACKGROUND_ISSUE_RECENTLY_DELETED.clear()
        self.assertEqual(first["deleted"], 1)
        self.assertEqual(later["deleted"], 1)
        self.assertTrue(later["batch_already_deleted"])
        batch.assert_called_once_with(only_emails={EMAIL, second})

    def test_background_issue_batch_excludes_any_existing_account(self):
        second = "saved-issue@icloud.com"
        app._BACKGROUND_ISSUE_RECENTLY_DELETED.clear()
        recovery = Mock()
        recovery.due_issue_mailbox_deletion_emails.return_value = {EMAIL, second}
        batch = Mock(return_value={"deleted": 1, "changed_emails": [EMAIL]})
        with patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.json",
                    "load_account_public_views_for_emails": lambda _emails, _path: [{"email": second}],
                }), \
                patch.object(app, "IDLE_RECOVERY", recovery), \
                patch.object(app, "_delete_mailbox_issues_now", batch), \
                patch.object(app, "JOB", app.JobState()), \
                patch("account_recovery.find_account", return_value=None):
            result = app._background_delete_retry_mailbox(EMAIL, "icloud_api#1")
        app._BACKGROUND_ISSUE_RECENTLY_DELETED.clear()
        self.assertEqual(result["deleted"], 1)
        batch.assert_called_once_with(only_emails={EMAIL})

    def test_batch_issue_delete_protects_all_saved_accounts(self):
        pending = "pending-issue@icloud.com"
        complete = "complete-issue@icloud.com"
        rows = [
            {"email": pending, "issue_kind": "pending_check", "registration_state": "security_pending",
             "account_saved": True, "registered": True, "provider_ref": "icloud_api#1", "aliases": []},
            {"email": complete, "issue_kind": "pending_check", "pickup_status": "timeout",
             "registration_state": "complete", "account_saved": True, "registered": True,
             "provider_ref": "icloud_api#2", "aliases": []},
        ]
        public = [
            {"email": pending, "registration_state": "security_pending", "delete_key": "email:" + pending},
            {"email": complete, "registration_state": "complete", "delete_key": "email:" + complete},
        ]
        backup = tempfile.TemporaryDirectory()
        self.addCleanup(backup.cleanup)
        bounded = Mock(return_value=public)
        delete_records = Mock(return_value=(1, []))
        load_records = Mock(return_value={
            "email:" + pending: {"email": pending, "password": "fixture-secret"},
        })
        action = Mock(return_value={
            "ok": True, "deleted": 1, "skipped": 0,
            "changed_emails": [pending],
            "backup_path": backup.name,
        })
        with patch.object(app, "_load_icloud_mailbox_rows", return_value=rows), \
                patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.sqlite3",
                    "load_account_public_views_for_emails": bounded,
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch.object(app, "IDLE_RECOVERY", None), \
                patch("mailbox_panel.act_on_mailbox_issues", action), \
                patch("common.account_store.load_account_records_by_keys", load_records), \
                patch("common.account_store.delete_account_records", delete_records):
            result = app._delete_mailbox_issues_now()

        self.assertEqual(result["deleted"], 0)
        self.assertEqual(result["account_deleted"], 0)
        action.assert_not_called()
        delete_records.assert_not_called()

    def test_batch_issue_delete_tombstones_confirmed_used_address_without_account(self):
        row = confirmed_used_mailbox(EMAIL)
        action = Mock(return_value={"ok": True, "deleted": 1, "skipped": 0,
                                    "changed_emails": [EMAIL], "backup_path": ""})
        with patch.object(app, "_load_icloud_mailbox_rows", return_value=[row]), \
                patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.sqlite3",
                    "load_account_public_views_for_emails": lambda _emails, _path: [],
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch.object(app, "IDLE_RECOVERY", None), \
                patch("mailbox_panel.act_on_mailbox_issues", action), \
                patch("common.account_store.delete_account_records") as delete_records:
            result = app._delete_mailbox_issues_now()
        self.assertEqual(result["deleted"], 1)
        self.assertEqual(result["account_deleted"], 0)
        self.assertEqual(action.call_args.kwargs["only_emails"], {EMAIL})
        delete_records.assert_not_called()

    def test_batch_issue_delete_excludes_timeout_and_supplier_outage(self):
        rows = [
            confirmed_used_mailbox(EMAIL),
            {"email": "timeout@icloud.com", "issue_kind": "pending_check",
             "state": "available", "pickup_status": "timeout",
             "pickup_reason_code": "code_wait_timeout"},
            {"email": "supplier@icloud.com", "issue_kind": "supplier_unavailable",
             "state": "pickup_pending", "reason": "pickup_service_unavailable"},
            {"email": "missing@icloud.com", "issue_kind": "unavailable",
             "state": "available", "pickup_reason_code": "pickup_not_found"},
        ]
        action = Mock(return_value={"ok": True, "deleted": 2, "skipped": 0,
                                    "changed_emails": [EMAIL, "missing@icloud.com"],
                                    "backup_path": ""})
        with patch.object(app, "_load_icloud_mailbox_rows", return_value=rows), \
                patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.sqlite3",
                    "load_account_public_views_for_emails": lambda _emails, _path: [],
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch.object(app, "IDLE_RECOVERY", None), \
                patch("mailbox_panel.act_on_mailbox_issues", action):
            result = app._delete_mailbox_issues_now()
        self.assertEqual(result["deleted"], 2)
        self.assertEqual(action.call_args.kwargs["only_emails"],
                         {EMAIL, "missing@icloud.com"})

    def test_stale_preparation_is_skipped_without_starting_registration(self):
        from mailbox_panel import MailboxRetryNoLongerPending
        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json"}), \
                patch.object(app, "effective_config", return_value={}), \
                patch("account_recovery.find_account", return_value={}), \
                patch("mailbox_panel.prepare_icloud_registration_retry",
                      side_effect=MailboxRetryNoLongerPending("state changed")):
            result = app._background_retry_mailbox_registration(
                EMAIL, "icloud_api#1", "pending_check", stop_check=lambda: False,
                task_event=lambda *_args, **_kwargs: None,
            )
        self.assertTrue(result["no_attempt"])
        self.assertFalse(result["account_saved"])

    def test_account_exhaustion_terminally_deletes_a_reachable_mailbox(self):
        record = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "secondary_recovery_attempts": 3,
            "recovery_failure_kind": "identity_verification_required",
        }
        supply = Mock()
        with patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.json",
                    "load_account_public_views": Mock(return_value=[]),
                    "load_account_public_views_for_emails": Mock(return_value=[]),
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch.object(app, "mailbox_cdk_supply", return_value=supply), \
                patch("account_recovery.find_account", return_value=record), \
                patch("common.account_activity.account_operation", return_value=nullcontext()), \
                patch("mailbox_panel.probe_icloud_mailbox", return_value={
                    "reachable": True, "permanent": False, "message": "pickup reachable",
                }), \
                patch("mailbox_panel.recycle_exhausted_account_mailbox",
                      return_value={"recycled": True, "deleted": 1}) as recycle, \
                patch("common.account_store.delete_account_records",
                      return_value=(1, [])) as delete:
            result = app._background_recycle_exhausted_account(EMAIL, "icloud_api#1")
        self.assertTrue(result["account_deleted"])
        self.assertFalse(result["recycled"])
        self.assertTrue(result["mailbox_healthy"])
        supply.replace_unavailable.assert_not_called()
        recycle.assert_called_once()
        delete.assert_called_once()

    def test_identity_verdict_bypasses_attempt_limit_with_distinct_reason(self):
        record = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "secondary_recovery_attempts": 0,
        }
        with patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.json",
                    "load_account_public_views": Mock(return_value=[]),
                    "load_account_public_views_for_emails": Mock(return_value=[]),
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch("account_recovery.find_account", return_value=record), \
                patch("common.account_activity.account_operation", return_value=nullcontext()), \
                patch("mailbox_panel.probe_icloud_mailbox", return_value={
                    "reachable": True, "permanent": False,
                }) as probe, \
                patch("mailbox_panel.recycle_exhausted_account_mailbox",
                      return_value={"recycled": True, "deleted": 1}) as recycle, \
                patch("common.account_store.delete_account_records",
                      return_value=(1, [])) as delete:
            result = app._background_recycle_exhausted_account(
                EMAIL,
                "icloud_api#1",
                terminal_reason="registration_identity_verification_required",
            )
        self.assertTrue(result["account_deleted"])
        self.assertFalse(result["recycled"])
        probe.assert_not_called()
        delete.assert_called_once()
        self.assertEqual(
            recycle.call_args.kwargs["deletion_reason"],
            "identity_verification_required",
        )

    def test_mailbox_issue_verdict_bypasses_attempt_limit_without_another_probe(self):
        record = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "secondary_recovery_attempts": 0,
        }
        with patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.json",
                    "load_account_public_views": Mock(return_value=[]),
                    "load_account_public_views_for_emails": Mock(return_value=[]),
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch("account_recovery.find_account", return_value=record), \
                patch("common.account_activity.account_operation", return_value=nullcontext()), \
                patch("mailbox_panel.probe_icloud_mailbox") as probe, \
                patch("mailbox_panel.recycle_exhausted_account_mailbox",
                      return_value={"recycled": True, "deleted": 1}) as recycle, \
                patch("common.account_store.delete_account_records",
                      return_value=(1, [])) as delete:
            result = app._background_recycle_exhausted_account(
                EMAIL,
                "icloud_api#1",
                terminal_reason="mailbox_issue_auto_delete",
            )
        self.assertTrue(result["account_deleted"])
        probe.assert_not_called()
        delete.assert_called_once()
        self.assertEqual(
            recycle.call_args.kwargs["deletion_reason"],
            "mailbox_issue_auto_delete",
        )

    def test_plain_403_cannot_bypass_identity_recycle_limit(self):
        record = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "secondary_recovery_attempts": 0,
        }
        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": "fixture.json"}), \
                patch("account_recovery.find_account", return_value=record), \
                patch("common.account_activity.account_operation", return_value=nullcontext()), \
                patch("mailbox_panel.recycle_exhausted_account_mailbox") as recycle:
            result = app._background_recycle_exhausted_account(
                EMAIL,
                terminal_reason="chatgpt_authorize_http_403",
            )
        self.assertTrue(result["stale"])
        recycle.assert_not_called()

    def test_identity_verdict_retires_mailbox_before_account_checkpoint_exists(self):
        bounded = Mock(return_value=[])
        with patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.json",
                    "load_account_public_views": Mock(return_value=[]),
                    "load_account_public_views_for_emails": bounded,
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch("account_recovery.find_account", return_value=None), \
                patch("common.account_activity.account_operation", return_value=nullcontext()), \
                patch("mailbox_panel.probe_icloud_mailbox", return_value={
                    "reachable": True, "permanent": False,
                }), \
                patch("mailbox_panel.recycle_exhausted_account_mailbox",
                      return_value={"recycled": True, "deleted": 1}) as recycle:
            result = app._background_recycle_exhausted_account(
                EMAIL,
                "icloud_api#1",
                terminal_reason="registration_identity_verification_required",
            )
        self.assertTrue(result["account_deleted"])
        self.assertFalse(result["recycled"])
        bounded.assert_called_once_with({EMAIL}, "fixture.json")
        self.assertEqual(
            recycle.call_args.kwargs["deletion_reason"],
            "identity_verification_required",
        )

    def test_confirmed_pickup_damage_is_deleted_only_after_cdk_replacement(self):
        record = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "secondary_recovery_attempts": 3,
        }
        supply = Mock()
        supply.replace_unavailable.return_value = {"ok": True, "added": 1}
        with patch.object(app, "engine", return_value={
                    "ACCOUNTS_FILE": "fixture.json",
                    "load_account_public_views": Mock(return_value=[]),
                    "load_account_public_views_for_emails": Mock(return_value=[]),
                }), \
                patch.object(app, "effective_config", return_value={}), \
                patch.object(app, "mailbox_cdk_supply", return_value=supply), \
                patch.object(app, "resolve_group", return_value="fixture-group"), \
                patch("account_recovery.find_account", return_value=record), \
                patch("common.account_activity.account_operation", return_value=nullcontext()), \
                patch("mailbox_panel.probe_icloud_mailbox", return_value={
                    "reachable": False, "permanent": True, "provider_ref": "icloud_api#1",
                }), \
                patch("mailbox_panel.recycle_exhausted_account_mailbox",
                      return_value={"recycled": True, "deleted": 1}) as recycle, \
                patch("common.account_store.delete_account_records",
                      return_value=(1, [])) as delete:
            result = app._background_recycle_exhausted_account(EMAIL, "icloud_api#1")
        self.assertTrue(result["account_deleted"])
        self.assertFalse(result["recycled"])
        self.assertTrue(result["replacement_imported"])
        supply.replace_unavailable.assert_called_once()
        recycle.assert_called_once()
        delete.assert_called_once()


class IdleRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "accounts.json"
        self.settings = Path(self.directory.name) / "idle.json"
        self.busy = False
        self.clock = 1000

    def add(self, email=EMAIL, **fields):
        account_store.upsert_account_record({"email": email, "registration_state": "registration_incomplete", **fields}, self.path)

    def manager(self, runner):
        return IdleRecovery(accounts_path=self.path, settings_path=self.settings, load_config=lambda: {},
            registration_busy=lambda: self.busy, runner=runner, clock=lambda: self.clock)

    def mailbox_manager(self, rows, retry, delete=lambda *_args: {"deleted": 0}, **kwargs):
        return IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            mailbox_retry_path=Path(self.directory.name) / "mailbox-retries.json",
            load_config=lambda: {},
            registration_busy=lambda: self.busy,
            runner=lambda *_args, **_kwargs: None,
            clock=lambda: self.clock,
            parallel_with_registration=True,
            mailbox_issue_loader=lambda: rows,
            mailbox_retry_runner=retry,
            mailbox_delete_runner=delete,
            **kwargs,
        )

    def test_supplier_outage_is_not_automatically_deleted(self):
        deleted = []
        manager = self.mailbox_manager(
            [{"email": EMAIL, "issue_kind": "supplier_unavailable"}],
            retry=lambda *_args, **_kwargs: {},
            delete=lambda email, _ref: deleted.append(email) or {"deleted": 1},
        )
        candidate, count, _, _ = manager._mailbox_retry_candidate()
        self.assertIsNone(candidate)
        self.assertEqual(count, 0)
        self.assertEqual(deleted, [])

    def test_code_timeout_and_incomplete_pickup_metadata_are_not_deleted(self):
        rows = [
            {"email": "timeout@icloud.com", "issue_kind": "pending_check",
             "state": "available", "pickup_status": "timeout",
             "pickup_reason_code": "code_wait_timeout"},
            {"email": "metadata@icloud.com", "issue_kind": "pending_check",
             "state": "pickup_pending",
             "reason": "pickup_recipient_metadata_required"},
        ]
        deleted = []
        manager = self.mailbox_manager(
            rows, retry=lambda *_args, **_kwargs: {},
            delete=lambda email, _ref: deleted.append(email) or {"deleted": 1},
        )
        manager._write_mailbox_retries({
            "timeout@icloud.com": {"kind": "pending_check", "attempts": 2},
        })
        candidate, count, _, _ = manager._mailbox_retry_candidate()
        self.assertIsNone(candidate)
        self.assertEqual(count, 0)
        manager.cycle()
        self.assertEqual(deleted, [])

    def test_confirmed_missing_pickup_address_is_selected(self):
        rows = [{"email": "missing@icloud.com", "issue_kind": "unavailable",
                 "state": "available", "pickup_status": "unavailable",
                 "pickup_reason_code": "pickup_not_found"}]
        manager = self.mailbox_manager(rows, retry=lambda *_args, **_kwargs: {})
        candidate, count, _, _ = manager._mailbox_retry_candidate()
        self.assertEqual(candidate["email"], "missing@icloud.com")
        self.assertEqual(candidate["kind"], "unavailable")
        self.assertEqual(count, 1)

    def test_official_deleted_account_is_selected_but_generic_403_is_not(self):
        rows = [
            {"email": "deactivated@icloud.com", "issue_kind": "pending_check",
             "state": "used", "reason": "validate_otp_http_403_body=You do not have an account because it has been deleted or deactivated."},
            {"email": "unknown-403@icloud.com", "issue_kind": "pending_check",
             "state": "used", "reason": "validate_otp_http_403_body=temporary challenge"},
        ]
        manager = self.mailbox_manager(rows, retry=lambda *_args, **_kwargs: {})
        candidate, count, _, _ = manager._mailbox_retry_candidate()
        self.assertEqual(candidate["email"], "deactivated@icloud.com")
        self.assertEqual(count, 1)

    def test_bulk_issue_selection_excludes_cooldown_and_restored_review(self):
        manager = self.mailbox_manager([], retry=lambda *_args, **_kwargs: {})
        manager._write_mailbox_retries({
            "a@icloud.com": {"kind": "pending_check", "next_attempt_at": 0},
            "b@icloud.com": {"kind": "verification_required", "next_attempt_at": 1000},
            "c@icloud.com": {"kind": "restored_review", "next_attempt_at": 0},
            "d@icloud.com": {"kind": "pending_check", "next_attempt_at": 1001},
        })
        self.assertEqual(
            manager.due_issue_mailbox_deletion_emails("b@icloud.com"),
            {"a@icloud.com", "b@icloud.com"},
        )
        self.assertEqual(
            manager.due_issue_mailbox_deletion_emails("b@icloud.com", limit=1),
            {"b@icloud.com"},
        )

    def wait_until(self, predicate, timeout=3):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.01)
        return bool(predicate())

    def test_idle_worker_skips_missing_original_mfa_credentials(self):
        self.add(registration_recovery_kind="existing_mfa")
        calls = []
        manager = self.manager(lambda *args, **kwargs: calls.append(args))
        manager.cycle()
        self.assertEqual(calls, [])
        self.assertEqual(manager.snapshot()["needs_credentials_count"], 0)
        record = account_store.load_accounts(self.path)[0]
        self.assertEqual(record["secondary_recovery_attempts"], 1)
        self.assertEqual(record["recovery_next_attempt_at"], 1600)

    def test_idle_worker_generates_missing_profile_then_continues_same_account(self):
        self.add(registration_profile_required=True,
            security_completion_error="registration_profile_information_required")
        calls = []
        def completed(_cfg, email, path, **_kwargs):
            record = account_store.load_accounts(path)[0]
            calls.append(record["registration_profile"])
            record.update(registration_state="complete", registration_profile_required=False)
            account_store.upsert_account_record(record, path)
            return record
        manager = self.manager(completed)
        manager.cycle()
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["source"], "generated_test")
        self.assertTrue(calls[0]["test_confirmed"])
        self.assertFalse(calls[0]["confirmed"])
        self.assertEqual(account_store.load_accounts(self.path)[0]["registration_state"], "complete")

    def test_completed_recovery_notifies_foreground_outcome_callback(self):
        self.add(email="Notify-Me@Example.invalid", access_token="fixture-token")
        outcomes = []

        def completed(_cfg, email, path, **_kwargs):
            record = account_store.load_accounts(path)[0]
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=completed,
            clock=lambda: self.clock,
            outcome_callback=lambda email, outcome: outcomes.append((email, outcome)),
        )
        manager.cycle()

        self.assertEqual(outcomes, [("notify-me@example.invalid", "complete")])

    def test_resumable_password_checkpoint_is_scheduled_before_generic_backlog(self):
        generic = "generic-pending@icloud.com"
        checkpoint = "checkpoint-pending@icloud.com"
        self.add(generic, registered_at="2026-11-21T02:00:00Z")
        self.add(
            checkpoint,
            registered_at="2026-11-20T02:00:00Z",
            security_password_candidate="fixture-candidate",
            security_password_change_pending=True,
            security_password_change_phase="retry_add",
        )
        selected = []

        def completed(_cfg, email, path, **_kwargs):
            selected.append(email)
            record = next(
                row for row in account_store.load_accounts(path)
                if row["email"] == email
            )
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = self.manager(completed)
        manager.cycle()
        self.assertEqual(selected, [checkpoint])

    def test_profile_recovery_precedes_generic_backlog_and_large_backlog_expands_pool(self):
        profile = "profile-pending@icloud.com"
        generic = "generic-pending@icloud.com"
        self.add(generic, registered_at="2026-11-20T02:00:00Z")
        self.add(
            profile,
            registered_at="2026-11-21T02:00:00Z",
            registration_profile_required=True,
            security_completion_error="registration_profile_information_required",
        )
        selected = []

        def completed(_cfg, email, path, **_kwargs):
            selected.append(email)
            record = next(
                row for row in account_store.load_accounts(path)
                if row["email"] == email
            )
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=completed,
            clock=lambda: self.clock,
            worker_count=24,
        )
        manager.cycle()
        self.assertEqual(selected, [profile])
        self.assertEqual(manager.worker_count, 24)
        self.assertEqual(manager._active_worker_limit(20), 8)
        self.assertEqual(manager._active_worker_limit(100), 8)
        self.assertEqual(manager._active_worker_limit(239), 8)

    def test_idle_full_power_grows_every_ten_seconds_when_memory_allows(self):
        clock = [1000.0]
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            clock=lambda: clock[0],
            worker_count=100,
            memory_status=lambda: {
                "total_mb": 10 * 1024,
                "available_mb": 8 * 1024,
                "percent": 20.0,
            },
        )
        self.assertEqual(manager.worker_count, 100)
        self.assertEqual(manager._active_worker_limit(1000), 12)
        manager._claimed_emails = {
            f"active-{index}@example.com" for index in range(12)
        }
        self.assertEqual(manager._active_worker_limit(1000), 12)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 16)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 20)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 24)
        snapshot = manager.snapshot()
        self.assertTrue(snapshot["full_power"])
        self.assertEqual(snapshot["target_concurrency"], 100)
        self.assertEqual(snapshot["scheduler_workers"], 40)
        self.assertTrue(snapshot["memory_limited"])

    def test_idle_full_power_stops_growing_at_the_memory_pressure_limit(self):
        clock = [1000.0]
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            clock=lambda: clock[0],
            worker_count=100,
            memory_status=lambda: {
                "total_mb": 9943,
                "available_mb": 4841,
                "percent": 51.3,
            },
        )
        manager._claimed_emails = {f"active-{index}@example.com" for index in range(12)}
        self.assertEqual(manager._active_worker_limit(1000), 12)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 16)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 17)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 17)

    def test_registration_mode_is_also_bounded_by_ten_scheduler_workers(self):
        clock = [1000.0]
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: True,
            clock=lambda: clock[0],
            worker_count=100,
            memory_status=lambda: {
                "total_mb": 64 * 1024,
                "available_mb": 56 * 1024,
                "percent": 12.5,
            },
        )
        self.assertEqual(manager._active_worker_limit(1000), 10)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 10)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 10)
        self.assertFalse(manager.snapshot()["full_power"])

    def test_critical_memory_pressure_immediately_reduces_new_admissions(self):
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            worker_count=100,
            memory_status=lambda: {
                "total_mb": 10 * 1024,
                "available_mb": 128,
                "percent": 98.8,
            },
        )
        self.assertEqual(manager._active_worker_limit(1000), 1)

    def test_registration_mode_keeps_eight_when_memory_is_unknown(self):
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: True,
            worker_count=100,
            memory_status=lambda: None,
        )
        self.assertEqual(manager._active_worker_limit(1000), 8)

    def test_new_registration_preempts_recovery_and_waits_for_its_saved_checkpoint(self):
        self.add()
        entered, released = threading.Event(), threading.Event()
        calls = []
        job = app.JobState()
        def worker(_cfg, email, path, **kwargs):
            calls.append(email)
            if len(calls) == 1:
                entered.set()
                deadline = time.monotonic() + 3
                while not kwargs["stop_check"]() and time.monotonic() < deadline:
                    time.sleep(0.005)
                record = account_store.load_accounts(path)[0]
                record["saved_checkpoint"] = "session-obtained"
                account_store.upsert_account_record(record, path)
                released.set()
                return None
            record = account_store.load_accounts(path)[0]
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record
        manager = IdleRecovery(accounts_path=self.path, settings_path=self.settings, load_config=lambda: {},
            registration_busy=lambda: job.running, runner=worker)
        background = threading.Thread(target=manager.cycle)
        background.start()
        self.assertTrue(entered.wait(timeout=2))
        params = {"total": 1, "concurrency": 1}
        job.reset(params)
        async def register(_cfg, **_kwargs):
            self.assertTrue(released.is_set())
            self.assertTrue(manager.idle.is_set())
            self.assertFalse(manager.snapshot()["active"])
            self.assertEqual(account_store.load_accounts(self.path)[0]["saved_checkpoint"], "session-obtained")
            return []
        with patch.object(app, "IDLE_RECOVERY", manager), patch.object(app, "JOB", job), patch.object(app, "engine", return_value={"run_register": register}), patch.object(app, "effective_config", return_value={}), patch.object(app, "resolve_group", return_value="fixture"):
            asyncio.run(app._run_job_async(params))
        background.join(timeout=2)
        self.assertFalse(background.is_alive())
        self.assertEqual(manager.snapshot()["state"], "paused")
        record = account_store.load_accounts(self.path)[0]
        self.assertFalse(record.get("recovery_next_attempt_at"))
        self.assertFalse(record.get("auto_recovery_attempts"))
        job.running = False
        manager.cycle()
        self.assertEqual(len(calls), 2)
        self.assertEqual(account_store.load_accounts(self.path)[0]["registration_state"], "complete")

    def test_registration_has_priority_before_an_idle_attempt_starts(self):
        self.add()
        self.busy = True
        calls = []
        manager = self.manager(lambda *args, **kwargs: calls.append(args))
        manager.cycle()
        self.assertFalse(calls)
        self.assertEqual(manager.snapshot()["state"], "paused")

    def test_parallel_worker_continues_account_recovery_while_registration_runs(self):
        self.add()
        self.busy = True
        calls = []

        def completed(_cfg, email, path, **_kwargs):
            calls.append(email)
            record = account_store.load_accounts(path)[0]
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: self.busy,
            runner=completed,
            clock=lambda: self.clock,
            parallel_with_registration=True,
        )
        manager.cycle()
        self.assertEqual(calls, [EMAIL])
        self.assertEqual(account_store.load_accounts(self.path)[0]["registration_state"], "complete")
        self.assertFalse(manager.snapshot()["registration_priority"])

    def test_eight_workers_process_eight_different_accounts_concurrently(self):
        emails = [f"parallel-{index}@icloud.com" for index in range(8)]
        for email in emails:
            self.add(email, access_token="fixture-token")
        entered = set()
        entered_lock = threading.Lock()
        all_entered = threading.Event()
        releases = {email: threading.Event() for email in emails}

        def completed(_cfg, email, path, **_kwargs):
            with entered_lock:
                entered.add(email)
                if len(entered) == len(emails):
                    all_entered.set()
            releases[email].wait(timeout=3)
            record = next(row for row in account_store.load_accounts(path) if row["email"] == email)
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=completed,
            clock=lambda: self.clock,
            worker_count=8,
        )
        try:
            manager.start()
            self.assertTrue(all_entered.wait(timeout=2), entered)
            self.assertEqual(manager.snapshot()["active_count"], 8)
            self.assertFalse(manager.idle.is_set())

            releases[emails[0]].set()
            self.assertTrue(self.wait_until(lambda: manager.snapshot()["active_count"] == 7))
            self.assertFalse(manager.idle.is_set())
            self.assertTrue(manager.snapshot()["active"])

            for release in releases.values():
                release.set()
            self.assertTrue(manager.idle.wait(timeout=3))
            self.assertEqual(manager.snapshot()["active_count"], 0)
            self.assertFalse(manager.snapshot()["active"])
        finally:
            for release in releases.values():
                release.set()
            manager.stop()

    def test_workers_serialize_aliases_that_share_one_pickup_resource(self):
        shared = ["shared+one@icloud.com", "shared+two@icloud.com"]
        independent = "independent@icloud.com"
        for email in shared:
            self.add(email, access_token="fixture-token", provider_ref="fixture-pickup-shared")
        # provider_ref identifies the provider group, not one mailbox. A
        # different primary address in that group must be able to run beside
        # the shared primary and its alias.
        self.add(independent, access_token="fixture-token", provider_ref="fixture-pickup-shared")
        entered = set()
        entered_lock = threading.Lock()
        two_entered = threading.Event()
        release = threading.Event()

        def completed(_cfg, email, path, **_kwargs):
            with entered_lock:
                entered.add(email)
                if len(entered) >= 2:
                    two_entered.set()
            release.wait(timeout=3)
            record = next(row for row in account_store.load_accounts(path) if row["email"] == email)
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=completed,
            clock=lambda: self.clock,
            worker_count=3,
        )
        try:
            manager.start()
            self.assertTrue(two_entered.wait(timeout=2), entered)
            with entered_lock:
                snapshot = set(entered)
            self.assertIn(independent, snapshot)
            self.assertEqual(len(snapshot.intersection(shared)), 1)
            self.assertEqual(manager.snapshot()["active_count"], 2)
        finally:
            release.set()
            manager.stop()

    def test_four_workers_never_claim_the_same_account_twice(self):
        self.add(access_token="fixture-token")
        entered = threading.Event()
        release = threading.Event()
        calls = []
        calls_lock = threading.Lock()

        def completed(_cfg, email, path, **_kwargs):
            with calls_lock:
                calls.append(email)
            entered.set()
            release.wait(timeout=3)
            record = account_store.load_accounts(path)[0]
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=completed,
            clock=lambda: self.clock,
            worker_count=4,
        )
        try:
            manager.start()
            self.assertTrue(entered.wait(timeout=2))
            time.sleep(0.2)
            self.assertEqual(calls, [EMAIL])
            self.assertEqual(manager.snapshot()["active_count"], 1)
            self.assertFalse(manager.idle.is_set())
            release.set()
            self.assertTrue(manager.idle.wait(timeout=3))
        finally:
            release.set()
            manager.stop()

    def test_parallel_issue_mailboxes_are_deleted_without_retrying_registration(self):
        rows = [
            confirmed_used_mailbox(f"mailbox-parallel-{index}@icloud.com")
            for index in range(4)
        ]
        entered = set()
        entered_lock = threading.Lock()
        all_entered = threading.Event()
        release = threading.Event()

        retry_calls = []

        def delete(email, *_args, **_kwargs):
            with entered_lock:
                entered.add(email)
                if len(entered) == len(rows):
                    all_entered.set()
            release.wait(timeout=3)
            next(row for row in rows if row["email"] == email)["deleted"] = True
            return {"deleted": 1}

        manager = self.mailbox_manager(
            rows,
            lambda email, *_args, **_kwargs: retry_calls.append(email),
            delete,
            worker_count=4,
        )
        try:
            manager.start()
            self.assertTrue(all_entered.wait(timeout=2), entered)
            self.assertEqual(manager.snapshot()["active_count"], 4)
            self.assertFalse(manager.idle.is_set())
            release.set()
            self.assertTrue(manager.idle.wait(timeout=3))
            self.assertEqual(manager._read_mailbox_retries(), {})
            self.assertEqual(retry_calls, [])
        finally:
            release.set()
            manager.stop()

    def test_identity_card_fails_and_is_recycled_without_running_recovery(self):
        reason = (
            "post_registration_security_pending: 账号已建立，密码或二步验证待补全；"
            "registration_identity_verification_required: 请完成官方身份验证"
        )
        self.add(
            security_completion_error=reason,
            registration_identity_required=True,
        )
        job = app.JobState()
        job.reset({"total": 1, "concurrency": 1})
        calls = []

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: job.running,
            runner=lambda *_args, **_kwargs: calls.append("recovery-must-not-run"),
            clock=lambda: self.clock,
            parallel_with_registration=True,
            active_registration_emails=app.foreground_account_emails,
            account_recycle_runner=lambda *args, **kwargs: (
                calls.append((args, kwargs)) or {"recycled": True}
            ),
        )
        with patch.object(app, "JOB", job):
            app.build_task_event()(1, "failed", email=EMAIL, error=reason)
            self.assertEqual(job.tasks[1]["status"], "failed")
            self.assertEqual(app.foreground_account_emails(), set())
            manager.cycle()

        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0][0], EMAIL)
        self.assertEqual(
            calls[0][1]["terminal_reason"],
            "registration_identity_verification_required",
        )
        self.assertEqual(
            account_store.load_accounts(self.path)[0]["recovery_disposition"],
            "recycled",
        )

    def test_foreground_registration_does_not_wait_for_parallel_worker(self):
        class ParallelWorker:
            def snapshot(self):
                return {"parallel_with_registration": True, "active": True}

            def wait_for_idle(self, *_args, **_kwargs):
                raise AssertionError("parallel worker must not be paused")

        job = app.JobState()
        params = {"total": 1, "concurrency": 1, "engine": "protocol", "mail_type": "icloud_api"}
        job.reset(params)
        calls = []

        async def register(_cfg, **_kwargs):
            calls.append(True)
            return []

        with patch.object(app, "IDLE_RECOVERY", ParallelWorker()), \
                patch.object(app, "JOB", job), \
                patch.object(app, "engine", return_value={"run_register": register}), \
                patch.object(app, "effective_config", return_value={}), \
                patch.object(app, "resolve_group", return_value="fixture"):
            asyncio.run(app._run_job_async(params))
        self.assertEqual(calls, [True])

    def test_account_completion_is_prioritized_before_issue_mailbox_retry(self):
        self.add()
        rows = [confirmed_used_mailbox("review@icloud.com")]
        account_calls, mailbox_calls, deleted = [], [], []

        def completed(_cfg, email, path, **_kwargs):
            account_calls.append(email)
            record = account_store.load_accounts(path)[0]
            record["registration_state"] = "complete"
            account_store.upsert_account_record(record, path)
            return record

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            mailbox_retry_path=Path(self.directory.name) / "mailbox-retries.json",
            load_config=lambda: {},
            registration_busy=lambda: True,
            runner=completed,
            clock=lambda: self.clock,
            parallel_with_registration=True,
            mailbox_issue_loader=lambda: rows,
            mailbox_retry_runner=lambda email, *_args, **_kwargs: mailbox_calls.append(email) or {"success": True},
            mailbox_delete_runner=lambda email, _ref: (
                deleted.append(email)
                or rows[0].update(deleted=True)
                or {"deleted": 1}
            ),
        )
        manager.cycle()
        self.assertEqual(account_calls, [EMAIL])
        self.assertEqual(mailbox_calls, [])
        manager.cycle()
        self.assertEqual(mailbox_calls, [])
        self.assertEqual(deleted, ["review@icloud.com"])

    def test_issue_mailbox_never_enters_registration_retry(self):
        rows = [confirmed_used_mailbox("cancelled@icloud.com")]
        retry_calls, deleted = [], []
        manager = self.mailbox_manager(
            rows,
            lambda email, *_args, **_kwargs: retry_calls.append(email),
            lambda email, _ref: deleted.append(email) or rows[0].update(deleted=True) or {"deleted": 1},
        )
        manager.cycle()
        self.assertEqual(retry_calls, [])
        self.assertEqual(deleted, ["cancelled@icloud.com"])
        self.assertEqual(manager._read_mailbox_retries(), {})
        self.assertEqual(manager.snapshot()["retry_attempt"], 0)
        self.assertIn("永久删除", manager.snapshot()["step"])

    def test_pending_and_blocked_mailboxes_are_deleted_immediately(self):
        rows = [
            confirmed_used_mailbox("a-review@icloud.com"),
            {"email": "b-blocked@icloud.com", "issue_kind": "verification_required",
             "state": "used", "registration_blocked": True},
        ]
        attempts = {}
        deleted = []

        def retry(email, _provider_ref, kind, **_kwargs):
            attempts[email] = attempts.get(email, 0) + 1
            self.assertEqual(
                kind,
                "pending_check" if email.startswith("a-") else "verification_required",
            )
            return {"success": False, "error": f"fixture failure {attempts[email]}"}

        def delete(email, _provider_ref):
            deleted.append(email)
            next(row for row in rows if row["email"] == email)["deleted"] = True
            return {"deleted": 1}

        manager = self.mailbox_manager(rows, retry, delete)
        for _ in range(2):
            manager.cycle()

        self.assertEqual(attempts, {})
        self.assertEqual(set(deleted), {"a-review@icloud.com", "b-blocked@icloud.com"})
        self.assertEqual(manager._read_mailbox_retries(), {})

    def test_failed_issue_delete_retries_after_five_minutes(self):
        rows = [confirmed_used_mailbox("spaced@icloud.com")]
        calls, deleted = [], []
        manager = self.mailbox_manager(
            rows,
            lambda email, *_args, **_kwargs: calls.append((email, self.clock)) or {"success": False, "error": "fixture"},
            lambda email, _ref: deleted.append((email, self.clock)) or {"deleted": 0},
        )
        manager.cycle()
        self.assertEqual(calls, [])
        self.assertEqual(deleted, [("spaced@icloud.com", 1000)])
        self.assertEqual(manager._read_mailbox_retries()["spaced@icloud.com"]["next_attempt_at"], 1300)
        for value in (1001, 1299, 1299):
            self.clock = value
            manager.wake.set()
            manager.cycle()
        self.assertEqual(len(deleted), 1)
        self.clock = 1300
        manager.cycle()
        self.assertEqual(deleted, [("spaced@icloud.com", 1000), ("spaced@icloud.com", 1300)])

    def test_issue_delete_policy_ignores_registration_retry_outcomes(self):
        rows = [confirmed_used_mailbox("network@icloud.com")]
        retry_calls, deleted = [], []
        manager = self.mailbox_manager(
            rows,
            lambda email, *_args, **_kwargs: retry_calls.append(email),
            lambda email, _ref: deleted.append(email) or rows[0].update(deleted=True) or {"deleted": 1},
        )
        manager.cycle()
        self.assertEqual(retry_calls, [])
        self.assertEqual(deleted, ["network@icloud.com"])
        self.assertEqual(manager._read_mailbox_retries(), {})

    def test_account_attempts_are_each_separated_by_ten_minutes(self):
        self.add(access_token="fixture-token")
        calls, recycled = [], []
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: calls.append(self.clock) or None,
            clock=lambda: self.clock,
            account_recycle_runner=lambda email, _ref: recycled.append((email, self.clock)) or {"recycled": True},
        )
        manager.cycle()
        self.assertEqual(calls, [1000])
        self.assertEqual(account_store.load_accounts(self.path)[0]["recovery_next_attempt_at"], 1600)
        for value in (1001, 1599, 1599):
            self.clock = value
            manager.wake.set()
            manager.cycle()
        self.assertEqual(calls, [1000])
        self.clock = 1600
        manager.cycle()
        self.assertEqual(calls, [1000, 1600])
        self.assertEqual(account_store.load_accounts(self.path)[0]["recovery_next_attempt_at"], 2200)
        self.clock = 2199
        manager.cycle()
        self.assertEqual(calls, [1000, 1600])
        self.clock = 2200
        manager.cycle()
        self.assertEqual(calls, [1000, 1600, 2200])
        self.assertEqual(recycled, [(EMAIL, 2200)])

    def test_real_otp_poll_timeout_deletes_after_three_attempts(self):
        self.add(access_token="fixture-token")
        error = (
            "等待凭据登录验证码超时 "
            "(provider=icloud_api; polls=29; 接口未返回新验证码)"
        )
        calls, recycled, logs = [], [], []

        def timed_out(_cfg, _email, _path, *, task_event, **_kwargs):
            calls.append(self.clock)
            # The protocol layer and the recovery wrapper may both report the
            # same terminal detail.  The panel should publish it only once.
            task_event(1, "failed", error=error, step=error)
            task_event(1, "failed", error=error, step="验证码已发送但收码超时")
            return {
                "recovery_outcome": "mailbox_code_timeout",
                "network_attempted": True,
                "error": error,
            }

        def delete_account(email, _ref, **_kwargs):
            recycled.append((email, self.clock))
            record = account_store.load_accounts(self.path)[0]
            removed, _remaining = account_store.delete_account_records(
                [account_store.account_delete_key(record)],
                include_records=False,
                path=self.path,
            )
            return {"account_deleted": bool(removed), "deleted_account_count": removed}

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=timed_out,
            clock=lambda: self.clock,
            log=logs.append,
            account_recycle_runner=delete_account,
        )

        manager.cycle()

        self.assertEqual(calls, [1000])
        self.assertEqual(recycled, [])
        record = account_store.load_accounts(self.path)[0]
        self.assertEqual(record["secondary_recovery_attempts"], 1)
        self.assertEqual(record["recovery_failure_kind"], "mailbox_code_timeout")
        self.assertEqual(record["recovery_next_attempt_at"], 1600)
        failures = [
            line for line in logs
            if line == f"副线程补全失败 · {EMAIL} · {error}"
        ]
        self.assertEqual(len(failures), 1)
        self.clock = 1599
        manager.cycle()
        self.assertEqual(calls, [1000])
        self.clock = 1600
        manager.cycle()
        self.assertEqual(calls, [1000, 1600])
        self.assertEqual(recycled, [])
        self.assertEqual(account_store.load_accounts(self.path)[0]["secondary_recovery_attempts"], 2)
        self.clock = 2200
        manager.cycle()
        self.assertEqual(calls, [1000, 1600, 2200])
        self.assertEqual(recycled, [(EMAIL, 2200)])
        self.assertEqual(account_store.load_accounts(self.path), [])

    def test_preexisting_mailbox_quarantine_does_not_use_an_attempt(self):
        self.add(
            access_token="fixture-token",
            secondary_recovery_attempts=1,
            recovery_failure_kind="mailbox_code_timeout",
        )
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: {"recovery_outcome": "mailbox_quarantined"},
            clock=lambda: self.clock,
            account_recycle_runner=lambda *_args, **_kwargs: self.fail("must not delete"),
        )
        manager.cycle()
        record = account_store.load_accounts(self.path)[0]
        self.assertEqual(record["secondary_recovery_attempts"], 1)
        self.assertEqual(record["recovery_failure_kind"], "mailbox_code_timeout")
        self.assertEqual(record["recovery_next_attempt_at"], 1600)

    def test_unsaved_issue_mailbox_is_deleted_before_any_registration_retry(self):
        rows = [confirmed_used_mailbox("saved-on-third@icloud.com")]
        calls, deleted = [], []

        def retry(email, *_args, **_kwargs):
            calls.append(email)
            return {"success": False, "account_saved": len(calls) == 3,
                    "error": "security completion pending"}

        manager = self.mailbox_manager(
            rows,
            retry,
            lambda email, _ref: deleted.append(email) or rows[0].update(deleted=True) or {"deleted": 1},
        )
        manager.cycle()

        self.assertEqual(calls, [])
        self.assertEqual(deleted, ["saved-on-third@icloud.com"])
        self.assertEqual(manager._read_mailbox_retries(), {})
        self.assertIn("永久删除", manager.snapshot()["step"])

    def test_failed_issue_delete_schedule_survives_worker_restart(self):
        rows = [{"email": "persistent@icloud.com", "issue_kind": "verification_required",
                 "state": "used", "registration_blocked": True}]
        retry_calls, deleted = [], []
        retry = lambda email, *_args, **_kwargs: retry_calls.append(email)
        delete = lambda email, _ref: deleted.append((email, self.clock)) or {"deleted": 0}
        self.mailbox_manager(rows, retry, delete).cycle()
        self.clock = 1299
        restarted = self.mailbox_manager(rows, retry, delete)
        restarted.cycle()
        self.assertEqual(deleted, [("persistent@icloud.com", 1000)])
        self.clock = 1300
        restarted.cycle()
        self.assertEqual(deleted, [
            ("persistent@icloud.com", 1000),
            ("persistent@icloud.com", 1300),
        ])
        self.assertEqual(retry_calls, [])

    def test_available_mailbox_is_never_selected_for_auto_delete(self):
        rows = [{"email": "restored@icloud.com", "issue_kind": "", "state": "available"}]
        calls, deleted = [], []
        manager = self.mailbox_manager(
            rows,
            lambda email, *_args, **_kwargs: calls.append(email) or {"success": False},
            lambda email, _ref: deleted.append(email) or {"deleted": 1},
        )
        manager.cycle()
        self.assertEqual(len(calls), 0)
        self.clock += 2000
        manager.cycle()
        self.assertEqual(len(calls), 0)
        self.assertEqual(deleted, [])
        self.assertEqual(manager._read_mailbox_retries(), {})

    def test_restored_review_without_terminal_evidence_is_not_deleted(self):
        rows = [{"email": "restored-review@icloud.com", "state": "available", "issue_kind": ""}]
        calls, deleted = [], []
        manager = self.mailbox_manager(
            rows,
            lambda email, _ref, kind, **_kwargs: calls.append((email, kind, self.clock)) or {"success": False},
            lambda email, _ref: deleted.append(email) or rows[0].update(deleted=True) or {"deleted": 1},
        )
        queued = manager.schedule_restored_mailbox_reviews([{
            "email": "restored-review@icloud.com",
            "provider_ref": "icloud_api#1",
        }])
        self.assertEqual(queued, 1)
        manager.cycle()
        self.assertEqual(calls, [])
        self.assertEqual(deleted, [])
        self.assertEqual(manager._read_mailbox_retries(), {})

    def test_stale_retry_record_still_obeys_immediate_delete_policy(self):
        rows = [confirmed_used_mailbox("stale@icloud.com")]
        deleted = []
        manager = self.mailbox_manager(
            rows, lambda *_args, **_kwargs: {"success": False, "no_attempt": True},
            lambda email, _ref: deleted.append(email) or {"deleted": 1},
        )
        manager._write_mailbox_retries({"stale@icloud.com": {
            "email": "stale@icloud.com", "kind": "pending_check", "attempts": 2,
        }})
        manager.cycle()
        self.assertEqual(deleted, ["stale@icloud.com"])
        self.assertEqual(manager._read_mailbox_retries(), {})

    def test_exhausted_retry_delete_noop_backs_off_instead_of_looping_every_cycle(self):
        rows = [confirmed_used_mailbox("exhausted@icloud.com")]
        deleted = []
        manager = self.mailbox_manager(
            rows, lambda *_args, **_kwargs: {"success": False},
            lambda email, _ref: deleted.append(email) or {"deleted": 0},
        )
        manager.cycle()
        self.assertEqual(len(deleted), 1)
        self.clock = 1299
        manager.cycle()
        self.assertEqual(len(deleted), 1)

    def test_foreground_active_checkpoint_is_not_selected_for_background_completion(self):
        self.add()
        calls = []
        active = {EMAIL}
        manager = IdleRecovery(
            accounts_path=self.path, settings_path=self.settings,
            load_config=lambda: {}, registration_busy=lambda: True,
            runner=lambda *_args, **_kwargs: calls.append(True), clock=lambda: self.clock,
            parallel_with_registration=True, active_registration_emails=lambda: active,
        )
        manager.cycle()
        self.assertEqual(calls, [])
        active.clear()
        manager.cycle()
        self.assertEqual(calls, [True])

    def test_failures_back_off_and_the_schedule_survives_a_new_manager(self):
        self.add()
        calls = []
        def failed(*_args, **_kwargs):
            calls.append(True)
            return None
        manager = self.manager(failed)
        manager.cycle()
        self.assertEqual(len(calls), 1)
        self.assertEqual(account_store.load_accounts(self.path)[0]["recovery_next_attempt_at"], 1600)
        self.clock = 1599
        self.manager(failed).cycle()
        self.assertEqual(len(calls), 1)
        self.clock = 1600
        self.manager(failed).cycle()
        self.assertEqual(len(calls), 2)
        self.assertEqual(account_store.load_accounts(self.path)[0]["recovery_next_attempt_at"], 2200)

    def test_proxy_transport_failures_rotate_without_consuming_three_attempts(self):
        self.add(access_token="fixture-token")
        clock = [1000]
        recycle_calls = []

        def proxy_failure(*_args, **_kwargs):
            return {"recovery_outcome": "proxy_transport", "error": "curl: (28) timeout"}

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=proxy_failure,
            clock=lambda: clock[0],
            account_recycle_runner=lambda *args: recycle_calls.append(args) or {"recycled": True},
        )
        for _ in range(3):
            manager.cycle()
            next_at = account_store.load_accounts(self.path)[0]["recovery_next_attempt_at"]
            self.assertEqual(next_at, clock[0] + SECONDARY_RETRY_INTERVAL_SECONDS)
            clock[0] = next_at
        record = account_store.load_accounts(self.path)[0]
        self.assertEqual(int(record.get("secondary_recovery_attempts") or 0), 0)
        self.assertEqual(record["recovery_proxy_failures"], 3)
        self.assertEqual(recycle_calls, [])
        self.assertEqual(record.get("recovery_disposition") or "", "")

    def test_three_effective_failures_recycle_only_the_mailbox_and_preserve_account(self):
        self.add(access_token="fixture-token", password="fixture-password")
        clock = [1000]
        attempts, recycled = [], []

        def failure(_cfg, email, _path, **_kwargs):
            attempts.append(email)
            return None

        def recycle(email, provider_ref):
            current = account_store.load_accounts(self.path)[0]
            self.assertEqual(current["secondary_recovery_attempts"], 3)
            self.assertEqual(current["recovery_disposition"], "recycle_pending")
            self.assertEqual(current["password"], "fixture-password")
            recycled.append((email, provider_ref))
            return {"recycled": True}

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=failure,
            clock=lambda: clock[0],
            account_recycle_runner=recycle,
        )
        for _ in range(3):
            manager.cycle()
            clock[0] = float(account_store.load_accounts(self.path)[0].get("recovery_next_attempt_at") or clock[0])
        record = account_store.load_accounts(self.path)[0]
        self.assertEqual(len(attempts), 3)
        self.assertEqual(len(recycled), 1)
        self.assertEqual(record["recovery_disposition"], "recycled")
        self.assertEqual(record["password"], "fixture-password")
        self.assertFalse(account_recovery.recovery_view(record)["recovery_pending"])

    def test_three_effective_failures_permanently_delete_account_when_runner_confirms(self):
        self.add(access_token="fixture-token", password="fixture-password")
        clock = [1000]
        outcomes = []

        def delete_account(email, _provider_ref):
            record = account_store.load_accounts(self.path)[0]
            removed, _remaining = account_store.delete_account_records(
                [account_store.account_delete_key(record)],
                include_records=False,
                path=self.path,
            )
            self.assertEqual(removed, 1)
            return {"account_deleted": True, "deleted_account_count": 1}

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: None,
            clock=lambda: clock[0],
            account_recycle_runner=delete_account,
            outcome_callback=lambda email, outcome: outcomes.append((email, outcome)),
        )
        for _ in range(3):
            manager.cycle()
            rows = account_store.load_accounts(self.path)
            if rows:
                clock[0] = float(rows[0].get("recovery_next_attempt_at") or clock[0])

        self.assertEqual(account_store.load_accounts(self.path), [])
        self.assertEqual(outcomes, [(EMAIL, "deleted")])
        self.assertIn("永久删除", manager.snapshot()["step"])

    def test_terminal_account_verdict_recycles_after_one_recovery_pass(self):
        self.add(access_token="fixture-token", password="fixture-password")
        recycled = []

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: {
                "recovery_outcome": "terminal_account",
                "error": "account has been deleted or deactivated",
            },
            clock=lambda: self.clock,
            account_recycle_runner=lambda email, provider_ref: (
                recycled.append((email, provider_ref)) or {"recycled": True}
            ),
        )
        manager.cycle()
        record = account_store.load_accounts(self.path)[0]
        self.assertEqual(len(recycled), 1)
        self.assertEqual(record["secondary_recovery_attempts"], 3)
        self.assertEqual(record["recovery_disposition"], "recycled")

    def test_deferred_recycle_never_reopens_network_recovery(self):
        self.add(access_token="fixture-token", password="fixture-password")
        clock = [1000]
        recycle_calls = []

        def failure(*_args, **_kwargs):
            return None

        def verify_before_recycle(email, provider_ref):
            recycle_calls.append((email, provider_ref))
            return {
                "recycled": False,
                "defer": True,
                "mailbox_healthy": True,
                "retry_after": 1800,
                "error": "取件链接可访问，禁止回收",
            }

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=failure,
            clock=lambda: clock[0],
            account_recycle_runner=verify_before_recycle,
        )
        for index in range(3):
            manager.cycle()
            record = account_store.load_accounts(self.path)[0]
            if index < 2:
                clock[0] = float(record["recovery_next_attempt_at"])
        record = account_store.load_accounts(self.path)[0]
        self.assertEqual(len(recycle_calls), 1)
        self.assertEqual(record["secondary_recovery_attempts"], 3)
        self.assertEqual(record.get("recovery_disposition") or "", "recycle_pending")
        self.assertEqual(record["recovery_next_attempt_at"], clock[0] + 1800)
        self.assertEqual(record["recovery_failure_kind"], "completion_failed")
        self.assertTrue(account_recovery.recovery_view(record)["recovery_pending"])
        self.assertFalse(account_recovery.recovery_view(record)["can_continue"])

    def test_recycle_pending_restart_retries_only_recycle_not_network(self):
        self.add(access_token="fixture-token", secondary_recovery_attempts=3,
                 recovery_disposition="recycle_pending")
        clock = [1000]
        recycle_results = iter([{"recycled": False}, {"recycled": True}])
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: self.fail("network recovery must not rerun"),
            clock=lambda: clock[0],
            account_recycle_runner=lambda *_args: next(recycle_results),
        )
        manager.cycle()
        first = account_store.load_accounts(self.path)[0]
        self.assertEqual(first["recovery_disposition"], "recycle_pending")
        clock[0] = first["recovery_next_attempt_at"]
        manager.cycle()
        self.assertEqual(account_store.load_accounts(self.path)[0]["recovery_disposition"], "recycled")

    def test_legacy_three_of_three_row_never_reruns_network_recovery(self):
        self.add(access_token="fixture-token", secondary_recovery_attempts=3)
        recycle_calls = []
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: self.fail("network recovery must not rerun"),
            clock=lambda: 1000,
            account_recycle_runner=lambda *args: recycle_calls.append(args) or {"recycled": True},
        )
        manager.cycle()
        row = account_store.load_accounts(self.path)[0]
        self.assertEqual(len(recycle_calls), 1)
        self.assertEqual(row["recovery_disposition"], "recycled")

    def test_parallel_workers_share_one_recovery_store_scan(self):
        self.add(access_token="fixture-token")
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: None,
            clock=lambda: self.clock,
            worker_count=24,
        )
        calls = []

        def loader(_path):
            calls.append(True)
            # Simulate the old 2 GiB query taking longer than the cache TTL.
            # The timestamp must be recorded after this returns; otherwise the
            # next waiting scheduler immediately repeats the same scan.
            self.clock += 20
            return account_store.load_accounts(self.path)

        first = manager._load_recovery_scan(loader)
        second = manager._load_recovery_scan(loader)
        self.assertEqual(len(calls), 1)
        self.assertEqual(first[0]["email"], EMAIL)
        self.assertEqual(second[0]["email"], EMAIL)
        self.assertIs(first[0], second[0])

    def test_maintenance_pause_makes_no_attempt_after_restart(self):
        self.add()
        calls = []
        manager = self.manager(lambda *args, **kwargs: calls.append(True))
        self.assertTrue(manager.enabled)
        manager.set_enabled(False)
        manager.cycle()
        self.assertEqual(calls, [])
        self.assertEqual(manager.snapshot()["state"], "disabled")
        restored = self.manager(lambda *args, **kwargs: calls.append(True))
        restored.cycle()
        self.assertFalse(restored.enabled)
        self.assertEqual(calls, [])

    def test_legacy_automatic_pause_resumes_after_upgrade(self):
        self.settings.write_text('{"enabled":false,"pause_reason":"no_progress"}', encoding="utf-8")
        manager = self.manager(lambda *_args, **_kwargs: None)
        self.assertTrue(manager.enabled)
        self.assertFalse(manager.snapshot()["resuming"])
        self.assertEqual(manager.snapshot()["active_limit"], RECOVERY_RESUME_WORKERS)
        self.assertEqual(manager.snapshot()["pause_reason"], "")

    def test_idle_manual_resume_ramps_without_waiting_for_account_success(self):
        clock = [1000.0]
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            clock=lambda: clock[0],
            worker_count=100,
            memory_status=lambda: {
                "total_mb": 10 * 1024,
                "available_mb": 8 * 1024,
                "percent": 20.0,
            },
        )
        manager.set_enabled(False)
        manager.set_enabled(True)
        self.assertFalse(manager.snapshot()["resuming"])
        self.assertEqual(manager._active_worker_limit(1000), 2)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 6)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 10)
        clock[0] += 10
        self.assertEqual(manager._active_worker_limit(1000), 12)

    def test_interrupted_account_logs_one_pause_with_the_trigger(self):
        scenarios = (
            ("manual", "副线程已手动关闭"),
            ("shutdown", "服务正在停止"),
            ("registration", "主注册任务优先"),
        )
        for trigger, message in scenarios:
            with self.subTest(trigger=trigger):
                email = f"pause-{trigger}@example.invalid"
                path = self.path.with_name(f"{trigger}.json")
                account_store.upsert_account_record({
                    "email": email, "registration_state": "registration_incomplete",
                    "access_token": "fixture-token",
                }, path)
                logs = []
                busy = False

                def runner(_config, _email, _path, *, stop_check, task_event, **_kwargs):
                    nonlocal busy
                    if trigger == "manual":
                        manager.set_enabled(False)
                    elif trigger == "shutdown":
                        manager.halt.set()
                    else:
                        busy = True
                    self.assertTrue(stop_check())
                    task_event(1, "cancelled", error="stop requested")

                manager = IdleRecovery(
                    accounts_path=path, settings_path=path.with_suffix(".settings"),
                    load_config=lambda: {}, registration_busy=lambda: busy,
                    runner=runner, log=logs.append, clock=lambda: self.clock,
                )
                manager.cycle()
                pauses = [line for line in logs if line.startswith("副线程补全已暂停")]
                self.assertEqual(pauses, [f"副线程补全已暂停 · {email} · {message}，已保存进度"])
                self.assertFalse(account_store.load_accounts(path)[0].get("secondary_recovery_attempts"))

    def test_unattempted_icloud_slots_do_not_pause_other_accounts(self):
        for index in range(RECOVERY_NO_PROGRESS_LIMIT + 1):
            self.add(email=f"mailbox-wait-{index}@example.invalid", access_token="fixture-token")
        error = "[iCloud Pool] iCloud mailbox slot unavailable (40 total, tried 0; pickup_timeout=4, used=36)."
        logs = []

        def runner(*_args, task_event, **_kwargs):
            task_event(1, "failed", error=error)
            return {"recovery_outcome": "no_attempt", "error": error}

        manager = self.manager(runner)
        manager.log = logs.append
        for _ in range(RECOVERY_NO_PROGRESS_LIMIT + 1):
            manager.cycle()
        self.assertTrue(manager.snapshot()["enabled"])
        self.assertFalse(self.settings.exists())
        self.assertEqual(sum("不计入补全次数和全局暂停计数" in line for line in logs), RECOVERY_NO_PROGRESS_LIMIT + 1)
        self.assertFalse(any("副线程补全失败" in line for line in logs))
        for record in account_store.load_accounts(self.path):
            self.assertFalse(record.get("secondary_recovery_attempts"))
            self.assertEqual(record["recovery_next_attempt_at"], self.clock + SECONDARY_RETRY_INTERVAL_SECONDS)

    def test_no_progress_never_pauses_unrelated_pending_accounts(self):
        for index in range(RECOVERY_NO_PROGRESS_LIMIT + 2):
            self.add(email=f"fixture-{index}@example.invalid", access_token="fixture-token")
        runner = Mock(return_value={"recovery_outcome": "no_attempt", "error": "fixture timeout"})
        manager = self.manager(runner)
        for _ in range(RECOVERY_NO_PROGRESS_LIMIT + 2):
            manager.cycle()
        self.assertEqual(runner.call_count, RECOVERY_NO_PROGRESS_LIMIT + 2)
        self.assertTrue(manager.snapshot()["enabled"])
        self.assertEqual(manager.snapshot()["pause_reason"], "")
        restored = self.manager(runner)
        restored.cycle()
        self.assertTrue(restored.enabled)
        self.assertEqual(restored.snapshot()["pause_reason"], "")
        self.assertEqual(runner.call_count, RECOVERY_NO_PROGRESS_LIMIT + 2)
        records = account_store.load_accounts(self.path)
        self.assertEqual(len(records), RECOVERY_NO_PROGRESS_LIMIT + 2)
        self.assertTrue(all(not record.get("secondary_recovery_attempts") for record in records))
        self.assertTrue(all(not record.get("recovery_disposition") for record in records))
        deferred = [record["recovery_next_attempt_at"] for record in records if record.get("recovery_next_attempt_at")]
        self.assertEqual(deferred, [self.clock + SECONDARY_RETRY_INTERVAL_SECONDS] * (RECOVERY_NO_PROGRESS_LIMIT + 2))

    def test_resume_limits_workers_until_a_recovery_succeeds_even_after_restart(self):
        for index in range(RECOVERY_RESUME_WORKERS + 1):
            self.add(email=f"resume-{index}@example.invalid", access_token="fixture-token")
        release = threading.Event()
        runner = Mock(side_effect=lambda *_args, **_kwargs: (
            release.wait(5) and {"registration_state": "complete"}
        ))
        setting = self.manager(runner)
        setting.set_enabled(False)
        self.busy = True
        setting.set_enabled(True)
        manager = self.manager(runner)
        self.busy = False
        workers = [threading.Thread(target=manager.cycle) for _ in range(RECOVERY_RESUME_WORKERS)]
        try:
            for worker in workers:
                worker.start()
            self.assertTrue(self.wait_until(lambda: runner.call_count == RECOVERY_RESUME_WORKERS))
            manager.cycle()
            self.assertEqual(runner.call_count, RECOVERY_RESUME_WORKERS)
            self.assertTrue(manager.snapshot()["resuming"])
        finally:
            release.set()
            for worker in workers:
                worker.join(timeout=5)
        self.assertFalse(manager.snapshot()["resuming"])
        self.assertFalse(self.manager(runner).snapshot()["resuming"])

    def test_status_contains_no_account_credentials(self):
        self.add(password="fixture-password", totp_secret="JBSWY3DPEHPK3PXP", registration_recovery_kind="existing_mfa")
        manager = self.manager(lambda *args, **kwargs: None)
        manager.cycle()
        public = json.dumps(manager.snapshot())
        self.assertNotIn("fixture-password", public)
        self.assertNotIn("JBSWY3DPEHPK3PXP", public)


if __name__ == "__main__":
    unittest.main()
