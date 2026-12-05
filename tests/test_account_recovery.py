"""Interrupted account recovery uses fixtures; never contact auth providers."""
from __future__ import annotations

import base64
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
import mail
import mailbox_panel
import account_recovery as recovery
from common.account_activity import account_operation, active_account_emails
from common import account_store
from common import mailbox_pickup_health as pickup_health
from fastapi import HTTPException
from idle_recovery import IdleRecovery
from register import protocol

EMAIL = "owner@icloud.com"
ALIAS = mail.split_mailbox_address(EMAIL)
SECRET = "JBSWY3DPEHPK3PXP"
CFG = {"mail": {"providers": [{"type": "icloud_api", "enable": True,
    "mailboxes": EMAIL + "----https://fixture.invalid/private-pickup"}]}, "proxy": {"enabled": False}}


def session(email=ALIAS):
    payload = {"client_id": protocol.chatgpt_oauth_client_id, "email": email,
        "https://api.openai.com/auth": {"chatgpt_account_id": "fixture-account"}}
    encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return {"access_token": "e30." + encoded + ".fixture", "session_token": "fixture-session",
        "account_id": "fixture-account"}


class AccountRecoveryTests(unittest.TestCase):
    def test_supplier_read_timeout_is_infrastructure_failure(self):
        self.assertEqual(
            recovery._recovery_transient_failure_kind(
                '等待补密码验证码超时 (last_error=取件服务读取超时（错误代码=PICKUP_READ_TIMEOUT）)'
            ),
            'no_attempt',
        )

    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "accounts.json"
        network = patch.object(protocol, "create_session", side_effect=AssertionError("Unexpected external session in fixture test"))
        network.start()
        self.addCleanup(network.stop)
        pickup = patch.object(mailbox_panel, "prepare_icloud_account_recovery", return_value=False)
        pickup.start()
        self.addCleanup(pickup.stop)

    def add(self, email=ALIAS, **fields):
        account_store.upsert_account_record({"email": email, "registration_state": "registration_incomplete",
            "registration_recovery_kind": "security_pending", **fields}, self.path)

    def run_recovery(self, **kwargs):
        events = []
        result = recovery.recover_account(CFG, ALIAS, self.path, stop_check=kwargs.get("stop_check", lambda: False),
            pause_check=lambda: False, task_event=lambda i, status=None, **fields: events.append((status, fields)))
        return result, events

    def test_only_established_session_history_creates_an_automatic_checkpoint(self):
        state = {EMAIL: {"state": "used", "reason": "existing_account_mfa_credentials_missing"},
            ALIAS: {"state": "failed", "reason": "等待补密码验证码超时"}}
        history = {ALIAS: {"session_established": True, "received": True, "error": "等待补密码验证码超时"}}
        with patch.object(mail, "_load_state", return_value=state), patch.object(mailbox_panel, "registration_history", return_value=history), patch("common.mailbox_pickup_health.pickup_health_snapshot", return_value={}):
            self.assertEqual(recovery.reconcile_accounts(CFG, ROOT / "engine", self.path, "fixture-group"), 1)
            self.assertEqual(recovery.reconcile_accounts(CFG, ROOT / "engine", self.path, "fixture-group"), 0)
        rows = account_store.load_account_public_views(None, self.path)
        self.assertEqual(len(rows), 1)
        self.assertTrue(all(row["registration_state"] == "registration_incomplete" for row in rows))
        self.assertTrue(all(not row["has_access_token"] and not row["has_password"] for row in rows))
        self.assertEqual(rows[0]["email"], ALIAS)
        self.assertTrue(recovery.recovery_view(rows[0])["can_continue"])

    def test_existing_mfa_is_not_labeled_as_successful_registration(self):
        with patch.object(mail, "_load_state", return_value={EMAIL: {"state": "used", "reason": "existing_account_mfa_credentials_missing"}}), patch.object(mailbox_panel, "registration_history", return_value={}), patch("common.mailbox_pickup_health.pickup_health_snapshot", return_value={}):
            row = mailbox_panel.list_icloud_mailboxes(CFG, [], ROOT / "engine")[0]
        self.assertNotEqual(row["registration_state"], "complete")
        self.assertTrue(row["registration_blocked"])
        self.assertFalse(row["registered"])
        self.assertFalse(row["needs_original_credentials"])
        self.assertFalse(row["can_restore"])
        self.assertFalse(row["can_continue"])

    def test_migration_preserves_preexisting_credentials_and_completed_rows(self):
        self.add(EMAIL, registration_state="complete", password="keep-original", access_token="keep-token")
        with patch.object(mailbox_panel, "list_icloud_mailboxes", return_value=[{"email": EMAIL, "registered": True, "aliases": []}]):
            self.assertEqual(recovery.reconcile_accounts(CFG, ROOT / "engine", self.path), 0)
        self.assertEqual(recovery.find_account(EMAIL, self.path)["password"], "keep-original")

    def test_import_stays_pending_and_never_leaks_the_original_credentials(self):
        self.add(EMAIL, registration_recovery_kind="existing_mfa")
        recovery.save_original_credentials(EMAIL, "fixture-original-password", SECRET, self.path)
        record = recovery.find_account(EMAIL, self.path)
        self.assertTrue(record["credentials_unverified"])
        self.assertNotEqual(record["registration_state"], "complete")
        public = json.dumps(account_store.load_account_public_views(None, self.path))
        self.assertNotIn("fixture-original-password", public)
        self.assertNotIn(SECRET, public)
        with self.assertRaises(ValueError):
            recovery.save_original_credentials(EMAIL, "pw", "123456", self.path)

    def test_partial_checkpoint_survives_timeout_and_can_be_resumed(self):
        self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
        def fail_after_session(_index, **kwargs):
            kwargs["partial_sink"](session())
            raise RuntimeError("第二轮邮件尚未到达")
        with patch.object(protocol, "repair_security_one", side_effect=fail_after_session):
            result, events = self.run_recovery()
        self.assertIsNone(result)
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["session_token"], "fixture-session")
        self.assertEqual(record["registration_state"], "security_pending")
        self.assertEqual(record["secondary_recovery_attempts"], 2)
        self.assertEqual(record["auto_recovery_attempts"], 2)
        self.assertIn("第二轮", record["security_completion_error"])
        self.assertEqual(events[-1][0], "failed")
        self.assertTrue(recovery.recovery_view(record)["can_continue"])

    def test_first_recovery_persists_a_stable_browser_identity(self):
        self.add()
        mailbox = {"address": ALIAS}

        # Exercise the real repair entry point.  setUp blocks session creation,
        # so the attempt stops immediately after the identity checkpoint and
        # cannot contact an external auth provider.
        with patch.object(
            protocol,
            "create_mailbox",
            return_value=mailbox,
        ):
            result, _events = self.run_recovery()
        self.assertIsNone(result)
        record = recovery.find_account(ALIAS, self.path)
        self.assertIsInstance(record.get("fingerprint"), dict)
        self.assertTrue(record.get("device_id"))
        self.assertTrue(mailbox.get("_allow_serialized_scope_code"))

    def test_temporary_mailbox_slot_conflict_does_not_consume_a_recovery_attempt(self):
        self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
        with patch.object(
            protocol,
            "repair_security_one",
            side_effect=RuntimeError(
                "[iCloud Pool] iCloud mailbox slot unavailable for owner+split@icloud.com "
                "(10 total; in_use=3, used=7)"
            ),
        ):
            result, events = self.run_recovery()
        self.assertEqual(result["recovery_outcome"], "no_attempt")
        self.assertEqual(result["recovery_retry_kind"], "no_attempt")
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["secondary_recovery_attempts"], 2)
        self.assertEqual(record["auto_recovery_attempts"], 2)
        self.assertIn("不占补全次数", events[-1][1]["step"])

    def test_unreadable_local_pickup_health_does_not_consume_a_recovery_attempt(self):
        self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
        with patch.object(
            protocol,
            "repair_security_one",
            side_effect=ValueError("邮箱接码检查记录无法读取，请恢复备份后重试"),
        ):
            result, events = self.run_recovery()
        self.assertEqual(result["recovery_outcome"], "no_attempt")
        self.assertEqual(result["recovery_retry_kind"], "no_attempt")
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["secondary_recovery_attempts"], 2)
        self.assertEqual(record["auto_recovery_attempts"], 2)
        self.assertIn("不占补全次数", events[-1][1]["step"])

    def test_pickup_service_outage_does_not_consume_a_recovery_attempt(self):
        self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
        with patch.object(
            protocol,
            "repair_security_one",
            side_effect=RuntimeError(
                "pickup_service_unavailable: 取件服务本轮请求均失败，无法确认新验证码是否到达"
            ),
        ):
            result, events = self.run_recovery()
        self.assertEqual(result["recovery_outcome"], "no_attempt")
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["secondary_recovery_attempts"], 2)
        self.assertEqual(record["auto_recovery_attempts"], 2)
        self.assertIn("不占补全次数", events[-1][1]["step"])

    def test_pickup_throttle_and_missing_recipient_do_not_consume_attempts(self):
        for error in (
            "pickup_rate_limited: 取件服务 HTTP 429",
            "pickup_recipient_metadata_required: 取件响应缺少真实收件人",
        ):
            with self.subTest(error=error):
                self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
                with patch.object(protocol, "repair_security_one", side_effect=RuntimeError(error)):
                    result, _events = self.run_recovery()
                self.assertEqual(result["recovery_outcome"], "no_attempt")
                record = recovery.find_account(ALIAS, self.path)
                self.assertEqual(record["secondary_recovery_attempts"], 2)

    def test_confirmed_timeout_quarantines_only_the_original_address(self):
        self.add(secondary_recovery_attempts=2)
        health_path = self.path.with_name("fixture-pickup-health.json")
        with patch.object(pickup_health, "PICKUP_HEALTH_FILE", health_path), patch.object(
            protocol,
            "repair_security_one",
            side_effect=RuntimeError(
                "等待凭据登录验证码超时 (provider=icloud_api; polls=29; 接口未返回新验证码)"
            ),
        ):
            result, events = self.run_recovery()
            self.assertEqual(result["recovery_outcome"], "mailbox_code_timeout")
            self.assertTrue(result["network_attempted"])
            records = pickup_health.pickup_health_snapshot()
            self.assertEqual([row["email"] for row in records.values()], [ALIAS])
            self.assertEqual(next(iter(records.values()))["status"], "timeout")
        self.assertIn("计入补全机会", events[-1][1]["step"])
        self.assertEqual(recovery.find_account(ALIAS, self.path)["secondary_recovery_attempts"], 2)

    def test_cloudflare_edge_failure_rotates_proxy_without_consuming_an_attempt(self):
        self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
        with patch.object(
            protocol,
            "repair_security_one",
            side_effect=RuntimeError(
                "被 Cloudflare 拦截: status=403 content_type=text/html; cf-ray=fixture"
            ),
        ):
            result, events = self.run_recovery()
        self.assertEqual(result["recovery_outcome"], "proxy_transport")
        self.assertEqual(result["recovery_retry_kind"], "proxy_transport")
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["secondary_recovery_attempts"], 2)
        self.assertEqual(record["auto_recovery_attempts"], 2)
        self.assertIn("轮换", events[-1][1]["step"])

    def test_stale_auth_transaction_is_deferred_without_consuming_an_attempt(self):
        self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
        with patch.object(
            protocol,
            "repair_security_one",
            side_effect=RuntimeError(
                "password_reset_http_409: Your sign-in session is no longer valid"
            ),
        ):
            result, events = self.run_recovery()
        self.assertEqual(result["recovery_outcome"], "no_attempt")
        self.assertEqual(result["recovery_retry_kind"], "no_attempt")
        self.assertEqual(result["retry_after"], 180)
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["secondary_recovery_attempts"], 2)
        self.assertEqual(record["auto_recovery_attempts"], 2)
        self.assertIn("不占补全次数", events[-1][1]["step"])

    def test_deleted_account_403_becomes_a_terminal_account_verdict(self):
        self.add(secondary_recovery_attempts=2, auto_recovery_attempts=2)
        with patch.object(
            protocol,
            "repair_security_one",
            side_effect=RuntimeError(
                "validate_otp_http_403: You do not have an account because it has been deleted or deactivated"
            ),
        ):
            result, _events = self.run_recovery()
        self.assertEqual(result["recovery_outcome"], "terminal_account")
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["secondary_recovery_attempts"], 2)
        self.assertEqual(record["health_status"], "invalid")
        self.assertEqual(record["last_recovery_block_reason"], "account_deactivated")
        self.assertIn("deleted or deactivated", record["security_completion_error"])

    def test_background_recovery_uses_the_protocol_otp_budget(self):
        self.add()
        captured = {}
        cfg = {
            **CFG,
            "registration": {
                "protocol_otp_timeout": 180,
                "protocol_login_otp_timeout": 180,
                "protocol_otp_poll_chunk": 45,
            },
        }

        def repaired(_index, **kwargs):
            captured.update(kwargs["mail_config"])
            return {
                **session(),
                "password": "fixture-password",
                "password_set": True,
                "totp_secret": SECRET,
                "mfa_enabled": True,
            }

        with patch.object(protocol, "repair_security_one", side_effect=repaired):
            result = recovery.recover_account(
                cfg,
                ALIAS,
                self.path,
                stop_check=lambda: False,
                pause_check=lambda: False,
                task_event=lambda *_args, **_kwargs: None,
            )
        self.assertEqual(result["registration_state"], "complete")
        self.assertEqual(captured["wait_timeout"], 180)
        self.assertEqual(captured["wait_chunk"], 45)

    def test_partial_checkpoint_on_every_failure_still_reaches_third_attempt(self):
        self.add(remote_account_created=True)
        clock = [1000]
        partial_attempts = []
        recycled = []

        def fail_after_partial(_index, **kwargs):
            partial_attempts.append(len(partial_attempts) + 1)
            kwargs["partial_sink"]({
                **session(),
                "password": f"fixture-partial-{partial_attempts[-1]}",
                "password_set": True,
            })
            raise RuntimeError(f"fixture effective failure {partial_attempts[-1]}")

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=Path(self.directory.name) / "idle.json",
            load_config=lambda: CFG,
            registration_busy=lambda: False,
            runner=recovery.recover_account,
            clock=lambda: clock[0],
            account_recycle_runner=lambda email, ref: recycled.append((email, ref)) or {"recycled": True},
        )
        observed = []
        with patch.object(protocol, "repair_security_one", side_effect=fail_after_partial):
            for expected in (1, 2, 3):
                manager.cycle()
                current = recovery.find_account(ALIAS, self.path)
                observed.append(current["secondary_recovery_attempts"])
                self.assertEqual(current["password"], f"fixture-partial-{expected}")
                clock[0] = float(current.get("recovery_next_attempt_at") or clock[0])

        self.assertEqual(partial_attempts, [1, 2, 3])
        self.assertEqual(observed, [1, 2, 3])
        self.assertEqual(len(recycled), 1)
        self.assertEqual(recovery.find_account(ALIAS, self.path)["recovery_disposition"], "recycled")

    def test_success_requires_session_password_and_mfa_and_preserves_registration_metrics(self):
        original_metrics = {"elapsed_seconds": 30, "total_bytes": 1024, "complete": True}
        self.add(registration_metrics=original_metrics)
        def repaired(_index, **kwargs):
            kwargs["task_event"](1, "success", email=ALIAS)
            return {**session(), "password": "fixture-pw", "password_set": True,
                "totp_secret": SECRET, "mfa_enabled": True}
        with patch.object(protocol, "repair_security_one", side_effect=repaired):
            result, events = self.run_recovery()
        self.assertEqual(result["registration_state"], "complete")
        self.assertEqual([status for status, _ in events].count("success"), 1)
        record = recovery.find_account(ALIAS, self.path)
        self.assertEqual(record["registration_metrics"]["elapsed_seconds"], 30)
        self.assertFalse(recovery.recovery_view(record)["recovery_pending"])

    def test_success_keeps_the_in_session_health_verdict(self):
        self.add()
        def repaired(_index, **kwargs):
            self.assertTrue(kwargs["probe_health"])
            return {
                **session(), "password": "fixture-pw", "password_set": True,
                "totp_secret": SECRET, "mfa_enabled": True,
                "status": "正常", "health_status": "alive",
                "health_checked_at": "2026-11-25T00:00:00Z",
                "health_error": "", "health_probe_error": "",
            }
        with patch.object(protocol, "repair_security_one", side_effect=repaired):
            result, _events = self.run_recovery()
        self.assertEqual(result["health_status"], "alive")
        stored = recovery.find_account(ALIAS, self.path)
        self.assertEqual(stored["health_status"], "alive")
        self.assertEqual(stored["health_checked_at"], "2026-11-25T00:00:00Z")

    def test_complete_saved_fields_close_locally_without_remote_login(self):
        self.add(
            **session(),
            password="fixture-password",
            password_set=True,
            totp_secret=SECRET,
            mfa_enabled=True,
            mfa_enrollment_pending=False,
            security_password_candidate="fixture-password",
            security_password_change_pending=True,
            security_password_change_phase="submitted",
        )
        with patch.object(protocol, "repair_security_one") as repair, patch.object(
            protocol, "login_with_password_totp_one"
        ) as login:
            result, events = self.run_recovery()
        repair.assert_not_called()
        login.assert_not_called()
        self.assertEqual(result["registration_state"], "complete")
        self.assertFalse(result["security_password_change_pending"])
        self.assertEqual(events[-1][0], "success")

    def test_prepared_password_candidate_is_verified_before_any_new_post(self):
        self.add(
            **session(),
            security_password_candidate="candidate-password",
            security_password_change_pending=True,
            security_password_change_phase="prepared",
            security_completion_error="password_reset_http_409 invalid_state",
        )

        def repaired(_index, **kwargs):
            self.assertEqual(kwargs["account"]["password"], "candidate-password")
            self.assertFalse(kwargs["direct_password_reset"])
            return {
                **session(),
                "password": "candidate-password",
                "password_set": True,
                "totp_secret": SECRET,
                "mfa_enabled": True,
            }

        verified = {**session(), "credential_login_method": "password"}
        with patch.object(
            protocol, "login_with_password_totp_one", return_value=verified
        ) as login, patch.object(
            protocol, "repair_security_one", side_effect=repaired
        ):
            result, _events = self.run_recovery()
        self.assertEqual(result["registration_state"], "complete")
        self.assertEqual(login.call_args.kwargs["password"], "candidate-password")
        self.assertFalse(result["security_password_change_pending"])

    def test_submitted_password_resumes_totp_without_a_second_reset(self):
        self.add(
            **session(),
            password="server-confirmed-password",
            password_set=True,
            security_password_candidate="server-confirmed-password",
            security_password_change_pending=True,
            security_password_change_phase="submitted",
            password_reset_required=True,
            security_completion_error="password_already_set from the older transaction",
        )

        def repaired(_index, **kwargs):
            self.assertFalse(kwargs["direct_password_reset"])
            self.assertFalse(kwargs["password_add_only"])
            self.assertEqual(
                kwargs["account"]["password"],
                "server-confirmed-password",
            )
            return {
                **session(),
                "password": "server-confirmed-password",
                "password_set": True,
                "totp_secret": SECRET,
                "mfa_enabled": True,
            }

        with patch.object(protocol, "repair_security_one", side_effect=repaired):
            result, _events = self.run_recovery()
        self.assertEqual(result["registration_state"], "complete")
        self.assertEqual(result["password"], "server-confirmed-password")
        self.assertFalse(result["security_password_change_pending"])

    def test_explicit_candidate_rejection_switches_to_direct_reset(self):
        self.add(
            **session(),
            security_password_candidate="candidate-password",
            security_password_change_pending=True,
            security_password_change_phase="prepared",
        )

        def rejected(_index, **kwargs):
            kwargs["error_sink"]("password_verify_http_401 incorrect_password")
            return None

        def repaired(_index, **kwargs):
            self.assertTrue(kwargs["direct_password_reset"])
            self.assertFalse(kwargs["password_add_only"])
            return {
                **session(),
                "password": "replacement-password",
                "password_set": True,
                "totp_secret": SECRET,
                "mfa_enabled": True,
            }

        with patch.object(
            protocol, "login_with_password_totp_one", side_effect=rejected
        ), patch.object(protocol, "repair_security_one", side_effect=repaired):
            result, _events = self.run_recovery()
        self.assertEqual(result["registration_state"], "complete")
        self.assertEqual(result["password"], "replacement-password")

    def test_ambiguous_candidate_probe_is_deferred_without_consuming_attempt(self):
        self.add(
            **session(),
            secondary_recovery_attempts=2,
            auto_recovery_attempts=2,
            security_password_candidate="candidate-password",
            security_password_change_pending=True,
            security_password_change_phase="prepared",
        )

        def ambiguous(_index, **kwargs):
            kwargs["error_sink"]("Cloudflare challenge while checking password")
            return None

        with patch.object(
            protocol, "login_with_password_totp_one", side_effect=ambiguous
        ), patch.object(protocol, "repair_security_one") as repair:
            result, events = self.run_recovery()
        repair.assert_not_called()
        self.assertEqual(result["recovery_outcome"], "no_attempt")
        self.assertEqual(result["retry_after"], 600)
        current = recovery.find_account(ALIAS, self.path)
        self.assertEqual(current["secondary_recovery_attempts"], 2)
        self.assertEqual(current["security_password_candidate"], "candidate-password")
        self.assertIn("不计失败", events[-1][1]["step"])

    def test_explicit_reused_password_rotates_candidate_instead_of_looping(self):
        self.add(
            **session(),
            registration_state="security_pending",
            security_password_candidate="candidate-password",
            security_password_change_pending=True,
            security_password_change_phase="retry_add",
            password_reset_required=True,
            security_completion_error="previous candidate was rejected",
        )

        def reused(_index, **kwargs):
            self.assertTrue(kwargs["direct_password_reset"])
            kwargs["password_checkpoint"]("candidate-password", "prepared")
            self.assertEqual(
                recovery.find_account(ALIAS, self.path)["security_completion_error"], ""
            )
            raise RuntimeError(
                'password_reset_http_400, detail={"error":{"code":"password_already_used"}}'
            )

        with patch.object(protocol, "repair_security_one", side_effect=reused):
            result, events = self.run_recovery()
        self.assertEqual(result["recovery_outcome"], "effective_failure")
        self.assertIn("改用新密码", events[-1][1]["step"])
        current = recovery.find_account(ALIAS, self.path)
        self.assertEqual(current["security_password_candidate"], "")
        self.assertEqual(current["security_password_previous"], "candidate-password")
        self.assertEqual(current["security_password_change_phase"], "rejected_reused")
        self.assertFalse(current["security_password_change_pending"])
        self.assertTrue(current["password_reset_required"])

        def repaired(_index, **kwargs):
            self.assertEqual(kwargs["account"]["security_password_candidate"], "")
            self.assertTrue(kwargs["direct_password_reset"])
            return {
                **session(), "password": "new-password", "password_set": True,
                "totp_secret": SECRET, "mfa_enabled": True,
            }

        with patch.object(protocol, "repair_security_one", side_effect=repaired):
            completed, _events = self.run_recovery()
        self.assertEqual(completed["registration_state"], "complete")
        self.assertEqual(completed["password"], "new-password")
        self.assertEqual(completed["security_password_previous"], "")

    def test_saved_reused_password_skips_extra_candidate_login(self):
        self.add(
            **session(),
            registration_state="security_pending",
            security_password_candidate="reused-password",
            security_password_change_pending=True,
            security_password_change_phase="prepared",
            password_reset_required=True,
            security_completion_error=(
                'password_reset_http_400, detail={"error":{"code":"password_already_used"}}'
            ),
        )

        def repaired(_index, **kwargs):
            self.assertEqual(kwargs["account"]["security_password_candidate"], "")
            self.assertEqual(kwargs["account"]["security_password_previous"], "reused-password")
            self.assertTrue(kwargs["direct_password_reset"])
            return {
                **session(), "password": "fresh-password", "password_set": True,
                "totp_secret": SECRET, "mfa_enabled": True,
            }

        with patch.object(protocol, "login_with_password_totp_one") as login, patch.object(
            protocol, "repair_security_one", side_effect=repaired
        ):
            completed, _events = self.run_recovery()
        login.assert_not_called()
        self.assertEqual(completed["registration_state"], "complete")
        self.assertEqual(completed["password"], "fresh-password")
        self.assertEqual(completed["security_password_previous"], "")

    def test_sqlite_clears_completed_security_checkpoints(self):
        path = Path(self.directory.name) / "security-checkpoints.sqlite3"
        original = {
            "email": ALIAS,
            "registration_state": "security_pending",
            "security_password_candidate": "old-candidate",
            "security_password_previous": "earlier-candidate",
            "security_password_change_pending": True,
            "security_password_change_phase": "prepared",
            "password_reset_required": True,
            "credentials_unverified": True,
            "mfa_enrollment_pending": True,
        }
        account_store.upsert_account_record(original, path)
        cleared = {
            **original,
            "registration_state": "complete",
            "security_password_candidate": "",
            "security_password_previous": "",
            "security_password_change_pending": False,
            "security_password_change_phase": "",
            "password_reset_required": False,
            "credentials_unverified": False,
            "mfa_enrollment_pending": False,
        }
        account_store.upsert_account_record(cleared, path)
        stored = account_store.load_accounts(path)[0]
        for key in (
            "security_password_candidate", "security_password_previous",
            "security_password_change_pending", "security_password_change_phase",
            "password_reset_required", "credentials_unverified",
            "mfa_enrollment_pending",
        ):
            self.assertEqual(stored[key], cleared[key], key)

    def test_simultaneous_recovery_for_one_email_runs_remote_repair_only_once(self):
        self.add(password="stale-password")
        entered = threading.Event()
        release = threading.Event()
        calls = []
        results = []

        def repaired(_index, **_kwargs):
            calls.append(threading.get_ident())
            entered.set()
            release.wait(3)
            return {**session(), "password": "winner-password", "password_set": True,
                    "totp_secret": SECRET, "mfa_enabled": True}

        def run():
            results.append(self.run_recovery()[0])

        with patch.object(protocol, "repair_security_one", side_effect=repaired):
            first = threading.Thread(target=run)
            second = threading.Thread(target=run)
            first.start()
            self.assertTrue(entered.wait(2))
            second.start()
            # Give the second worker time to reserve the same-email gate.  If
            # mutual exclusion is broken it will enter the mocked repair too.
            time.sleep(0.1)
            self.assertEqual(active_account_emails(), {ALIAS})
            release.set()
            first.join(3)
            second.join(3)

        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(results), 2)
        self.assertTrue(all(row and row["registration_state"] == "complete" for row in results))
        self.assertEqual(recovery.find_account(ALIAS, self.path)["password"], "winner-password")
        self.assertEqual(active_account_emails(), set())

    def test_waiting_recovery_reloads_fresh_completed_record_after_account_gate(self):
        self.add(password="stale-password")
        holder_ready = threading.Event()
        update_record = threading.Event()
        queued = threading.Event()
        result = []

        def holder():
            with account_operation(ALIAS, stop_check=lambda: False):
                holder_ready.set()
                update_record.wait(3)
                current = recovery.find_account(ALIAS, self.path)
                current.update(registration_state="complete", password="fresh-password",
                               security_completion_error="")
                account_store.upsert_account_record(current, self.path)

        def waiter():
            row = recovery.recover_account(
                CFG,
                ALIAS,
                self.path,
                stop_check=lambda: False,
                pause_check=lambda: False,
                task_event=lambda _i, status=None, **_fields: queued.set() if status == "queued" else None,
            )
            result.append(row)

        owner = threading.Thread(target=holder)
        owner.start()
        self.assertTrue(holder_ready.wait(2))
        with patch.object(protocol, "repair_security_one") as repair:
            waiting = threading.Thread(target=waiter)
            waiting.start()
            self.assertTrue(queued.wait(2))
            update_record.set()
            owner.join(3)
            waiting.join(3)
        repair.assert_not_called()
        self.assertFalse(owner.is_alive())
        self.assertFalse(waiting.is_alive())
        self.assertEqual(result[0]["registration_state"], "complete")
        self.assertEqual(result[0]["password"], "fresh-password")
        self.assertEqual(active_account_emails(), set())

    def test_account_gate_wait_can_be_cancelled_without_stale_record_write(self):
        self.add(password="keep-password", security_completion_error="keep-error")
        holder_ready = threading.Event()
        release_holder = threading.Event()
        stop = threading.Event()
        queued = threading.Event()
        result = []
        events = []

        def holder():
            with account_operation(ALIAS, stop_check=lambda: False):
                holder_ready.set()
                release_holder.wait(3)

        def waiter():
            result.append(recovery.recover_account(
                CFG,
                ALIAS,
                self.path,
                stop_check=stop.is_set,
                pause_check=lambda: False,
                task_event=lambda _i, status=None, **fields: (
                    events.append((status, fields)),
                    queued.set() if status == "queued" else None,
                ),
            ))

        owner = threading.Thread(target=holder)
        owner.start()
        self.assertTrue(holder_ready.wait(2))
        with patch.object(protocol, "repair_security_one") as repair:
            waiting = threading.Thread(target=waiter)
            waiting.start()
            self.assertTrue(queued.wait(2))
            self.assertEqual(active_account_emails(), {ALIAS})
            stop.set()
            waiting.join(3)
        repair.assert_not_called()
        self.assertFalse(waiting.is_alive())
        self.assertEqual(result, [None])
        self.assertEqual(events[-1][0], "cancelled")
        current = recovery.find_account(ALIAS, self.path)
        self.assertEqual(current["password"], "keep-password")
        self.assertEqual(current["security_completion_error"], "keep-error")
        # The holder remains visible until it exits; then the registry is empty.
        self.assertEqual(active_account_emails(), {ALIAS})
        release_holder.set()
        owner.join(3)
        self.assertFalse(owner.is_alive())
        self.assertEqual(active_account_emails(), set())

    def test_partial_security_fields_never_count_as_a_success(self):
        self.add()
        with patch.object(protocol, "repair_security_one", return_value={"password": "fixture-pw", "password_set": True}):
            result, events = self.run_recovery()
        self.assertIsNone(result)
        self.assertEqual(events[-1][0], "failed")
        self.assertNotEqual(recovery.find_account(ALIAS, self.path)["registration_state"], "complete")

    def test_original_mfa_requires_credentials_before_any_remote_attempt(self):
        self.add(registration_recovery_kind="existing_mfa", mfa_enabled=True)
        with patch.object(protocol, "repair_security_one") as repair, patch.object(protocol, "login_with_password_totp_one") as login:
            with self.assertRaises(ValueError):
                self.run_recovery()
            repair.assert_not_called()
            login.assert_not_called()

    def test_supplied_original_credentials_use_login_and_do_not_reset_password(self):
        self.add(registration_recovery_kind="existing_mfa", password="original-pw", totp_secret=SECRET, mfa_enabled=True)
        with patch.object(protocol, "repair_security_one") as repair, patch.object(protocol, "login_with_password_totp_one", return_value=session()) as login:
            result, _ = self.run_recovery()
        repair.assert_not_called()
        self.assertEqual(login.call_args.kwargs["password"], "original-pw")
        self.assertEqual(result["registration_state"], "complete")
        self.assertEqual(result["password"], "original-pw")

    def test_recovery_rejects_another_identity_before_saving_its_session(self):
        self.add(password="original-pw", totp_secret=SECRET, mfa_enabled=True)
        with patch.object(protocol, "login_with_password_totp_one", return_value=session(EMAIL)):
            result, events = self.run_recovery()
        self.assertIsNone(result)
        self.assertEqual(events[-1][0], "failed")
        self.assertIn("不一致", events[-1][1]["error"])
        self.assertFalse(recovery.find_account(ALIAS, self.path).get("access_token"))

    def automatic_worker(self):
        worker = Mock()
        worker.lock = threading.RLock()
        worker._claimed_emails = set()
        worker.wake = threading.Event()
        worker.snapshot.return_value = {
            "enabled": True,
            "active": False,
            "pending_count": 1,
        }
        return worker

    def test_api_recovery_queues_only_the_selected_email_on_secondary_worker(self):
        self.add()
        automatic = self.automatic_worker()
        running_job = app.JobState()
        running_job.reset({"quantity_mode": "unlimited", "concurrency": 100})
        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": self.path}), \
                patch.object(app, "JOB", running_job), \
                patch.object(app, "IDLE_RECOVERY", automatic), \
                patch.object(app, "start_job") as start:
            result = json.loads(app.api_account_recover(app.CredentialQuery(email=ALIAS)).body)
        start.assert_not_called()
        self.assertTrue(result["ok"])
        self.assertTrue(automatic.wake.is_set())
        queued = recovery.find_account(ALIAS, self.path)
        self.assertEqual(queued["recovery_next_attempt_at"], 0)
        self.assertNotIn("password", result)

    def test_running_job_allows_secondary_recovery_but_blocks_credential_overwrites(self):
        self.add()
        job = app.JobState()
        job.running = True
        automatic = self.automatic_worker()
        with patch.object(app, "engine", return_value={"ACCOUNTS_FILE": self.path}), \
                patch.object(app, "JOB", job), patch.object(app, "IDLE_RECOVERY", automatic):
            result = json.loads(app.api_account_recover(app.CredentialQuery(email=ALIAS)).body)
            self.assertTrue(result["ok"])
            with self.assertRaises(HTTPException) as raised:
                app.api_original_credentials(app.OriginalCredentialPayload(
                    email=ALIAS,
                    password="fixture-pw",
                    totp_secret=SECRET,
                ))
            self.assertEqual(raised.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()
