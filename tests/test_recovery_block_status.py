"""Recovery labels and scheduling share the same persisted blocking evidence."""
from __future__ import annotations

import base64
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import account_recovery as recovery
from common import account_store
from idle_recovery import IdleRecovery
from register import protocol

EMAIL = "original@icloud.com"
REAL_PROFILE = {"name": "Fixture Owner", "birthdate": "1990-01-01", "confirmed": True}
TEST_PROFILE = {**REAL_PROFILE, "source": "generated_test", "test_confirmed": True, "confirmed": False}


class RecoveryBlockStatusTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "accounts.json"
        self.settings = Path(directory.name) / "idle.json"
        self.calls = []
        for patcher in [
            patch.object(protocol, "create_session", side_effect=AssertionError("External sessions forbidden")),
            patch("mailbox_panel.prepare_icloud_account_recovery", return_value=False),
        ]:
            patcher.start()
            self.addCleanup(patcher.stop)

    def add(self, **fields):
        row = {"email": EMAIL, "registration_state": "registration_incomplete", **fields}
        account_store.upsert_account_record(row, self.path)
        return row

    def record(self):
        return recovery.find_account(EMAIL, self.path)

    def manager(self, runner):
        return IdleRecovery(accounts_path=self.path, settings_path=self.settings, load_config=lambda: {},
            registration_busy=lambda: False, runner=runner, clock=lambda: 1000)

    def repair(self):
        return recovery.recover_account({}, EMAIL, self.path, stop_check=lambda: False,
            pause_check=lambda: False, task_event=lambda *_args, **_kwargs: None)

    def tokens(self):
        payload = {"client_id": protocol.chatgpt_oauth_client_id, "email": EMAIL,
            "https://api.openai.com/auth": {"chatgpt_account_id": "fixture-account"}}
        encoded = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
        return {"email": EMAIL, "access_token": "e30." + encoded + ".fixture",
            "session_token": "fixture-session", "account_id": "fixture-account",
            "password": "fixture-password", "password_set": True,
            "totp_secret": "JBSWY3DPEHPK3PXP", "mfa_enabled": True}

    def test_profile_requirement_and_legacy_error_pause_without_claiming_a_queue(self):
        for fields in [{"registration_profile_required": True},
                       {"security_completion_error": "registration_profile_information_required"}]:
            with self.subTest(fields=fields):
                view = recovery.recovery_view({"registration_state": "registration_incomplete", **fields})
                self.assertEqual(view["recovery_block_reason"], "profile_information_required")
                self.assertFalse(view["can_continue"])
                self.assertFalse(view["automatic_eligible"])
                self.assertIn("副线程", view["recovery_label"])
                self.assertNotIn("已加入", view["recovery_label"])

    def test_generated_profile_unlocks_block_and_invalid_profiles_do_not(self):
        generated = recovery.recovery_view({"registration_state": "registration_incomplete",
            "registration_profile_required": True, "registration_profile": TEST_PROFILE})
        self.assertTrue(generated["automatic_eligible"])
        for profile in [{**REAL_PROFILE, "confirmed": False}, {**REAL_PROFILE, "birthdate": "not-a-date"}]:
            with self.subTest(profile=profile):
                view = recovery.recovery_view({"registration_state": "registration_incomplete",
                    "registration_profile_required": True, "registration_profile": profile})
                self.assertFalse(view["automatic_eligible"])
        cached = recovery.recovery_view({"registration_state": "registration_incomplete",
            "registration_profile_required": True, "has_registration_profile": True})
        self.assertTrue(cached["automatic_eligible"])

    def test_confirmed_real_profile_can_resume_despite_required_flag(self):
        self.add(registration_profile_required=True, registration_profile=REAL_PROFILE)
        def finished(_cfg, email, path, **_kwargs):
            self.calls.append(email)
            row = self.record()
            row["registration_state"] = "complete"
            account_store.upsert_account_record(row, path)
            return row
        self.manager(finished).cycle()
        self.assertEqual(self.calls, [EMAIL])
        self.assertEqual(self.record()["registration_state"], "complete")

    def test_official_identity_block_is_recognized_from_flags_or_old_error(self):
        for fields in [{"registration_identity_required": True},
                       {"security_completion_error": "registration_identity_verification_required"},
                       {"last_reauth_error": "auth_identity_verification_required"}]:
            with self.subTest(fields=fields):
                view = recovery.recovery_view({"registration_state": "security_pending", **fields})
                self.assertEqual(view["recovery_block_reason"], "identity_verification_required")
                self.assertFalse(view["can_continue"])
                self.assertIn("官方身份验证", view["recovery_label"])

    def test_established_identity_checkpoint_is_recycled_without_rechecks(self):
        self.add(
            registration_state="security_pending",
            account_id="fixture-account",
            registration_identity_required=True,
            security_completion_error="registration_identity_verification_required",
        )
        first_view = recovery.recovery_view(self.record())
        self.assertFalse(first_view["automatic_eligible"])
        self.assertFalse(first_view["identity_auto_retry"])
        self.assertIn("等待安全回收", first_view["recovery_label"])

        recycle_calls = []
        def still_blocked(_cfg, email, path, **_kwargs):
            self.calls.append(email)
            return None

        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=still_blocked,
            clock=lambda: 1000,
            account_recycle_runner=lambda *args, **kwargs: (
                recycle_calls.append((args, kwargs)) or {"recycled": True}
            ),
        )
        manager.cycle()

        row = self.record()
        self.assertEqual(self.calls, [])
        self.assertEqual(len(recycle_calls), 1)
        self.assertEqual(
            recycle_calls[0][1]["terminal_reason"],
            "registration_identity_verification_required",
        )
        self.assertEqual(row["identity_recovery_attempts"], 0)
        self.assertEqual(row["secondary_recovery_attempts"], 0)
        self.assertEqual(row["recovery_next_attempt_at"], 0)
        self.assertEqual(row["recovery_disposition"], "recycled")
        final_view = recovery.recovery_view(row)
        self.assertFalse(final_view["automatic_eligible"])
        self.assertEqual(final_view["recovery_block_reason"], "identity_verification_recycled")
        manager.cycle()
        self.assertEqual(len(recycle_calls), 1)

    def test_legacy_post_registration_checkpoint_enters_direct_recycle(self):
        row = {
            "registration_state": "registration_incomplete",
            "registration_identity_required": True,
            "security_completion_error": (
                "post_registration_security_pending: 账号已建立，密码或二步验证待补全；"
                "registration_identity_verification_required"
            ),
        }
        view = recovery.recovery_view(row)
        self.assertFalse(view["automatic_eligible"])
        self.assertFalse(view["identity_auto_retry"])
        self.assertEqual(view["identity_recovery_attempts"], 0)

        untrusted = dict(row)
        untrusted["security_completion_error"] = "registration_identity_verification_required"
        untrusted_view = recovery.recovery_view(untrusted)
        self.assertFalse(untrusted_view["automatic_eligible"])
        self.assertEqual(
            untrusted_view["recovery_block_reason"],
            "identity_verification_required",
        )

    def test_existing_identity_verdict_does_not_send_another_proxy_request(self):
        self.add(
            registration_state="security_pending",
            account_id="fixture-account",
            registration_identity_required=True,
            security_completion_error="registration_identity_verification_required",
        )
        recycle_calls = []
        with patch.object(protocol, "repair_security_one", side_effect=AssertionError("must not retry")) as repair:
            manager = IdleRecovery(
                accounts_path=self.path,
                settings_path=self.settings,
                load_config=lambda: {},
                registration_busy=lambda: False,
                runner=recovery.recover_account,
                clock=lambda: 1000,
                account_recycle_runner=lambda *args, **kwargs: (
                    recycle_calls.append((args, kwargs)) or {"recycled": True}
                ),
            )
            manager.cycle()
        repair.assert_not_called()
        row = self.record()
        self.assertEqual(int(row.get("identity_recovery_attempts") or 0), 0)
        self.assertEqual(int(row.get("auto_recovery_attempts") or 0), 0)
        self.assertEqual(row.get("recovery_disposition"), "recycled")
        self.assertEqual(len(recycle_calls), 1)

    def test_deferred_identity_recycle_never_reenters_otp_recovery(self):
        self.add(
            registration_state="security_pending",
            registration_identity_required=True,
            security_completion_error="registration_identity_verification_required",
        )
        clock = [1000]
        recycle_results = iter((
            {"recycled": False, "defer": True, "retry_after": 60},
            {"recycled": True},
        ))
        manager = IdleRecovery(
            accounts_path=self.path,
            settings_path=self.settings,
            load_config=lambda: {},
            registration_busy=lambda: False,
            runner=lambda *_args, **_kwargs: self.calls.append("must-not-run"),
            clock=lambda: clock[0],
            account_recycle_runner=lambda *_args, **_kwargs: next(recycle_results),
        )
        manager.cycle()
        first = self.record()
        self.assertEqual(first["recovery_disposition"], "recycle_pending")
        self.assertEqual(first["secondary_recovery_attempts"], 0)
        self.assertEqual(self.calls, [])
        clock[0] = first["recovery_next_attempt_at"]
        manager.cycle()
        final = self.record()
        self.assertEqual(final["recovery_disposition"], "recycled")
        self.assertEqual(final["secondary_recovery_attempts"], 0)
        self.assertEqual(self.calls, [])

    def test_profile_step_clears_stale_identity_gate_and_enters_profile_workflow(self):
        self.add(
            registration_state="security_pending",
            account_id="fixture-account",
        )
        with patch.object(
            protocol,
            "repair_security_one",
            side_effect=RuntimeError("registration_profile_information_required"),
        ):
            self.assertIsNone(self.repair())
        row = self.record()
        self.assertFalse(row.get("registration_identity_required"))
        self.assertEqual(int(row.get("identity_recovery_attempts") or 0), 0)
        self.assertTrue(row["registration_profile_required"])
        self.assertEqual(
            recovery.recovery_view(row)["recovery_block_reason"],
            "profile_information_required",
        )

    def test_public_account_view_keeps_identity_recovery_classification_consistent(self):
        full = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "access_token": "private-token",
            "registration_identity_required": True,
            "identity_recovery_attempts": 3,
        }
        public = account_store.account_public_view(full)
        self.assertTrue(public["registration_identity_required"])
        self.assertEqual(public["identity_recovery_attempts"], 3)
        self.assertEqual(
            recovery.recovery_view(public)["recovery_block_reason"],
            recovery.recovery_view(full)["recovery_block_reason"],
        )
        history = {
            "email": EMAIL,
            "registration_state": "registration_incomplete",
            "recovered_from_history": True,
            "registration_recovery_kind": "security_pending",
            "registration_identity_required": True,
        }
        self.assertFalse(recovery.recovery_view(account_store.account_public_view(history))["identity_auto_retry"])

    def test_password_only_checkpoint_is_verification_pending_not_established_success(self):
        row = self.add(password="private-password", has_password=True,
            security_completion_error="等待协议登录验证码超时")
        view = recovery.recovery_view(row)
        self.assertIn("副线程核实注册状态", view["recovery_label"])
        self.assertTrue(view["automatic_eligible"])
        self.assertIn("不重新注册", view["recovery_hint"])
        self.assertNotIn("private-password", json.dumps(view))
        self.assertNotIn("账号已建立", view["recovery_hint"])

    def test_saved_session_and_server_created_checkpoint_have_different_hints(self):
        for fields, expected in [
            ({"has_access_token": True}, "已加入副线程补全队列（0/3）"),
            ({"session_token": "private-session"}, "已加入副线程补全队列（0/3）"),
            ({"remote_account_created": True}, "账号已创建 · 副线程恢复会话（0/3）"),
        ]:
            with self.subTest(fields=fields):
                view = recovery.recovery_view({"registration_state": "security_pending", **fields})
                self.assertEqual(view["recovery_label"], expected)
                self.assertTrue(view["automatic_eligible"])

    def test_profile_block_is_generated_before_the_recovery_worker_runs(self):
        self.add(registration_profile_required=True)
        def runner(_cfg, _email, path, **_kwargs):
            record = recovery.find_account(EMAIL, path)
            self.calls.append(record["registration_profile"])
            return None
        manager = self.manager(runner)
        manager.cycle()
        manager.cycle()
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.calls[0]["source"], "generated_test")
        self.assertTrue(recovery.recovery_view(self.record())["automatic_eligible"])

    def test_identity_error_is_persisted_and_recycled_without_attempt_count(self):
        self.add(password="fixture-password")
        def failed(*_args, **_kwargs):
            self.calls.append(True)
            raise RuntimeError("registration_identity_verification_required")
        with patch.object(protocol, "repair_security_one", side_effect=failed):
            manager = IdleRecovery(
                accounts_path=self.path,
                settings_path=self.settings,
                load_config=lambda: {},
                registration_busy=lambda: False,
                runner=recovery.recover_account,
                clock=lambda: 1000,
                account_recycle_runner=lambda *_args, **_kwargs: {"recycled": True},
            )
            manager.cycle()
        row = self.record()
        self.assertTrue(row["registration_identity_required"])
        self.assertEqual(self.calls, [True])
        self.assertEqual(row["recovery_next_attempt_at"], 0)
        self.assertEqual(row["secondary_recovery_attempts"], 0)
        self.assertEqual(row["auto_recovery_attempts"], 0)
        self.assertEqual(row["recovery_disposition"], "recycled")

    def test_profile_error_is_persisted_and_no_retry_is_scheduled_without_details(self):
        self.add(password="fixture-password")
        with patch.object(protocol, "repair_security_one", side_effect=RuntimeError("registration_profile_information_required")):
            self.assertIsNone(self.repair())
        self.assertTrue(self.record()["registration_profile_required"])
        view = recovery.recovery_view(self.record())
        self.assertEqual(view["recovery_block_reason"], "profile_information_required")

    def test_transient_mail_error_keeps_original_login_recovery_eligible(self):
        self.add(password="fixture-password")
        with patch.object(protocol, "repair_security_one", side_effect=RuntimeError("等待协议登录验证码超时")) as repair:
            result = self.repair()
        repair.assert_called_once()
        self.assertEqual(result["recovery_outcome"], "no_attempt")
        row = self.record()
        self.assertFalse(row.get("registration_identity_required"))
        self.assertNotIn("registration_profile_required", row)
        self.assertTrue(recovery.recovery_view(row)["automatic_eligible"])

    def test_success_clears_stale_block_fields_but_requires_full_valid_credentials(self):
        self.add(
            registration_state="security_pending",
            account_id="fixture-account",
            registration_profile_required=True,
            registration_profile=REAL_PROFILE,
        )
        repaired = {**self.tokens(), "registration_profile_required": True}
        with patch.object(protocol, "repair_security_one", return_value=repaired):
            result = self.repair()
        self.assertEqual(result["registration_state"], "complete")
        self.assertFalse(result["registration_profile_required"])
        self.assertFalse(result["registration_identity_required"])
        self.assertEqual(result["identity_recovery_attempts"], 0)
        self.assertEqual(result["security_completion_error"], "")
        self.assertEqual(recovery.recovery_view(result)["recovery_block_reason"], "")
        reloaded = self.record()
        self.assertFalse(reloaded["registration_identity_required"])
        self.assertEqual(reloaded["identity_recovery_attempts"], 0)

    def test_missing_mfa_credentials_remain_blocked_and_present_credentials_allow_original_login(self):
        base = {"registration_state": "registration_incomplete", "registration_recovery_kind": "existing_mfa"}
        self.assertFalse(recovery.recovery_view(base)["automatic_eligible"])
        view = recovery.recovery_view({**base, "password": "private-password", "totp_secret": "private-secret"})
        self.assertTrue(view["automatic_eligible"])
        self.assertEqual(view["recovery_block_reason"], "")
        self.assertNotIn("private-secret", json.dumps(view))


if __name__ == "__main__":
    unittest.main()
