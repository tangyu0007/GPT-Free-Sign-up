"""Critical signup/security transactions with no external network access."""
from __future__ import annotations

import base64
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
from register import protocol
from common import account_store
from common.mailbox_pickup_health import MailboxCodeTimeoutSuspended
import mailbox_panel

SECRET = "JBSWY3DPEHPK3PXP"
EMAIL = "fixture@icloud.com"


def response(data, status=200):
    return SimpleNamespace(status_code=status, json=lambda: data)


class RegistrationCompletionTests(unittest.TestCase):
    def registrar(self):
        reg = object.__new__(protocol.PlatformRegistrar)
        reg.proxy = ""
        reg.device_id = "fixture-device"
        reg._diagnostic = MagicMock()
        return reg

    def test_add_password_sends_a_new_otp_before_waiting(self):
        reg = self.registrar()
        events = []
        reg._start_password_add_authorize = MagicMock(return_value=protocol.auth_base + "/email-verification")
        reg._send_passwordless_otp = MagicMock(side_effect=lambda *a, **k: events.append("send-new"))
        reg._validate_otp = MagicMock(return_value={"continue_url": protocol.auth_base + "/reset-password/new-password"})
        reg._add_password = MagicMock(return_value={"continue_url": "https://chatgpt.com/api/auth/callback/openai?code=fixture"})
        reg._navigate_auth_step = MagicMock()
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        box = {"address": EMAIL}
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(protocol, "step"), patch.object(protocol, "wait_for_code", side_effect=lambda *a, **k: events.append("wait") or "123456"):
            self.assertEqual(reg._complete_post_registration_password(EMAIL, "confirmed-password", box, 1, skip_existing_password=True), "confirmed-password")
        self.assertEqual(events, ["send-new", "wait"])
        reg._send_passwordless_otp.assert_called_once_with(1, referer=protocol.auth_base + "/email-verification")

    def test_add_password_resends_once_without_extending_the_transaction(self):
        reg = self.registrar()
        reg._start_password_add_authorize = MagicMock(return_value=protocol.auth_base + "/email-verification")
        reg._send_passwordless_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={"continue_url": protocol.auth_base + "/reset-password/new-password"})
        reg._add_password = MagicMock(return_value={
            "continue_url": "https://chatgpt.com/api/auth/callback/openai?code=fixture"
        })
        reg._navigate_auth_step = MagicMock()
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        mail_token = protocol._MAIL_CONFIG.set({
            "wait_timeout": 180,
            "wait_chunk": 45,
            "password_otp_resend_delay": 0.01,
        })
        try:
            with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(protocol, "step"), patch.object(
                protocol, "wait_for_code", side_effect=[None, "123456"]
            ) as wait:
                result = reg._complete_post_registration_password(
                    EMAIL,
                    "confirmed-password",
                    {"address": EMAIL},
                    1,
                )
        finally:
            protocol._MAIL_CONFIG.reset(mail_token)
        self.assertEqual(result, "confirmed-password")
        self.assertEqual(wait.call_count, 2)
        self.assertEqual(reg._send_passwordless_otp.call_count, 2)

    def test_password_resend_waits_for_the_125_second_cooldown(self):
        reg = self.registrar()
        clock = [1000.0]
        wait_windows = []
        resend_times = []

        def read_code(*_args, **_kwargs):
            window = float(protocol._MAIL_CONFIG.get().get("wait_timeout") or 0)
            wait_windows.append(window)
            if len(wait_windows) == 1:
                clock[0] += window
                return None
            return "654321"

        token = protocol._MAIL_CONFIG.set({"wait_timeout": 180, "wait_chunk": 45})
        try:
            with patch.object(protocol.time, "monotonic", side_effect=lambda: clock[0]), patch.object(
                protocol, "wait_for_code", side_effect=read_code
            ), patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(protocol, "step"):
                waiter = reg._one_resend_otp_waiter(
                    {"address": EMAIL},
                    1,
                    purpose="补密码",
                    resend=lambda: resend_times.append(clock[0]),
                    first_resend_after=125,
                )
                self.assertEqual(waiter(), "654321")
        finally:
            protocol._MAIL_CONFIG.reset(token)
        self.assertEqual(resend_times, [1125.0])
        self.assertEqual(wait_windows, [125.0, 55.0])
        self.assertLessEqual(clock[0], 1180.0)

    def test_passwordless_send_is_never_automatically_replayed(self):
        reg = self.registrar()
        reg.session = MagicMock()
        reg.fingerprint = {}
        reg.clearance_user_agent = ""
        with patch.object(protocol, "_headers_with_clearance", side_effect=lambda headers, *_args: headers), patch.object(
            protocol, "request_with_local_retry", return_value=(response({}, 200), "")
        ) as request, patch.object(protocol, "step"):
            reg._send_passwordless_otp(1)
        self.assertEqual(request.call_args.kwargs["retry_attempts"], 1)

    def test_password_login_without_existing_totp_reuses_the_password_route(self):
        reg = self.registrar()
        reg._complete_chatgpt_session = MagicMock(return_value={
            "final_url": protocol.auth_base + "/log-in/password"
        })
        reg._post_auth_json = MagicMock(return_value={
            "continue_url": "https://chatgpt.com/api/auth/callback/openai?code=fixture"
        })
        reg._finish_credential_login_callback = MagicMock(return_value={
            "access_token": "fixture",
            "session_token": "fixture-session",
        })
        with patch.object(protocol, "step"):
            result = reg.login_with_password_totp(
                EMAIL,
                "confirmed-password",
                "",
                1,
            )
        self.assertEqual(result["access_token"], "fixture")
        reg._post_auth_json.assert_called_once()

    def test_email_verification_redirect_prefers_password_before_mailbox_otp(self):
        reg = self.registrar()
        reg._complete_chatgpt_session = MagicMock(return_value={
            "final_url": protocol.auth_base + "/email-verification"
        })
        reg._navigate_auth_step = MagicMock(return_value=MagicMock(
            url=protocol.auth_base + "/log-in/password"
        ))
        reg._post_auth_json = MagicMock(return_value={
            "continue_url": "https://chatgpt.com/api/auth/callback/openai?code=fixture"
        })
        reg._finish_credential_login_callback = MagicMock(return_value={
            "access_token": "fresh-at",
            "session_token": "fresh-session",
        })
        reg._verify_credential_email_step = MagicMock()
        with patch.object(protocol, "step"):
            result = reg.login_with_password_totp(
                EMAIL,
                "confirmed-password",
                "",
                1,
            )
        self.assertEqual(result["access_token"], "fresh-at")
        reg._navigate_auth_step.assert_called_once_with(
            protocol.auth_base + "/log-in/password",
            protocol.auth_base + "/email-verification",
            1,
        )
        reg._verify_credential_email_step.assert_not_called()

    def test_credential_email_step_uses_credential_otp_not_passwordless(self):
        reg = self.registrar()
        reg._send_otp = MagicMock()
        reg._send_passwordless_otp = MagicMock()
        reg._one_resend_otp_waiter = MagicMock(return_value=lambda: "123456")
        reg._validate_otp = MagicMock(return_value={"continue_url": "fixture"})
        box = {"address": EMAIL}
        token = protocol._MAIL_CONFIG.set({"providers": [{"type": "icloud_api"}]})
        try:
            with patch.object(protocol, "create_mailbox", return_value=box), patch.object(
                protocol, "mark_mailbox_code_boundary"
            ), patch.object(protocol, "mark_mailbox_result"), patch.object(protocol, "step"):
                result = reg._verify_credential_email_step(EMAIL, 1)
        finally:
            protocol._MAIL_CONFIG.reset(token)
        self.assertEqual(result["continue_url"], "fixture")
        reg._send_otp.assert_called_once_with(1)
        reg._send_passwordless_otp.assert_not_called()

    def test_credential_email_step_reuses_callers_live_mailbox_reservation(self):
        reg = self.registrar()
        reg._send_otp = MagicMock()
        reg._one_resend_otp_waiter = MagicMock(return_value=lambda: "123456")
        reg._validate_otp = MagicMock(return_value={"continue_url": "fixture"})
        box = {"address": EMAIL}
        reg._reserved_mailbox = box
        token = protocol._MAIL_CONFIG.set({"providers": [{"type": "icloud_api"}]})
        try:
            with patch.object(protocol, "create_mailbox") as create, patch.object(
                protocol, "mark_mailbox_code_boundary"
            ), patch.object(protocol, "mark_mailbox_result") as finish, patch.object(protocol, "step"):
                result = reg._verify_credential_email_step(EMAIL, 1)
        finally:
            protocol._MAIL_CONFIG.reset(token)
        self.assertEqual(result["continue_url"], "fixture")
        create.assert_not_called()
        finish.assert_not_called()

    def test_failed_send_never_waits_for_a_code_that_was_not_sent(self):
        reg = self.registrar()
        reg._start_password_add_authorize = MagicMock(return_value=protocol.auth_base + "/email-verification")
        reg._send_passwordless_otp = MagicMock(side_effect=RuntimeError("passwordless_send_otp_http_503"))
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(protocol, "step"), patch.object(protocol, "wait_for_code") as wait:
            with self.assertRaisesRegex(RuntimeError, "http_503"):
                reg._complete_post_registration_password(EMAIL, "candidate", {"address": EMAIL}, 1)
        wait.assert_not_called()

    def test_invalid_state_retry_rebuilds_without_reloading_the_password_page(self):
        reg = self.registrar()
        reg._start_password_add_authorize = MagicMock(return_value=protocol.auth_base + "/log-in/password")
        reg._send_password_reset_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={"continue_url": protocol.auth_base + "/reset-password/new-password"})
        reg._add_password = MagicMock(side_effect=[
            RuntimeError("password_reset_http_409 code=invalid_state"),
            {},
        ])
        reg._navigate_auth_step = MagicMock(return_value=SimpleNamespace(url=protocol.auth_base + "/reset-password/new-password"))
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(protocol, "step"), patch.object(protocol, "wait_for_code", side_effect=["123456", "654321"]):
            result = reg._complete_post_registration_password(EMAIL, "replacement-password", {"address": EMAIL}, 1)
        self.assertEqual(result, "replacement-password")
        self.assertEqual(reg._add_password.call_count, 2)
        self.assertEqual(reg._start_password_add_authorize.call_count, 2)
        reg._navigate_auth_step.assert_not_called()

    def test_message_only_expired_session_rebuilds_the_password_transaction(self):
        reg = self.registrar()
        reg._start_password_add_authorize = MagicMock(return_value=protocol.auth_base + "/log-in/password")
        reg._send_password_reset_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={"continue_url": protocol.auth_base + "/reset-password/new-password"})
        reg._add_password = MagicMock(side_effect=[
            RuntimeError(
                "password_reset_http_409 detail=Your sign-in session is no longer valid. "
                "Please start over to continue; code=null"
            ),
            {},
        ])
        reg._navigate_auth_step = MagicMock()
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(protocol, "step"), patch.object(
            protocol, "wait_for_code", side_effect=["123456", "654321"]
        ):
            result = reg._complete_post_registration_password(
                EMAIL, "replacement-password", {"address": EMAIL}, 1
            )
        self.assertEqual(result, "replacement-password")
        self.assertEqual(reg._add_password.call_count, 2)
        self.assertEqual(reg._start_password_add_authorize.call_count, 2)

    def test_password_submission_forwards_sentinel_so_token(self):
        reg = self.registrar()
        reg.session = MagicMock()
        reg.fingerprint = {}
        reg.clearance_user_agent = ""
        with patch.object(protocol, "_build_sentinel_headers", return_value={
            "openai-sentinel-token": "fixture-token",
            "openai-sentinel-so-token": "fixture-so-token",
        }), patch.object(protocol, "_headers_with_clearance", side_effect=lambda headers, *_args: headers), patch.object(
            protocol, "request_with_local_retry", return_value=(response({}), "")
        ) as request, patch.object(protocol, "step"):
            reg._add_password("replacement-password", 1, reset_existing=True)
        headers = request.call_args.kwargs["headers"]
        self.assertEqual(headers["openai-sentinel-token"], "fixture-token")
        self.assertEqual(headers["openai-sentinel-so-token"], "fixture-so-token")
        self.assertEqual(request.call_args.kwargs["retry_attempts"], 1)

    def test_password_is_checkpointed_before_and_after_the_remote_post(self):
        reg = self.registrar()
        reg._start_password_add_authorize = MagicMock(return_value=protocol.auth_base + "/email-verification")
        reg._send_passwordless_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={
            "continue_url": protocol.auth_base + "/reset-password/new-password"
        })
        reg._add_password = MagicMock(return_value={
            "continue_url": "https://chatgpt.com/api/auth/callback/openai?code=fixture"
        })
        reg._navigate_auth_step = MagicMock()
        checkpoints = []
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(protocol, "step"), patch.object(
            protocol, "wait_for_code", return_value="123456"
        ):
            result = reg._complete_post_registration_password(
                EMAIL,
                "checkpoint-password",
                {"address": EMAIL},
                1,
                credential_sink=lambda update: checkpoints.append(dict(update)),
            )
        self.assertEqual(result, "checkpoint-password")
        self.assertEqual(checkpoints[0]["security_password_change_phase"], "prepared")
        self.assertEqual(checkpoints[1]["security_password_change_phase"], "submitted")
        self.assertTrue(checkpoints[1]["password_set"])

    def test_durable_checkpoint_prevents_ambiguous_password_post_replay(self):
        reg = self.registrar()
        reg._start_password_add_authorize = MagicMock(
            return_value=protocol.auth_base + "/email-verification"
        )
        reg._send_passwordless_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={
            "continue_url": protocol.auth_base + "/reset-password/new-password"
        })
        reg._add_password = MagicMock(side_effect=RuntimeError(
            "password_add_http_409 detail=Your sign-in session is no longer valid"
        ))
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        checkpoints = []
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(
            protocol, "step"
        ), patch.object(protocol, "wait_for_code", return_value="123456"):
            with self.assertRaisesRegex(RuntimeError, "password_add_http_409"):
                reg._complete_post_registration_password(
                    EMAIL,
                    "checkpoint-password",
                    {"address": EMAIL},
                    1,
                    password_checkpoint=lambda candidate, phase: checkpoints.append(
                        (candidate, phase)
                    ),
                )
        self.assertEqual(checkpoints, [("checkpoint-password", "prepared")])
        self.assertEqual(reg._add_password.call_count, 1)
        self.assertEqual(reg._start_password_add_authorize.call_count, 1)

    def test_checkpointed_password_already_set_switches_to_reset_without_replay(self):
        reg = self.registrar()
        reg._start_password_add_authorize = MagicMock(
            return_value=protocol.auth_base + "/email-verification"
        )
        reg._send_passwordless_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={
            "continue_url": protocol.auth_base + "/reset-password/new-password"
        })
        reg._add_password = MagicMock(side_effect=RuntimeError(
            "password_add_http_400 code=password_already_set"
        ))
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(
            protocol, "step"
        ), patch.object(protocol, "wait_for_code", return_value="123456"):
            with self.assertRaises(protocol.PasswordResetRequired):
                reg._complete_post_registration_password(
                    EMAIL,
                    "checkpoint-password",
                    {"address": EMAIL},
                    1,
                    skip_existing_password=True,
                    password_checkpoint=lambda *_args: None,
                )
        self.assertEqual(reg._add_password.call_count, 1)
        self.assertEqual(reg._start_password_add_authorize.call_count, 1)

    def test_direct_reset_uses_a_fresh_forgot_password_transaction(self):
        reg = self.registrar()
        reg._start_forgot_password_authorize = MagicMock(
            return_value=protocol.auth_base + "/log-in/password"
        )
        reg._start_password_add_authorize = MagicMock()
        reg._navigate_auth_step = MagicMock(
            return_value=SimpleNamespace(url=protocol.auth_base + "/reset-password")
        )
        reg._send_password_reset_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={
            "continue_url": protocol.auth_base + "/reset-password/new-password"
        })
        reg._add_password = MagicMock(return_value={})
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        checkpoints = []
        with patch.object(protocol, "mark_mailbox_code_boundary"), patch.object(
            protocol, "step"
        ), patch.object(protocol, "wait_for_code", return_value="123456"):
            result = reg._complete_post_registration_password(
                EMAIL,
                "replacement-password",
                {"address": EMAIL},
                1,
                direct_password_reset=True,
                verify_reset_login=False,
                password_checkpoint=lambda candidate, phase: checkpoints.append(
                    (candidate, phase)
                ),
            )
        self.assertEqual(result, "replacement-password")
        reg._start_forgot_password_authorize.assert_called_once_with(EMAIL, 1)
        reg._start_password_add_authorize.assert_not_called()
        reg._send_password_reset_otp.assert_called_once_with(
            1,
            referer=protocol.auth_base + "/reset-password",
        )
        self.assertEqual(
            checkpoints,
            [
                ("replacement-password", "prepared"),
                ("replacement-password", "submitted"),
            ],
        )

    def test_unconfirmed_password_uses_add_route_when_reset_route_is_absent(self):
        reg = self.registrar()
        reg._start_forgot_password_authorize = MagicMock(
            side_effect=RuntimeError("password_reset_password_fallback_unavailable")
        )
        reg._start_password_add_authorize = MagicMock(
            return_value=protocol.auth_base + "/email-verification"
        )
        reg._send_passwordless_otp = MagicMock()
        reg._send_password_reset_otp = MagicMock()
        reg._validate_otp = MagicMock(return_value={
            "continue_url": protocol.auth_base + "/reset-password/new-password"
        })
        reg._add_password = MagicMock(return_value={})
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        with (
            patch.object(protocol, "mark_mailbox_code_boundary"),
            patch.object(protocol, "step"),
            patch.object(protocol.time, "sleep"),
            patch.object(protocol, "wait_for_code", return_value="123456"),
        ):
            result = reg._complete_post_registration_password(
                EMAIL, "new-password", {"address": EMAIL}, 1,
                direct_password_reset=True,
                allow_password_add_fallback=True,
                verify_reset_login=False,
            )
        self.assertEqual(result, "new-password")
        reg._start_forgot_password_authorize.assert_called_once()
        reg._start_password_add_authorize.assert_called_once()
        reg._send_password_reset_otp.assert_not_called()
        reg._send_passwordless_otp.assert_called_once()
        reg._add_password.assert_called_once_with("new-password", 1)

    def test_confirmed_existing_password_does_not_use_add_fallback(self):
        reg = self.registrar()
        reg._start_forgot_password_authorize = MagicMock(
            side_effect=RuntimeError("password_reset_password_fallback_unavailable")
        )
        reg._start_password_add_authorize = MagicMock()
        with patch.object(protocol, "mark_mailbox_code_boundary"):
            with self.assertRaisesRegex(RuntimeError, "password_reset_password_fallback_unavailable"):
                reg._complete_post_registration_password(
                    EMAIL, "replacement-password", {"address": EMAIL}, 1,
                    direct_password_reset=True,
                    allow_password_add_fallback=False,
                )
        reg._start_password_add_authorize.assert_not_called()

    def test_mfa_secret_is_saved_before_activation_and_survives_lost_response(self):
        reg = self.registrar()
        checkpoints = []
        def request(method, path, *_args):
            if path.endswith('/mfa_info'):
                return response({"mfa_enabled": False}), ""
            if path.endswith('/security_settings/info'):
                return response({}), ""
            if path.endswith('/mfa/enroll'):
                return response({"secret": SECRET, "session_id": "fixture-session", "factor": {"id": "fixture-factor"}}), ""
            self.assertEqual(path, '/backend-api/accounts/mfa/user/activate_enrollment')
            self.assertEqual(checkpoints[-1]["totp_secret"], SECRET)
            self.assertTrue(checkpoints[-1]["mfa_enrollment_pending"])
            raise RuntimeError("activation response lost")
        reg._chatgpt_mfa_request = MagicMock(side_effect=request)
        with patch.object(protocol, "_totp_code", return_value="123456"):
            with self.assertRaisesRegex(RuntimeError, "response lost"):
                reg._enroll_totp({"access_token": "fixture"}, 1, checkpoint_sink=checkpoints.append)
        self.assertEqual(checkpoints[-1]["totp_secret"], SECRET)
        self.assertFalse(checkpoints[-1]["mfa_enabled"])

    def test_mfa_activation_is_not_sent_if_saving_the_secret_fails(self):
        reg = self.registrar()
        reg._chatgpt_mfa_request = MagicMock(side_effect=[
            (response({"mfa_enabled": False}), ""), (response({}), ""),
            (response({"secret": SECRET, "session_id": "s", "factor": {"id": "f"}}), "")])
        def cannot_save(_record):
            raise OSError("fixture disk unavailable")
        with self.assertRaises(OSError):
            reg._enroll_totp({"access_token": "fixture"}, 1, checkpoint_sink=cannot_save)
        self.assertEqual(reg._chatgpt_mfa_request.call_count, 3)

    def test_saved_mfa_factor_can_be_confirmed_after_an_interruption(self):
        reg = self.registrar()
        reg._chatgpt_mfa_request = MagicMock(return_value=(response({"mfa_enabled": True, "factors": {"totp": [{"id": "fixture-factor"}]}}), ""))
        result = reg._enroll_totp({"access_token": "fixture"}, 1, existing_secret=SECRET, existing_factor_id="fixture-factor")
        self.assertFalse(result["mfa_enrollment_pending"])
        self.assertTrue(result["mfa_enabled"])
        reg._chatgpt_mfa_request.assert_called_once()
        with self.assertRaisesRegex(RuntimeError, "without_new_totp_secret"):
            reg._enroll_totp({"access_token": "fixture"}, 1, existing_secret=SECRET, existing_factor_id="unrelated-factor")

    def test_a_pre_activation_checkpoint_is_never_a_completed_account(self):
        payload = {"client_id": protocol.chatgpt_oauth_client_id,
                   "https://api.openai.com/auth": {"chatgpt_account_id": "fixture-account"}}
        token = "e30." + base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip('=') + ".fixture"
        record = {"email": EMAIL, "access_token": token, "account_id": "fixture-account", "session_token": "fixture-session",
                  "password": "fixture-password", "password_set": True, "totp_secret": SECRET,
                  "mfa_enabled": True, "mfa_enrollment_pending": True}
        with self.assertRaisesRegex(RuntimeError, "激活复核"):
            protocol._validate_protocol_account_result(record)
        record["mfa_enrollment_pending"] = False
        protocol._validate_protocol_account_result(record)
        public = account_store.account_public_view({**record, "mfa_enrollment_pending": True, "mfa_enabled": False})
        self.assertFalse(public["mfa_enabled"])
        self.assertNotIn(SECRET, json.dumps(public))

    def test_recovery_does_not_read_or_release_a_timed_out_slot(self):
        cfg = {"mail": {"providers": [{"type": "icloud_api", "mailboxes": EMAIL + "----https://fixture.invalid/private"}]}}
        with patch("common.mailbox_pickup_health.pickup_health_for", return_value={"status": "timeout", "reason_code": "code_wait_timeout"}), patch("common.mailbox_pickup_health.pickup_health_update") as update, patch.object(mailbox_panel, "read_icloud_messages") as read, patch("mail.update_mailbox_states") as state_update:
            with self.assertRaises(MailboxCodeTimeoutSuspended):
                mailbox_panel.prepare_icloud_account_recovery(cfg, EMAIL, "icloud_api#1")
        update.assert_not_called()
        read.assert_not_called()
        state_update.assert_not_called()

    def test_exact_account_recovery_can_retry_timeout_without_releasing_mailbox(self):
        cfg = {"mail": {"providers": [{
            "type": "icloud_api",
            "mailboxes": EMAIL + "----https://fixture.invalid/private",
        }]}}
        with patch(
            "common.mailbox_pickup_health.pickup_health_for",
            return_value={"status": "timeout", "reason_code": "code_wait_timeout"},
        ), patch(
            "common.mailbox_pickup_health.pickup_health_restore",
            return_value=1,
        ) as restore, patch("mail.update_mailbox_states") as state_update:
            mailbox_panel.prepare_icloud_account_recovery(
                cfg,
                EMAIL,
                "icloud_api#1",
                allow_timeout_retry=True,
            )
        restore.assert_called_once_with([{
            "email": EMAIL,
            "provider_type": "icloud_api",
            "provider_ref": "icloud_api#1",
        }])
        state_update.assert_called_once_with([EMAIL], action="used")

    def test_recovery_keeps_an_existing_account_mailbox_in_the_used_pool(self):
        cfg = {"mail": {"providers": [{"type": "icloud_api", "mailboxes": EMAIL + "----https://fixture.invalid/private"}]}}
        with patch("common.mailbox_pickup_health.pickup_health_for", return_value={}), patch("mail.update_mailbox_states") as state_update:
            mailbox_panel.prepare_icloud_account_recovery(cfg, EMAIL)
        state_update.assert_called_once_with([EMAIL], action="used")


if __name__ == '__main__':
    unittest.main()
