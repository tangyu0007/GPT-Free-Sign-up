"""Regression tests for email-first signup and confirmed credentials (no network)."""
from __future__ import annotations

import asyncio
import inspect
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "engine"))
from register import protocol
from register.sessions import JobCancelled
import mail
from common.registration_economy import registration_requires_manual_review

EMAIL = "owner@example.invalid"
PASSWORD = "fixture-confirmed-password"
REAL_PROTOCOL_STEP = protocol.step
EMAIL_STEP = {"continue_url": "https://auth.openai.com/email-verification"}
PASSWORD_STEP = {"continue_url": "https://auth.openai.com/create-account/password"}
SEND_STEP = {"continue_url": "https://auth.openai.com/api/accounts/email-otp/send"}
PROFILE_STEP = {"continue_url": "https://auth.openai.com/about-you"}
CALLBACK_STEP = {"continue_url": "https://chatgpt.com/api/auth/callback/openai?code=fixture"}


class RegistrationStepsTests(unittest.TestCase):
    def setUp(self):
        self.events = []
        self.box = {"address": EMAIL, "provider": "icloud_api"}
        self.reg = object.__new__(protocol.PlatformRegistrar)
        self.reg.proxy = ""
        self.reg._log_identity = MagicMock()
        self.reg._diagnostic = MagicMock()
        self.reg._complete_chatgpt_session = MagicMock(return_value=dict(EMAIL_STEP))
        self.reg._set_registration_password = MagicMock(side_effect=self.set_password)
        self.reg._send_otp = MagicMock(side_effect=lambda *_: self.events.append("send"))
        self.reg._validate_otp = MagicMock(side_effect=self.validate)
        self.reg._navigate_auth_step = MagicMock(side_effect=self.navigate)
        self.reg._create_account = MagicMock(return_value=dict(CALLBACK_STEP))
        self.reg._read_chatgpt_session = MagicMock(side_effect=lambda *_: {"access_token": "fixture", "session_token": "fixture"})
        self.reg._complete_post_registration_password = MagicMock(side_effect=self.add_password)
        self.reg._enroll_totp = MagicMock(return_value={"mfa_enabled": True})
        self.reg._build_registration_record = MagicMock(side_effect=lambda email, password, tokens, *args, **kwargs: {"email": email, "password": password, "password_set": bool(password), **kwargs})
        for name, kwargs in [
            ("step", {}),
            ("mark_mailbox_code_boundary", {}),
            ("mark_mailbox_result", {}),
            ("_random_password", {"return_value": PASSWORD}),
            ("_random_name", {"return_value": ("Fixture", "Owner")}),
            ("_random_birthdate", {"return_value": "1990-01-01"}),
            ("request_with_local_retry", {"side_effect": AssertionError("Unexpected network")}),
        ]:
            patcher = patch.object(protocol, name, **kwargs)
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = patch.object(protocol, "wait_for_code", side_effect=self.wait)
        self.wait_mock = patcher.start()
        self.addCleanup(patcher.stop)

    def test_protocol_registration_accepts_runtime_sms_configuration(self):
        self.assertIn("sms_config", inspect.signature(protocol.register_one).parameters)

    def set_password(self, *_args):
        self.events.append("password")
        return dict(SEND_STEP)

    def add_password(self, *_args, **_kwargs):
        self.events.append("password-add")
        return PASSWORD

    def validate(self, *_args, **_kwargs):
        self.events.append("validate")
        return dict(PROFILE_STEP)

    def wait(self, *_args, **_kwargs):
        self.events.append("wait")
        return "123456"

    def navigate(self, url, *_args):
        if url == SEND_STEP["continue_url"]:
            self.events.append("send-link")
            url = EMAIL_STEP["continue_url"]
        return SimpleNamespace(url=url)

    def advance(self, sink=None):
        return self.reg._advance_registration_auth(EMAIL, PASSWORD, self.box, 1, password_sink=sink)

    def register(self, sink=None):
        return self.reg._register_mailbox(1, self.box, partial_sink=sink)

    def test_production_email_first_flow_verifies_before_creating_any_password(self):
        partials = []
        result = self.register(lambda value: partials.append((list(self.events), value)))
        self.reg._set_registration_password.assert_not_called()
        self.assertLess(self.events.index("validate"), self.events.index("password-add"))
        self.reg._complete_post_registration_password.assert_called_once()
        password_call = self.reg._complete_post_registration_password.call_args
        self.assertEqual(password_call.args, (EMAIL, PASSWORD, self.box, 1))
        self.assertTrue(password_call.kwargs["skip_existing_password"])
        self.assertTrue(callable(password_call.kwargs["credential_sink"]))
        self.assertTrue(result["password_set"])
        self.assertTrue(partials)
        self.assertTrue(any("password-add" not in events and not record["password_set"] for events, record in partials))
        self.assertTrue(partials[-1][1]["password_set"])

    def test_high_throughput_mode_hands_security_to_background_after_session(self):
        partials = []
        runtime = protocol.ProtocolRuntimeSettings(
            defer_security_after_account_created=True,
        )
        with protocol.activate_runtime(runtime):
            result = self.register(partials.append)

        self.assertEqual(result["registration_state"], "security_pending")
        self.assertFalse(result["password_set"])
        self.reg._complete_post_registration_password.assert_not_called()
        self.reg._enroll_totp.assert_not_called()
        self.assertTrue(partials)
        self.assertTrue(any(row.get("registration_state") == "security_pending" for row in partials))

    def test_email_then_password_then_second_email_uses_the_same_signup(self):
        self.reg._validate_otp.side_effect = [dict(PASSWORD_STEP), dict(PROFILE_STEP)]
        result, password = self.advance()
        self.assertEqual(result, PROFILE_STEP)
        self.assertEqual(password, PASSWORD)
        self.reg._complete_chatgpt_session.assert_called_once()
        self.reg._set_registration_password.assert_called_once_with(EMAIL, PASSWORD, 1)
        self.assertEqual(self.wait_mock.call_count, 2)
        self.assertEqual(self.reg._validate_otp.call_count, 2)
        self.assertLess(self.events.index("wait"), self.events.index("password"))

    def test_password_first_flow_does_not_reset_an_already_confirmed_password(self):
        self.reg._complete_chatgpt_session.return_value = dict(PASSWORD_STEP)
        self.reg._validate_otp.side_effect = lambda *_args, **_kwargs: dict(CALLBACK_STEP)
        result = self.register()
        self.assertEqual(result["password"], PASSWORD)
        self.reg._set_registration_password.assert_called_once()
        self.reg._complete_post_registration_password.assert_not_called()
        self.reg._send_otp.assert_not_called()
        self.assertIn("send-link", self.events)
        self.reg._create_account.assert_not_called()

    def test_email_timeout_does_not_save_an_unsubmitted_password(self):
        self.wait_mock.side_effect = None
        self.wait_mock.return_value = None
        partials = []
        with self.assertRaises(RuntimeError):
            self.register(partials.append)
        self.assertEqual(partials, [])
        self.reg._set_registration_password.assert_not_called()
        self.reg._complete_post_registration_password.assert_not_called()
        self.reg._create_account.assert_not_called()
        self.reg._enroll_totp.assert_not_called()

    def test_registration_otp_resends_once_in_the_same_session(self):
        self.wait_mock.side_effect = [None, "123456"]
        result, password = self.advance()
        self.assertEqual(result, PROFILE_STEP)
        self.assertEqual(password, "")
        self.assertEqual(self.wait_mock.call_count, 2)
        self.assertEqual(self.reg._send_otp.call_count, 2)
        self.assertEqual(
            self.box.get("_post_registration_otp_fallback"),
            "123456",
        )

    def test_send_link_registration_only_uses_api_resend_after_first_timeout(self):
        self.reg._complete_chatgpt_session.return_value = dict(SEND_STEP)
        self.wait_mock.side_effect = [None, "123456"]
        result, _password = self.advance()
        self.assertEqual(result, PROFILE_STEP)
        self.assertEqual(self.wait_mock.call_count, 2)
        self.reg._send_otp.assert_called_once_with(1)

    def test_rejected_email_otp_never_advances_to_password(self):
        self.reg._validate_otp.side_effect = RuntimeError("fixture OTP rejected")
        with self.assertRaisesRegex(RuntimeError, "OTP rejected"):
            self.advance()
        self.reg._set_registration_password.assert_not_called()
        self.assertEqual(self.wait_mock.call_count, 1)

    def test_required_identity_mfa_existing_password_and_foreign_pages_stop(self):
        for url in [
            "https://auth.openai.com/verify-your-identity",
            "https://auth.openai.com/mfa-challenge/fixture",
            "https://auth.openai.com/log-in/password",
            "https://chatgpt.com/auth/login_with?callback_path=/",
            "https://untrusted.example.invalid/create-account/password",
            "https://untrusted.example.invalid/api/auth/callback/openai",
            "https://auth.openai.com/unknown-step",
        ]:
            with self.subTest(url=url):
                self.reg._complete_chatgpt_session.return_value = {"final_url": url}
                with self.assertRaises(RuntimeError):
                    self.advance()
        self.reg._set_registration_password.assert_not_called()
        self.reg._send_otp.assert_not_called()
        self.reg._navigate_auth_step.assert_not_called()

    def test_existing_password_after_otp_is_not_reset(self):
        self.reg._validate_otp.side_effect = None
        self.reg._validate_otp.return_value = {"continue_url": "https://auth.openai.com/log-in/password"}
        with self.assertRaisesRegex(RuntimeError, "username_already_exists"):
            self.register()
        self.reg._set_registration_password.assert_not_called()
        self.reg._complete_post_registration_password.assert_not_called()

    def test_repeated_email_step_stops_without_an_infinite_polling_loop(self):
        self.reg._validate_otp.side_effect = None
        self.reg._validate_otp.return_value = dict(EMAIL_STEP)
        with self.assertRaisesRegex(RuntimeError, "registration_email_step_repeated"):
            self.advance()
        self.assertEqual(self.reg._validate_otp.call_count, 1)

    def test_cancelled_signup_does_not_send_mail_or_password(self):
        token = protocol._STOP_CHECK.set(lambda: True)
        try:
            with self.assertRaises(JobCancelled):
                self.advance()
        finally:
            protocol._STOP_CHECK.reset(token)
        self.reg._send_otp.assert_not_called()
        self.reg._set_registration_password.assert_not_called()
        self.reg._complete_chatgpt_session.assert_not_called()

    def use_real_password_submission(self):
        self.reg._set_registration_password = protocol.PlatformRegistrar._set_registration_password.__get__(self.reg)
        self.reg._registration_signup_started = True
        self.reg._reset_auth_cookies = MagicMock()
        self.reg._register_user = MagicMock()

    def test_invalid_step_refresh_to_email_does_not_repeat_password_request(self):
        self.use_real_password_submission()
        self.reg._complete_chatgpt_session.side_effect = [dict(PASSWORD_STEP), dict(EMAIL_STEP)]
        self.reg._register_user.side_effect = RuntimeError("user_register_http_400 invalid_auth_step")
        _, password = self.advance()
        self.assertEqual(password, "")
        self.reg._register_user.assert_called_once()
        self.reg._reset_auth_cookies.assert_called_once()
        self.assertEqual(self.reg._complete_chatgpt_session.call_count, 2)
        self.reg._validate_otp.assert_called_once()

    def test_invalid_step_retry_is_allowed_only_if_refreshed_step_requires_password(self):
        self.use_real_password_submission()
        self.reg._complete_chatgpt_session.return_value = dict(PASSWORD_STEP)
        self.reg._register_user.side_effect = [RuntimeError("invalid_auth_step"), dict(SEND_STEP)]
        _, password = self.advance()
        self.assertEqual(password, PASSWORD)
        self.assertEqual(self.reg._register_user.call_count, 2)
        self.assertEqual(self.reg._complete_chatgpt_session.call_count, 2)

    def test_two_rejections_do_not_start_an_unbounded_auth_retry(self):
        self.use_real_password_submission()
        self.reg._complete_chatgpt_session.return_value = dict(PASSWORD_STEP)
        self.reg._register_user.side_effect = RuntimeError("invalid_auth_step")
        with self.assertRaisesRegex(RuntimeError, "invalid_auth_step"):
            self.advance()
        self.assertEqual(self.reg._register_user.call_count, 2)
        self.assertEqual(self.reg._complete_chatgpt_session.call_count, 2)

    def test_profile_navigation_into_identity_verification_stops_before_submission(self):
        self.reg._navigate_auth_step.return_value = SimpleNamespace(url="https://auth.openai.com/verify-your-identity")
        self.reg._navigate_auth_step.side_effect = None
        with self.assertRaisesRegex(RuntimeError, "identity_verification_required"):
            self.register()
        self.reg._create_account.assert_not_called()
        self.reg._complete_post_registration_password.assert_not_called()

    def test_rejected_profile_is_not_saved_as_a_successful_registration(self):
        self.reg._create_account.return_value = {"error": {"code": "invalid_auth_step"}}
        with self.assertRaisesRegex(RuntimeError, "create_account_failed"):
            self.register()
        self.reg._read_chatgpt_session.assert_not_called()
        self.reg._complete_post_registration_password.assert_not_called()

    def test_password_rejection_never_persists_a_generated_credential(self):
        self.reg._complete_chatgpt_session.return_value = dict(PASSWORD_STEP)
        self.reg._set_registration_password.side_effect = RuntimeError("fixture password rejected")
        sink = MagicMock()
        with self.assertRaisesRegex(RuntimeError, "password rejected"):
            self.register(sink)
        sink.assert_not_called()
        self.wait_mock.assert_not_called()

    def test_signup_keeps_actual_url_after_email_identification_navigation(self):
        reg = object.__new__(protocol.PlatformRegistrar)
        reg.session = MagicMock()
        reg.proxy = ""
        reg.clearance_user_agent = ""
        reg.device_id = "fixture-device"
        reg.fingerprint = {}
        reg._diagnostic = MagicMock()
        reg._authorize_continue_login = MagicMock(return_value=dict(EMAIL_STEP))
        reg._navigate_auth_step = MagicMock(return_value=SimpleNamespace(url=EMAIL_STEP["continue_url"]))
        def response(data=None, url=""):
            return SimpleNamespace(status_code=200, url=url, text="", headers={}, json=lambda: data or {})
        replies = [
            (response({"csrfToken": "fixture"}), ""),
            (response({"url": "https://auth.openai.com/authorize"}), ""),
            (response(url="https://auth.openai.com/create-account"), ""),
        ]
        with patch.object(protocol, "request_with_local_retry", side_effect=replies), patch.object(protocol, "_browser_fingerprint", return_value={"accept_language": "en-US", "user_agent": "fixture"}):
            result = reg._complete_chatgpt_session(EMAIL, "", 1, start_only=True, signup=True)
        self.assertEqual(result["final_url"], EMAIL_STEP["continue_url"])
        self.assertEqual(protocol._registration_auth_step(result)[0], "email")

    def test_csrf_home_preheat_is_limited_to_recoverable_responses(self):
        def response(status):
            return SimpleNamespace(status_code=status)

        for status in (200, 400, 404):
            with self.subTest(status=status):
                self.assertTrue(protocol._csrf_home_preheat_allowed(response(status)))
        for status in (403, 429, 500, 503):
            with self.subTest(status=status):
                self.assertFalse(protocol._csrf_home_preheat_allowed(response(status)))
        self.assertFalse(protocol._csrf_home_preheat_allowed(None))
        self.assertFalse(
            protocol._csrf_home_preheat_allowed(response(200), "fixture-token")
        )

    def test_csrf_rate_limit_returns_to_scheduler_without_homepage_download(self):
        reg = object.__new__(protocol.PlatformRegistrar)
        reg.session = MagicMock()
        reg.proxy = ""
        reg.clearance_user_agent = ""
        reg.device_id = "fixture-device"
        reg.fingerprint = {}
        response = SimpleNamespace(
            status_code=429,
            url="https://chatgpt.com/api/auth/csrf",
            text="rate limited",
            headers={},
            json=lambda: {},
        )
        with (
            patch.object(
                protocol,
                "request_with_local_retry",
                return_value=(response, ""),
            ) as request,
            patch.object(
                protocol,
                "_browser_fingerprint",
                return_value={
                    "accept_language": "en-US",
                    "user_agent": "fixture",
                },
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "chatgpt_csrf_http_429"):
                reg._complete_chatgpt_session(EMAIL, "", 1, signup=True)

        request.assert_called_once()

    def test_password_add_uses_lightweight_csrf_without_homepage_download(self):
        reg = object.__new__(protocol.PlatformRegistrar)
        reg.session = MagicMock()
        reg.proxy = ""
        reg.clearance_user_agent = ""
        reg.device_id = "fixture-device"
        reg.fingerprint = {}
        reg._diagnostic = MagicMock()
        reg._navigate_auth_step = MagicMock(
            return_value=SimpleNamespace(
                url="https://auth.openai.com/email-verification"
            )
        )

        def response(data=None, url=""):
            return SimpleNamespace(
                status_code=200,
                url=url,
                text="",
                headers={},
                json=lambda: data or {},
            )

        replies = [
            (response({"csrfToken": "fixture"}), ""),
            (response({"url": "https://auth.openai.com/authorize"}), ""),
        ]
        with (
            patch.object(
                protocol,
                "request_with_local_retry",
                side_effect=replies,
            ) as request,
            patch.object(
                protocol,
                "_browser_fingerprint",
                return_value={
                    "accept_language": "en-US",
                    "user_agent": "fixture",
                },
            ),
        ):
            result = reg._start_password_add_authorize(EMAIL, 1)

        self.assertEqual(result, "https://auth.openai.com/email-verification")
        self.assertEqual(request.call_count, 2)
        requested_urls = [call.args[2] for call in request.call_args_list]
        self.assertEqual(requested_urls[0], "https://chatgpt.com/api/auth/csrf")
        self.assertNotIn("https://chatgpt.com/", requested_urls)

    def test_password_auth_lane_has_production_headroom(self):
        self.assertEqual(protocol._PASSWORD_AUTH_FLOW_LIMIT, 12)

    def test_step_persists_only_one_structured_trace_event(self):
        trace = MagicMock()
        live_sink = MagicMock()
        token = protocol._REGISTRATION_TRACE.set(trace)
        try:
            with (
                patch.object(protocol, "register_log_sink", live_sink),
                patch("builtins.print"),
            ):
                REAL_PROTOCOL_STEP(7, "fixture-stage", "yellow", account=EMAIL)
        finally:
            protocol._REGISTRATION_TRACE.reset(token)

        live_sink.assert_called_once_with("[任务7] fixture-stage", "yellow")
        trace.log_line.assert_not_called()
        trace.event.assert_called_once_with(
            "running",
            step="fixture-stage",
            account=EMAIL,
        )

    def test_step_does_not_duplicate_a_trace_written_by_its_task_callback(self):
        trace = MagicMock()
        live_events = []

        def traced_callback(index, status, **fields):
            trace.event(status, **fields)
            live_events.append((index, status, fields))

        traced_callback._persists_registration_trace = True
        trace_token = protocol._REGISTRATION_TRACE.set(trace)
        event_token = protocol._TASK_EVENT.set(traced_callback)
        try:
            with patch("builtins.print"), patch.object(protocol, "register_log_sink", None):
                REAL_PROTOCOL_STEP(7, "fixture-stage", "yellow", account=EMAIL)
        finally:
            protocol._TASK_EVENT.reset(event_token)
            protocol._REGISTRATION_TRACE.reset(trace_token)

        trace.event.assert_called_once_with("running", step="fixture-stage", account=EMAIL)
        self.assertEqual(live_events, [(7, "running", {"step": "fixture-stage", "account": EMAIL})])

    def test_registration_record_persists_the_complete_account_fingerprint(self):
        reg = object.__new__(protocol.PlatformRegistrar)
        reg.proxy = "http://fixture-proxy"
        reg.network_exit = {}
        reg.fingerprint = protocol._make_browser_fingerprint(reg.proxy)
        reg.device_id = "fixture-device-id"

        record = reg._build_registration_record(
            EMAIL,
            PASSWORD,
            {"access_token": "fixture-at", "account_id": "fixture-account"},
            {"mfa_enabled": True, "totp_secret": "fixture-totp"},
            "web",
            {"provider": "icloud_api"},
        )

        self.assertEqual(record["fingerprint"], reg.fingerprint)
        self.assertEqual(record["device_id"], "fixture-device-id")
        self.assertEqual(
            record["protocol_profile_id"],
            reg.fingerprint["profile_id"],
        )

    def test_password_transaction_retry_does_not_rotate_account_device_id(self):
        reg = object.__new__(protocol.PlatformRegistrar)
        reg.device_id = "stable-account-device"
        reg._reset_auth_cookies = MagicMock()
        reg._sync_session_identity = MagicMock()
        reg._start_password_add_authorize = MagicMock(
            side_effect=RuntimeError("fixture authorize failure")
        )

        with patch.object(protocol.time, "sleep", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "fixture authorize failure"):
                reg._complete_post_registration_password(
                    EMAIL,
                    PASSWORD,
                    dict(self.box),
                    1,
                )

        self.assertEqual(reg.device_id, "stable-account-device")
        reg._reset_auth_cookies.assert_called_once_with()
        reg._sync_session_identity.assert_called_once_with()

    def test_mfa_result_ends_the_batch_without_reallocating_or_retrying_the_mailbox(self):
        attempts = []
        def fail(index, **kwargs):
            attempts.append(kwargs["fixed_email"])
            kwargs["task_event"](index, "failed", error="existing_account_mfa_credentials_missing")
        with patch.object(mail, "release_stale_in_use", return_value=0), patch.object(mail, "count_pool_capacity", return_value={"available": 2, "total": 2, "emails": [EMAIL, "spare@example.invalid"]}), patch.object(protocol, "resolve_proxy_pool", return_value=[]), patch.object(protocol, "register_one", side_effect=fail):
            result = asyncio.run(protocol.run_protocol_register({"registration": {"max_transient_retries": 2}}, total=1, concurrency=1, fixed_email=EMAIL))
        self.assertEqual(result, [])
        self.assertEqual(attempts, [EMAIL])

    def test_post_registration_proxy_failure_resumes_checkpoint_on_next_proxy(self):
        checkpoint = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "account_id": "fixture-account",
        }
        calls = []

        def run(index, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                kwargs["task_event"](
                    index,
                    "running",
                    email=EMAIL,
                    error=(
                        "post_registration_security_pending: 账号已建立；"
                        "curl: (28) proxy connection timeout"
                    ),
                )
                return None
            return {"email": EMAIL, "registration_state": "complete"}

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "find_account_record", return_value=checkpoint),
            patch.object(protocol, "register_one", side_effect=run),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 1}, "proxy": proxy_cfg},
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
            ))
        self.assertEqual(len(result), 1)
        self.assertEqual(len(calls), 2)
        self.assertIsNone(calls[0]["resume_security_account"])
        self.assertEqual(calls[1]["resume_security_account"]["email"], EMAIL)
        self.assertNotEqual(calls[0]["proxy"], calls[1]["proxy"])

    def test_throughput_mode_hands_saved_session_to_background_without_proxy_retry(self):
        checkpoint = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "account_id": "fixture-account",
            "access_token": "fixture-access",
        }
        calls = []
        events = []

        def run(index, **kwargs):
            calls.append(kwargs)
            kwargs["task_event"](
                index,
                "running",
                email=EMAIL,
                error=(
                    "post_registration_security_pending: 账号已建立；"
                    "curl: (28) proxy connection timeout"
                ),
            )
            return None

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=[
                "http://proxy-1", "http://proxy-2",
            ]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=[
                "http://proxy-1", "http://proxy-2",
            ]),
            patch.object(protocol, "find_account_record", return_value=checkpoint),
            patch.object(protocol, "register_one", side_effect=run),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {
                    "registration": {
                        "max_transient_retries": 1,
                        "protocol_defer_security_after_account_created": True,
                    },
                    "proxy": proxy_cfg,
                },
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
                task_event=lambda index, status=None, **fields: events.append(
                    (status, fields)
                ),
            ))

        self.assertEqual(len(calls), 1)
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["registration_state"], "security_pending")
        self.assertEqual(events[-1][0], "success")
        self.assertIn("立即交副线程", events[-1][1]["step"])

    def test_post_registration_cloudflare_block_rotates_and_resumes_checkpoint(self):
        checkpoint = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "account_id": "fixture-account",
        }
        calls = []

        def run(index, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                kwargs["task_event"](
                    index,
                    "pending",
                    email=EMAIL,
                    error=(
                        "post_registration_security_pending: 账号已建立；"
                        "被 Cloudflare 拦截，FlareSolverr 清障未启用或地址为空: status=403"
                    ),
                )
                return None
            return {"email": EMAIL, "registration_state": "complete"}

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "find_account_record", return_value=checkpoint),
            patch.object(protocol, "register_one", side_effect=run),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 1}, "proxy": proxy_cfg},
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
            ))
        self.assertEqual(len(result), 1)
        self.assertEqual(len(calls), 2)
        self.assertIsNone(calls[0]["resume_security_account"])
        self.assertEqual(calls[1]["resume_security_account"]["email"], EMAIL)
        self.assertNotEqual(calls[0]["proxy"], calls[1]["proxy"])

    def test_authorize_403_rotates_proxy_and_keeps_the_same_mailbox(self):
        calls = []
        events = []

        def run(index, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                kwargs["task_event"](
                    index,
                    "failed",
                    email=kwargs["fixed_email"],
                    error="chatgpt_authorize_http_403",
                )
                return None
            return {
                "email": kwargs["fixed_email"],
                "registration_state": "complete",
            }

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "register_one", side_effect=run),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 0}, "proxy": proxy_cfg},
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
                task_event=lambda index, status=None, **fields: events.append((status, fields)),
            ))
        self.assertEqual(len(result), 1)
        self.assertEqual([call["fixed_email"] for call in calls], [EMAIL, EMAIL])
        self.assertNotEqual(calls[0]["proxy"], calls[1]["proxy"])
        self.assertEqual(calls[0]["fingerprint"], calls[1]["fingerprint"])
        self.assertEqual(calls[0]["device_id"], calls[1]["device_id"])
        self.assertTrue(calls[0]["device_id"])
        self.assertFalse(any(status == "failed" for status, _fields in events))

    def test_authorize_403_gets_extra_low_traffic_routes_in_economy_mode(self):
        calls = []
        proxies = [f"http://proxy-{number}" for number in range(1, 5)]

        def run(index, **kwargs):
            calls.append(kwargs)
            if len(calls) < 4:
                kwargs["task_event"](
                    index,
                    "failed",
                    email=kwargs["fixed_email"],
                    error="chatgpt_authorize_http_403",
                )
                return None
            return {
                "email": kwargs["fixed_email"],
                "registration_state": "complete",
            }

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=proxies),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=proxies),
            patch.object(protocol, "register_one", side_effect=run),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {
                    "registration": {
                        "max_transient_retries": 0,
                        "economy_mode": True,
                        "economy_proxy_retries": 1,
                    },
                    "proxy": proxy_cfg,
                },
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
            ))
        self.assertEqual(len(result), 1)
        self.assertEqual(len(calls), 4)
        self.assertEqual(len({call["proxy"] for call in calls}), 4)
        self.assertTrue(all(call["fixed_email"] == EMAIL for call in calls))

    def test_exhausted_authorize_403_is_pending_and_does_not_fail_the_mailbox(self):
        calls = []
        events = []

        def fail(index, **kwargs):
            calls.append(kwargs)
            kwargs["task_event"](
                index,
                "failed",
                email=kwargs["fixed_email"],
                error="chatgpt_authorize_http_403",
            )
            return None

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "register_one", side_effect=fail),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 0}, "proxy": proxy_cfg},
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
                task_event=lambda index, status=None, **fields: events.append((status, fields)),
            ))
        self.assertEqual(result, [])
        self.assertEqual([call["fixed_email"] for call in calls], [EMAIL, EMAIL])
        self.assertNotEqual(calls[0]["proxy"], calls[1]["proxy"])
        self.assertEqual(events[-1][0], "pending")
        self.assertFalse(any(status == "failed" for status, _fields in events))

    def test_exhausted_proxy_transport_is_pending_and_keeps_mailbox_retryable(self):
        calls = []
        events = []

        def fail(index, **kwargs):
            calls.append(kwargs)
            kwargs["task_event"](
                index,
                "failed",
                email=kwargs["fixed_email"],
                error="curl: (97) cannot complete SOCKS5 connection",
            )
            return None

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "register_one", side_effect=fail),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 0}, "proxy": proxy_cfg},
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
                task_event=lambda index, status=None, **fields: events.append((status, fields)),
            ))
        self.assertEqual(result, [])
        self.assertEqual([call["fixed_email"] for call in calls], [EMAIL, EMAIL])
        self.assertNotEqual(calls[0]["proxy"], calls[1]["proxy"])
        self.assertEqual(events[-1][0], "pending")
        self.assertFalse(any(status == "failed" for status, _fields in events))

    def test_authorize_403_releases_mailbox_instead_of_quarantining_it(self):
        self.reg._complete_chatgpt_session.side_effect = RuntimeError(
            "chatgpt_authorize_http_403"
        )
        with (
            patch.object(protocol, "release_mailbox") as release,
            patch.object(protocol, "mark_mailbox_result") as mark,
            self.assertRaisesRegex(RuntimeError, "chatgpt_authorize_http_403"),
        ):
            self.register()
        release.assert_called_once_with(self.box)
        mark.assert_not_called()

    def test_post_registration_identity_verification_never_fast_retries(self):
        reason = (
            "post_registration_security_pending: 账号已建立；"
            "registration_identity_verification_required: 请完成官方身份验证"
        )
        self.assertFalse(protocol._post_registration_fast_retryable_error(reason))

    def test_post_registration_timeout_and_mfa_activation_use_checkpoint_retry(self):
        for detail in (
            "protocol_account_timeout",
            "mfa_activate_failed: activation rejected",
            "mfa_activation_not_confirmed",
        ):
            with self.subTest(detail=detail):
                self.assertTrue(protocol._post_registration_fast_retryable_error(
                    "post_registration_security_pending: 账号已建立；" + detail
                ))

    def test_exhausted_post_registration_proxy_retries_remain_pending(self):
        checkpoint = {
            "email": EMAIL,
            "registration_state": "security_pending",
            "account_id": "fixture-account",
        }
        events = []

        def fail(index, **kwargs):
            kwargs["task_event"](
                index,
                "running",
                email=EMAIL,
                error=(
                    "post_registration_security_pending: 账号已建立；"
                    "SOCKS5 connection failed"
                ),
            )
            return None

        proxy_cfg = {"enabled": True, "mode": "proxy_pool"}
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": [EMAIL],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=["http://proxy-1", "http://proxy-2"]),
            patch.object(protocol, "find_account_record", return_value=checkpoint),
            patch.object(protocol, "register_one", side_effect=fail),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 1}, "proxy": proxy_cfg},
                total=1,
                concurrency=1,
                fixed_email=EMAIL,
                task_event=lambda index, status=None, **fields: events.append((status, fields)),
            ))
        self.assertEqual(result, [])
        self.assertEqual(events[-1][0], "pending")
        self.assertFalse(any(status == "failed" for status, _fields in events))

    def test_otp_timeout_without_a_spare_is_handed_to_background_review(self):
        attempts = []
        events = []

        def fail(index, **kwargs):
            attempts.append(kwargs["fixed_email"])
            kwargs["task_event"](
                index,
                "failed",
                email=kwargs["fixed_email"],
                error="等待注册验证码超时 (provider=icloud_api; polls=50)",
            )

        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(
                mail,
                "count_pool_capacity",
                return_value={"available": 1, "total": 1, "emails": [EMAIL]},
            ),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=fail),
        ):
            result = asyncio.run(
                protocol.run_protocol_register(
                    {"registration": {"max_transient_retries": 2}},
                    total=1,
                    concurrency=1,
                    task_event=lambda index, status=None, **fields: events.append(
                        (status, fields)
                    ),
                )
            )
        self.assertEqual(result, [])
        self.assertEqual(attempts, [EMAIL])
        self.assertEqual(events[-1][0], "pending")
        self.assertIn("验证码超时", events[-1][1]["error"])
        self.assertNotIn("slot unavailable", events[-1][1]["error"])

    def test_otp_timeout_claims_mailbox_added_after_batch_started(self):
        spare = "late-supply@example.invalid"
        calls = []
        events = []

        def run(index, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                kwargs["task_event"](
                    index,
                    "failed",
                    email=kwargs["fixed_email"],
                    error="等待注册验证码超时 (provider=icloud_api; polls=38)",
                )
                return None
            return {"email": kwargs["fixed_email"], "registration_state": "complete"}

        capacities = [
            {"available": 1, "total": 1, "emails": [EMAIL]},
            {"available": 1, "total": 2, "emails": [spare]},
        ]
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", side_effect=capacities),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=run),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 0}},
                total=1,
                concurrency=1,
                task_event=lambda index, status=None, **fields: events.append(
                    (status, fields)
                ),
            ))
        self.assertEqual(len(result), 1)
        self.assertEqual([call["fixed_email"] for call in calls], [EMAIL, spare])
        self.assertNotEqual(calls[0]["fingerprint"], calls[1]["fingerprint"])
        self.assertNotEqual(calls[0]["device_id"], calls[1]["device_id"])
        self.assertFalse(any(status == "failed" for status, _fields in events))
        self.assertTrue(any("切换新邮箱" in str(fields.get("step") or "") for _status, fields in events))

    def test_missing_recipient_metadata_switches_mailbox_without_hard_failure(self):
        spare = "metadata-spare@example.invalid"
        calls = []
        events = []

        def run(index, **kwargs):
            calls.append(kwargs["fixed_email"])
            if len(calls) == 1:
                kwargs["task_event"](
                    index,
                    "failed",
                    email=kwargs["fixed_email"],
                    error=(
                        "pickup_recipient_metadata_required: "
                        "等待完整邮件已到时限，仍未取得当前别名的真实收件人信息"
                    ),
                )
                return None
            return {
                "email": kwargs["fixed_email"],
                "registration_state": "complete",
            }

        capacities = [
            {"available": 1, "total": 1, "emails": [EMAIL]},
            {"available": 1, "total": 2, "emails": [spare]},
        ]
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", side_effect=capacities),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=run),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 0}},
                total=1,
                concurrency=1,
                task_event=lambda index, status=None, **fields: events.append(
                    (status, fields)
                ),
            ))
        self.assertEqual(len(result), 1)
        self.assertEqual(calls, [EMAIL, spare])
        self.assertFalse(any(status == "failed" for status, _fields in events))
        self.assertTrue(any(
            "切换备用" in str(fields.get("step") or "")
            or "切换新邮箱" in str(fields.get("step") or "")
            for _status, fields in events
        ))

    def test_transient_server_timeout_switches_slot_even_when_generic_retries_are_zero(self):
        spare = "transient-spare@example.invalid"
        calls = []
        events = []

        def run(index, **kwargs):
            calls.append(kwargs["fixed_email"])
            if len(calls) == 1:
                kwargs["task_event"](
                    index,
                    "failed",
                    email=kwargs["fixed_email"],
                    error='create_account_http_500, detail={"detail":"Request timeout"}',
                )
                return None
            return {"email": kwargs["fixed_email"], "registration_state": "complete"}

        capacities = [
            {"available": 1, "total": 1, "emails": [EMAIL]},
            {"available": 1, "total": 2, "emails": [spare]},
        ]
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", side_effect=capacities),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "resolve_rotating_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=run),
            patch.object(protocol.asyncio, "sleep", return_value=None),
        ):
            result = asyncio.run(protocol.run_protocol_register(
                {"registration": {"max_transient_retries": 0}},
                total=1,
                concurrency=1,
                task_event=lambda index, status=None, **fields: events.append(
                    (status, fields)
                ),
            ))
        self.assertEqual(len(result), 1)
        self.assertEqual(calls, [EMAIL, spare])
        self.assertFalse(any(status == "failed" for status, _fields in events))
        self.assertTrue(any("瞬时失败" in str(fields.get("step") or "") for _status, fields in events))

    def test_confirmed_existing_account_is_recorded_as_used_instead_of_bad_mail_credentials(self):
        for reason in ["existing_account_mfa_credentials_missing", "registration_existing_account_mfa_required", "username_already_exists"]:
            with self.subTest(reason=reason), patch.object(mail, "_set_state") as save, patch.object(mail, "_release_state") as release:
                mail.mark_mailbox_result(self.box, success=False, error=reason)
                save.assert_called_once_with(EMAIL, "used", reason)
                release.assert_not_called()

    def test_unsupported_auth_steps_require_attention_instead_of_new_automatic_attempts(self):
        for reason in ["existing_account_mfa_credentials_missing", "registration_login_with_required", "registration_unexpected_auth_step", "registration_auth_step_invalid", "registration_auth_step_changed", "registration_auth_step_limit", "registration_email_step_repeated", "registration_password_step_repeated", "registration_profile_unexpected_step"]:
            with self.subTest(reason=reason):
                self.assertTrue(registration_requires_manual_review(reason))

    def test_password_add_timeout_retains_the_established_session_without_a_fake_password(self):
        self.reg._complete_post_registration_password.side_effect = RuntimeError("等待补密码验证码超时")
        partials = []
        with self.assertRaisesRegex(RuntimeError, "post_registration_security_pending"):
            self.register(partials.append)
        self.assertTrue(partials)
        self.assertEqual(partials[-1]["password"], "")
        self.assertFalse(partials[-1]["password_set"])
        self.assertTrue(self.box["_registration_session_established"])

    def test_later_security_otp_timeout_does_not_quarantine_a_working_inbox(self):
        box = dict(self.box, _registration_session_established=True)
        with patch.object(mail, "_set_state") as save, patch.object(mail, "pickup_health_record_code_timeout") as quarantine:
            mail.mark_mailbox_result(box, success=False, error="等待补密码验证码超时")
            self.assertEqual(save.call_args.args[1], "used")
            quarantine.assert_not_called()
        self.assertTrue(registration_requires_manual_review("post_registration_security_pending: 等待补密码验证码超时"))

    def test_remote_profile_creation_is_saved_before_a_callback_failure(self):
        partials = []
        self.reg._advance_registration_auth = MagicMock(return_value=(dict(PROFILE_STEP), ""))
        self.reg._navigate_auth_step.side_effect = RuntimeError("fixture callback unavailable")
        with self.assertRaisesRegex(RuntimeError, "post_registration_security_pending"):
            self.register(partials.append)
        self.assertTrue(partials)
        self.assertTrue(partials[0]["remote_account_created"])
        self.assertTrue(partials[0]["remote_profile_created"])
        self.assertEqual(partials[0]["registration_profile"]["name"], "Fixture Owner")
        self.assertEqual(partials[0]["registration_profile"]["birthdate"], "1990-01-01")
        self.assertEqual(partials[0]["registration_state"], "registration_incomplete")
        self.assertFalse(partials[0]["password_set"])
        self.reg._read_chatgpt_session.assert_not_called()

    def test_password_submission_alone_does_not_create_a_saved_account(self):
        partials = []
        def interrupted_advance(*_args, password_sink=None, **_kwargs):
            password_sink(PASSWORD)
            raise RuntimeError("fixture OTP not confirmed")
        self.reg._advance_registration_auth = MagicMock(side_effect=interrupted_advance)
        with self.assertRaisesRegex(RuntimeError, "OTP not confirmed"):
            self.register(partials.append)
        self.assertEqual(partials, [])
        self.reg._create_account.assert_not_called()

    def test_cancelled_remote_created_identity_is_not_released_for_new_signup(self):
        box = dict(self.box, _registration_remote_created=True)
        with patch.object(mail, "_set_state") as save, patch.object(mail, "_release_state") as release:
            mail.mark_mailbox_result(box, success=False, error="stop requested")
        self.assertEqual(save.call_args.args[1], "used")
        release.assert_not_called()


if __name__ == "__main__":
    unittest.main()
