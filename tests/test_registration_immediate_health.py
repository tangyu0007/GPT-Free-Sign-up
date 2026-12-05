"""A completed signup gets one bounded health probe in its existing session."""
from __future__ import annotations

import sys
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common.account_health import probe_registered_session
from register import protocol


class ImmediateRegistrationHealthTests(unittest.TestCase):
    def account(self):
        return {
            "email": "new@example.invalid",
            "access_token": "fixture-at",
            "account_id": "fixture-account-id",
            "device_id": "fixture-device",
            "status": "正常",
            "health_status": "unknown",
        }

    def response(self, status=200, *, deactivated=False, account_id="fixture-account-id"):
        response = Mock(status_code=status)
        response.json.return_value = {
            "accounts": {"default": {"account": {
                "account_id": account_id,
                "plan_type": "free",
                "is_deactivated": deactivated,
            }}}
        }
        return response

    def test_reuses_session_and_only_requests_account_status(self):
        session = Mock()
        session.headers = {"user-agent": "registration-profile"}
        session.get.return_value = self.response()
        result = probe_registered_session(self.account(), session)
        self.assertEqual(result["health_status"], "alive")
        self.assertEqual(result["status"], "正常")
        self.assertTrue(result["health_checked_at"])
        session.get.assert_called_once()
        self.assertIn("/backend-api/accounts/check/", session.get.call_args.args[0])
        self.assertEqual(session.get.call_args.kwargs["headers"]["Authorization"], "Bearer fixture-at")
        self.assertNotIn("Authorization", session.headers)
        session.post.assert_not_called()
        session.close.assert_not_called()

    def test_transient_probe_failure_keeps_new_account_unconfirmed(self):
        for failure in (self.response(503), RuntimeError("proxy connect failed")):
            with self.subTest(failure=failure):
                session = Mock()
                session.get.side_effect = failure if isinstance(failure, Exception) else None
                if not isinstance(failure, Exception):
                    session.get.return_value = failure
                result = probe_registered_session(self.account(), session)
                self.assertEqual(result["health_status"], "unknown")
                self.assertEqual(result["access_token"], "fixture-at")
                self.assertTrue(result["health_probe_error"])
                self.assertEqual(result.get("health_error"), "")

    def test_server_confirmed_deactivation_is_invalid(self):
        session = Mock()
        session.get.return_value = self.response(deactivated=True)
        result = probe_registered_session(self.account(), session)
        self.assertEqual(result["health_status"], "invalid")
        self.assertEqual(result["status"], "已封号")

    def test_other_account_in_session_is_not_marked_alive(self):
        session = Mock()
        session.get.return_value = self.response(account_id="other-account-id")
        result = probe_registered_session(self.account(), session)
        self.assertEqual(result["health_status"], "unknown")
        self.assertIn("其他账号", result["health_probe_error"])

    def test_registered_result_is_saved_before_and_after_probe(self):
        registrar = MagicMock()
        registrar.device_id = "fixture-device"
        registrar.fingerprint = {}
        registrar.register.return_value = {
            **self.account(), "registration_state": "complete",
        }
        trace = MagicMock()
        trace.path = ROOT / "engine/data/registration_logs/fixture-health.jsonl"
        saved = []
        events = []
        values = {"done": 0, "success": 0, "fail": 0, "skipped": 0, "start_time": time.time()}

        def probe(record, session):
            self.assertIs(session, registrar.session)
            self.assertEqual(len(saved), 1)
            return {**record, "health_status": "alive", "health_checked_at": "2026-11-25T00:00:00Z"}

        with (
            patch.object(protocol, "PlatformRegistrar", return_value=registrar),
            patch.object(protocol, "RegistrationTrace", return_value=trace),
            patch.object(protocol, "_validate_protocol_account_result"),
            patch.object(protocol, "_append_account", side_effect=lambda item: saved.append(dict(item))),
            patch.object(protocol, "probe_registered_session", side_effect=probe),
            patch.object(protocol, "log"),
            patch.object(protocol, "stats", values),
        ):
            result = protocol.register_one(
                1, mail_config={},
                task_event=lambda index, status=None, **fields: events.append((status, fields)),
            )

        self.assertEqual(result["health_status"], "alive")
        self.assertEqual(len(saved), 2)
        self.assertEqual(saved[0]["health_status"], "unknown")
        self.assertEqual(saved[1]["health_status"], "alive")
        self.assertEqual(values["success"], 1)
        self.assertTrue(any(status == "success" and fields.get("step") == "注册完成并已测活" for status, fields in events))

    def test_security_repair_probes_before_closing_its_session(self):
        registrar = MagicMock()
        registrar.device_id = "fixture-device"
        registrar.fingerprint = {}
        registrar.network_exit = {}
        registrar._read_chatgpt_session.return_value = {
            "access_token": "fixture-at", "session_token": "fixture-session",
            "account_id": "fixture-account-id",
        }
        registrar._enroll_totp.return_value = {
            "totp_secret": "JBSWY3DPEHPK3PXP", "mfa_enabled": True,
        }
        account = {
            **self.account(), "password": "fixture-password",
            "password_set": True, "session_token": "fixture-session",
            "registration_state": "security_pending",
        }
        with (
            patch.object(protocol, "PlatformRegistrar", return_value=registrar),
            patch.object(protocol, "probe_registered_session", return_value={
                **account, "status": "正常", "health_status": "alive",
                "health_checked_at": "2026-11-25T00:00:00Z",
                "health_error": "", "health_probe_error": "",
            }) as probe,
            patch.object(protocol, "log"),
        ):
            result = protocol.repair_security_one(
                1, account=account, mail_config={}, probe_health=True,
            )
        self.assertEqual(result["health_status"], "alive")
        self.assertEqual(result["health_checked_at"], "2026-11-25T00:00:00Z")
        self.assertIs(probe.call_args.args[1], registrar.session)
        registrar.close.assert_called_once()

    def test_resumed_registration_keeps_repair_health_result(self):
        resume = {
            **self.account(), "session_token": "fixture-session",
            "password": "fixture-password", "password_set": True,
            "totp_secret": "JBSWY3DPEHPK3PXP", "mfa_enabled": True,
            "registration_state": "security_pending",
        }
        repaired = {
            "status": "正常", "health_status": "alive",
            "health_checked_at": "2026-11-25T00:00:00Z",
            "health_error": "", "health_probe_error": "",
        }
        trace = MagicMock()
        trace.path = ROOT / "engine/data/registration_logs/fixture-resume-health.jsonl"
        saved = []
        events = []
        values = {"done": 0, "success": 0, "fail": 0, "skipped": 0, "start_time": time.time()}
        with (
            patch.object(protocol, "RegistrationTrace", return_value=trace),
            patch.object(protocol, "repair_security_one", return_value=repaired) as repair,
            patch.object(protocol, "_validate_protocol_account_result"),
            patch.object(protocol, "_append_account", side_effect=lambda item: saved.append(dict(item))),
            patch.object(protocol, "probe_registered_session") as probe,
            patch.object(protocol, "log"),
            patch.object(protocol, "stats", values),
        ):
            result = protocol.register_one(
                1, mail_config={}, resume_security_account=resume,
                task_event=lambda index, status=None, **fields: events.append((status, fields)),
            )
        self.assertTrue(repair.call_args.kwargs["probe_health"])
        probe.assert_not_called()
        self.assertEqual(result["health_status"], "alive")
        self.assertEqual(saved[-1]["health_status"], "alive")
        self.assertTrue(any(status == "success" and fields.get("step") == "注册完成并已测活" for status, fields in events))


if __name__ == "__main__":
    unittest.main()
