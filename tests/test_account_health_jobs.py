"""Filtered account health jobs use bounded reads and batched persistence."""
from __future__ import annotations

import tempfile
import time
import unittest
import sys
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
from common.account_health_jobs import AccountHealthJobs
from common import account_health


class AccountHealthJobTests(unittest.TestCase):
    def test_valid_account_remains_alive_when_optional_quota_probe_fails(self):
        accounts_response = Mock(status_code=200)
        accounts_response.json.return_value = {
            "accounts": {"default": {"account": {"plan_type": "free"}}},
        }
        init_response = Mock(status_code=503, text="unavailable")
        session = Mock()
        session.headers = {}
        session.get.return_value = accounts_response
        session.post.return_value = init_response
        identity = {
            "device_id": "fixture-device", "locale": "en-US",
            "timezone_offset_min": 0, "impersonate": "firefox147",
        }
        with (
            patch.object(account_health, "_request_identity", return_value=identity),
            patch.object(account_health, "_identity_headers", return_value={}),
            patch.object(account_health, "_session", return_value=session),
        ):
            result = account_health.fetch_remote_account_info({
                "access_token": "valid-at", "email": "saved@example.com",
            })
        self.assertEqual(result["health_status"], "alive")
        self.assertTrue(result["image_quota_unknown"])
        self.assertIsNone(result["quota"])
        self.assertEqual(result["email"], "saved@example.com")
        self.assertEqual(session.get.call_count, 1)
        self.assertIn("/accounts/check/", session.get.call_args.args[0])
        session.post.assert_called_once()
        session.close.assert_called_once()

    def test_explicit_zero_quota_is_limited(self):
        accounts_response = Mock(status_code=200)
        accounts_response.json.return_value = {
            "accounts": {"default": {"account": {"plan_type": "free"}}},
        }
        init_response = Mock(status_code=200)
        init_response.json.return_value = {
            "limits_progress": [{"feature_name": "image_gen", "remaining": 0}],
        }
        session = Mock()
        session.headers = {}
        session.get.return_value = accounts_response
        session.post.return_value = init_response
        identity = {
            "device_id": "fixture-device", "locale": "en-US",
            "timezone_offset_min": 0, "impersonate": "firefox147",
        }
        with (
            patch.object(account_health, "_request_identity", return_value=identity),
            patch.object(account_health, "_identity_headers", return_value={}),
            patch.object(account_health, "_session", return_value=session),
        ):
            result = account_health.fetch_remote_account_info({"access_token": "valid-at"})
        self.assertEqual(result["health_status"], "limited")
        self.assertEqual(result["quota"], 0)
        self.assertFalse(result["image_quota_unknown"])

    def test_failed_account_probe_skips_optional_quota_probe(self):
        session = Mock()
        session.headers = {}
        session.get.return_value = Mock(status_code=503, text="unavailable")
        identity = {
            "device_id": "fixture-device", "locale": "en-US",
            "timezone_offset_min": 0, "impersonate": "firefox147",
        }
        with (
            patch.object(account_health, "_request_identity", return_value=identity),
            patch.object(account_health, "_identity_headers", return_value={}),
            patch.object(account_health, "_session", return_value=session),
        ):
            with self.assertRaisesRegex(RuntimeError, "health_http_503"):
                account_health.fetch_remote_account_info({"access_token": "valid-at"})
        session.post.assert_not_called()
        session.close.assert_called_once()

    def test_invalid_at_stops_before_other_health_requests(self):
        response = Mock(status_code=401)
        session = Mock()
        session.get.return_value = response
        identity = {
            "device_id": "fixture-device", "locale": "en-US",
            "timezone_offset_min": 0, "impersonate": "firefox147",
        }
        with (
            patch.object(account_health, "_request_identity", return_value=identity),
            patch.object(account_health, "_identity_headers", return_value={}),
            patch.object(account_health, "_session", return_value=session),
        ):
            with self.assertRaises(account_health.InvalidAccessTokenError):
                account_health.fetch_remote_account_info({"access_token": "expired-at"})
        self.assertEqual(session.get.call_count, 1)
        session.post.assert_not_called()
        session.close.assert_called_once()

    def test_deactivated_account_stops_before_other_health_requests(self):
        response = Mock(status_code=200)
        response.json.return_value = {
            "accounts": {"default": {"account": {"is_deactivated": True}}},
        }
        session = Mock()
        session.get.return_value = response
        identity = {
            "device_id": "fixture-device", "locale": "en-US",
            "timezone_offset_min": 0, "impersonate": "firefox147",
        }
        with (
            patch.object(account_health, "_request_identity", return_value=identity),
            patch.object(account_health, "_identity_headers", return_value={}),
            patch.object(account_health, "_session", return_value=session),
        ):
            with self.assertRaises(account_health.AccountDeactivatedError):
                account_health.fetch_remote_account_info({"access_token": "fixture-at"})
        self.assertEqual(session.get.call_count, 1)
        session.post.assert_not_called()
        session.close.assert_called_once()

    def test_job_counts_health_results_without_materializing_the_account_store(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "accounts.sqlite3"
        candidates = [
            {"key": "email:alive@example.com", "email": "alive@example.com"},
            {"key": "email:limited@example.com", "email": "limited@example.com"},
            {"key": "email:invalid@example.com", "email": "invalid@example.com"},
        ]
        states = {
            "alive@example.com": "alive",
            "limited@example.com": "limited",
            "invalid@example.com": "invalid",
        }

        def load(keys, _path):
            return {
                key: {"email": key.removeprefix("email:")}
                for key in keys
            }

        def check(record, **_kwargs):
            return {**record, "health_status": states[record["email"]]}

        manager = AccountHealthJobs(path=path)
        persisted = []
        with patch(
                "common.account_health_jobs.configured_health_proxy_candidates",
                return_value=["socks5h://fixture.invalid:1080"],
        ) as proxy_loader, patch(
                "common.account_health_jobs.load_account_records_by_keys",
                side_effect=load,
        ) as loader, patch(
                "common.account_health_jobs.check_account",
                side_effect=check,
        ) as checker, patch(
                "common.account_health_jobs.upsert_account_records",
                side_effect=lambda rows, _path, **_kwargs: persisted.extend(rows),
        ) as writer:
            started = manager.start(candidates, concurrency=200)
            self.assertEqual(started["concurrency"], 200)
            deadline = time.monotonic() + 3
            snapshot = started
            while snapshot["status"] not in {"completed", "stopped"} and time.monotonic() < deadline:
                time.sleep(0.01)
                snapshot = manager.active()

        self.assertEqual(snapshot["status"], "completed")
        self.assertEqual(snapshot["done"], 3)
        self.assertEqual(snapshot["alive"], 1)
        self.assertEqual(snapshot["limited"], 1)
        self.assertEqual(snapshot["invalid"], 1)
        self.assertLessEqual(len(snapshot["items"]), 500)
        self.assertEqual(loader.call_count, 1)
        proxy_loader.assert_called_once()
        self.assertTrue(all(
            call.kwargs["proxy_candidates"] == ["socks5h://fixture.invalid:1080"]
            for call in checker.call_args_list
        ))
        self.assertEqual(writer.call_count, 1)
        self.assertEqual(len(persisted), 3)
        self.assertFalse(writer.call_args.kwargs["include_records"])


if __name__ == "__main__":
    unittest.main()
