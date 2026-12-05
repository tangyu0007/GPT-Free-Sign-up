"""AT checks stay lightweight and silently repair renewable tokens."""
from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common import account_health
from common.account_token_jobs import AccountTokenJobs


class AccountTokenJobTests(unittest.TestCase):
    def test_probe_access_token_uses_only_accounts_check(self):
        response = Mock(status_code=200)
        response.json.return_value = {
            "accounts": {"default": {"account": {"account_id": "acct-1"}}},
        }
        session = Mock()
        session.get.return_value = response
        identity = {
            "device_id": "device-1", "locale": "en-US",
            "timezone_offset_min": "0", "impersonate": "firefox147",
        }
        with (
            patch.object(account_health, "_token_expired", return_value=False),
            patch.object(account_health, "_request_identity", return_value=identity),
            patch.object(account_health, "_identity_headers", return_value={}),
            patch.object(account_health, "_session", return_value=session),
        ):
            account = account_health.probe_access_token({
                "access_token": "valid-at", "account_id": "acct-1",
            }, proxy="socks5h://fixture.invalid:1080")
        self.assertEqual(account["account_id"], "acct-1")
        self.assertEqual(session.get.call_count, 1)
        self.assertIn("/accounts/check/", session.get.call_args.args[0])
        session.post.assert_not_called()
        session.close.assert_called_once()

    def test_expired_token_stops_before_network(self):
        with patch.object(account_health, "_token_expired", return_value=True), \
                patch.object(account_health, "_session") as session:
            with self.assertRaisesRegex(account_health.InvalidAccessTokenError, "已到期"):
                account_health.probe_access_token({"access_token": "expired-at"})
        session.assert_not_called()

    def test_job_counts_valid_repaired_and_reauth_without_password_login(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "accounts.sqlite3"
        candidates = [
            {"key": "email:valid@example.com", "email": "valid@example.com"},
            {"key": "email:repair@example.com", "email": "repair@example.com"},
            {"key": "email:login@example.com", "email": "login@example.com"},
        ]
        records = {
            "email:valid@example.com": {
                "email": "valid@example.com", "access_token": "valid-at",
            },
            "email:repair@example.com": {
                "email": "repair@example.com", "access_token": "expired-at",
                "session_token": "session-repair",
            },
            "email:login@example.com": {
                "email": "login@example.com", "access_token": "expired-at",
                "password": "must-not-be-used", "totp_secret": "TOTP",
            },
        }

        def probe(record, **_kwargs):
            if record.get("access_token") in {"valid-at", "new-at"}:
                return {"account_id": record.get("account_id") or "acct"}
            raise account_health.InvalidAccessTokenError("AT 已到期")

        manager = AccountTokenJobs(path=path)
        persisted = []
        with patch(
                "common.account_token_jobs.configured_health_proxy_candidates",
                return_value=["socks5h://fixture.invalid:1080"],
        ), patch(
                "common.account_token_jobs.load_account_records_by_keys",
                side_effect=lambda keys, _path: {key: records[key] for key in keys},
        ), patch(
                "common.account_token_jobs.probe_access_token",
                side_effect=probe,
        ) as checker, patch(
                "common.account_token_jobs.refresh_chatgpt_session_tokens",
                return_value={**records["email:repair@example.com"], "access_token": "new-at"},
        ) as session_refresh, patch(
                "common.account_token_jobs.refresh_oauth_tokens",
        ) as oauth_refresh, patch(
                "common.account_token_jobs.upsert_account_records",
                side_effect=lambda rows, _path, **_kwargs: persisted.extend(rows),
        ) as writer:
            started = manager.start(candidates, concurrency=200)
            deadline = time.monotonic() + 3
            snapshot = started
            while snapshot["status"] not in {"completed", "stopped", "failed"} and time.monotonic() < deadline:
                time.sleep(0.01)
                snapshot = manager.active()

        self.assertEqual(snapshot["status"], "completed")
        self.assertEqual(snapshot["valid"], 1)
        self.assertEqual(snapshot["repaired"], 1)
        self.assertEqual(snapshot["reauth_required"], 1)
        self.assertEqual(snapshot["done"], 3)
        self.assertEqual(len(persisted), 3)
        self.assertEqual(
            {record["email"]: record["access_token_status"] for record in persisted},
            {
                "valid@example.com": "valid",
                "repair@example.com": "repaired",
                "login@example.com": "reauth_required",
            },
        )
        session_refresh.assert_called_once()
        oauth_refresh.assert_not_called()
        self.assertEqual(checker.call_count, 4)
        self.assertEqual(writer.call_count, 1)
        self.assertFalse(writer.call_args.kwargs["include_records"])


if __name__ == "__main__":
    unittest.main()
