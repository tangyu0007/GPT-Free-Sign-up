"""Display original failures and profile requirements without losing checkpoints."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
from common import account_store


class PendingAccountPublicStatusTests(unittest.TestCase):
    def test_server_created_checkpoint_is_preserved_in_the_public_projection(self):
        from account_recovery import recovery_view
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.sqlite3"
            account_store.upsert_account_record({"email": "created@icloud.com", "registration_state": "registration_incomplete", "remote_account_created": True}, path)
            row = account_store.load_account_public_views(None, path)[0]
        self.assertTrue(row["remote_account_created"])
        self.assertIn("账号已创建", recovery_view(row)["recovery_label"])

    def test_account_without_saved_error_displays_its_original_trace_failure(self):
        email = "fixture-pending@icloud.com"
        row = {"email": email, "registration_state": "registration_incomplete", "has_password": True}
        engine = {"GROUPS_FILE": "fixture-groups", "ACCOUNTS_FILE": "fixture-accounts", "list_groups": lambda *_: [], "load_account_public_views": lambda *_: [row]}
        with patch.object(app, "engine_or_none", return_value=engine), patch("mailbox_panel.registration_history", return_value={email: {"error": "等待注册验证码超时"}}):
            response = json.loads(app.api_accounts(page=1, page_size=25).body)
        result = response["items"][0]
        self.assertIn("验证码超时", result["recovery_error"])
        self.assertTrue(result["recovery_pending"])
        self.assertNotEqual(result["registration_state"], "complete")
        self.assertNotIn("security_completion_error", row)

    def test_indexed_account_page_never_scans_registration_history(self):
        email = "fixture-indexed-pending@icloud.com"
        row = {
            "email": email,
            "registration_state": "registration_incomplete",
            "has_password": True,
        }
        page = {
            "items": [row],
            "total": 1,
            "health_counts": {"all": 1},
            "registration_counts": {"pending": 1},
            "age_counts": {"older_than_3d": 0},
            "offer_counts": {"all": 1, "pending": 1},
            "exit_country_counts": {"all": 1, "PH": 1, "IN": 0},
        }
        engine = {
            "GROUPS_FILE": "fixture-groups",
            "ACCOUNTS_FILE": "fixture-accounts",
            "list_groups": lambda *_: [],
            "query_account_public_page": lambda **_kwargs: page,
        }
        with patch.object(app, "engine_or_none", return_value=engine), patch(
            "mailbox_panel.registration_history",
            side_effect=AssertionError("indexed account pages must not scan trace history"),
        ):
            response = json.loads(app.api_accounts(page=1, page_size=25).body)
        self.assertEqual(response["total"], 1)
        self.assertEqual(response["items"][0]["email"], email)
        self.assertNotEqual(response["items"][0]["registration_state"], "complete")

    def test_confirmed_profile_projection_is_consistent_for_json_and_sqlite_stores(self):
        real = {"name": "Fixture Real Name", "birthdate": "1990-01-01", "confirmed": True}
        generated = {"name": "Fixture Test Name", "birthdate": "1990-01-01", "source": "generated_test", "test_confirmed": True, "confirmed": False}
        with tempfile.TemporaryDirectory() as directory:
            for extension in ["json", "sqlite3"]:
                path = Path(directory) / f"fixture.{extension}"
                for index, profile in enumerate([real, generated]):
                    account_store.upsert_account_record({"email": f"fixture-{index}@icloud.com", "registration_state": "registration_incomplete", "registration_profile": profile}, path)
                rows = {row["email"]: row for row in account_store.load_account_public_views(None, path)}
                self.assertTrue(rows["fixture-0@icloud.com"]["has_registration_profile"])
                self.assertTrue(rows["fixture-1@icloud.com"]["has_registration_profile"])
                self.assertTrue(rows["fixture-0@icloud.com"]["has_confirmed_registration_profile"])
                self.assertFalse(rows["fixture-1@icloud.com"]["has_confirmed_registration_profile"])
                self.assertNotIn("Fixture Real Name", json.dumps(rows))
                self.assertNotIn("Fixture Test Name", json.dumps(rows))


if __name__ == "__main__":
    unittest.main()
