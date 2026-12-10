"""The standalone PLUS/sold index must not retain retired checkout state."""
from __future__ import annotations

import json
from contextlib import closing
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from plus_library import PlusLibraryManager


class PlusLibraryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.legacy = self.root / "one_stop.sqlite3"
        self.current = self.root / "account_libraries.sqlite3"
        with closing(sqlite3.connect(self.legacy)) as connection:
            connection.executescript(
                """
                CREATE TABLE plus_library(
                    canonical_key TEXT PRIMARY KEY,
                    email TEXT NOT NULL,
                    checkout_success INTEGER NOT NULL,
                    confirmed_plus INTEGER NOT NULL,
                    hidden INTEGER NOT NULL,
                    sms_marked INTEGER,
                    sold INTEGER NOT NULL,
                    sold_at TEXT NOT NULL,
                    first_added_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    checkout_completed_at TEXT NOT NULL
                );
                CREATE TABLE results(id INTEGER PRIMARY KEY, private_result TEXT);
                CREATE TABLE scheduled_tasks(id INTEGER PRIMARY KEY, payload TEXT);
                INSERT INTO plus_library VALUES(
                    'email:plus@example.test','plus@example.test',1,1,0,NULL,0,'',
                    '2026-11-01T00:00:00Z','2026-11-02T00:00:00Z',
                    '2026-11-01T01:00:00Z'
                );
                INSERT INTO results(private_result) VALUES('retired-result-secret');
                INSERT INTO scheduled_tasks(payload) VALUES('retired-schedule-secret');
                """
            )
        self.manager = PlusLibraryManager(
            self.current,
            accounts_path=lambda: self.root / "accounts.sqlite3",
            legacy_state_path=self.legacy,
        )
        self.addCleanup(self.manager.stop)

    def test_migration_copies_only_account_library_membership(self) -> None:
        with closing(sqlite3.connect(self.current)) as connection:
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            row = connection.execute(
                "SELECT canonical_key,email,checkout_success,confirmed_plus,sold "
                "FROM plus_library"
            ).fetchone()
        self.assertEqual(tables, {"plus_library"})
        self.assertEqual(
            row,
            ("email:plus@example.test", "plus@example.test", 1, 1, 0),
        )
        serialized = self.current.read_bytes()
        self.assertNotIn(b"retired-result-secret", serialized)
        self.assertNotIn(b"retired-schedule-secret", serialized)

    def test_list_and_status_updates_never_return_private_credentials(self) -> None:
        private_record = {
            "email": "plus@example.test",
            "password": "private-password",
            "totp_secret": "PRIVATE-TOTP",
            "access_token": "private-access-token",
            "cookies": {"session": "private-cookie"},
            "plan_type": "plus",
            "health_status": "alive",
            "registration_state": "complete",
        }
        with (
            patch.object(self.manager, "_schedule_confirmed_plus_sync"),
            patch(
                "common.account_store.load_account_records_by_keys",
                return_value={"email:plus@example.test": private_record},
            ),
        ):
            result = self.manager.plus_library()
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["email"], "plus@example.test")
        encoded = json.dumps(result, ensure_ascii=False)
        for secret in (
            "private-password",
            "PRIVATE-TOTP",
            "private-access-token",
            "private-cookie",
        ):
            self.assertNotIn(secret, encoded)

        self.assertTrue(
            self.manager.set_plus_sms_status("email:plus@example.test", True)["sms_recorded"]
        )
        self.assertTrue(
            self.manager.mark_plus_sold("email:plus@example.test")["sold"]
        )
        with (
            patch.object(self.manager, "_schedule_confirmed_plus_sync"),
            patch("common.account_store.load_account_records_by_keys", return_value={}),
        ):
            sold = self.manager.sold_library()
        self.assertEqual(sold["total"], 1)
        self.assertTrue(sold["items"][0]["sms_recorded"])

    def test_batch_credential_search_uses_only_exact_deduplicated_emails(self) -> None:
        with closing(sqlite3.connect(self.current)) as connection:
            connection.execute(
                "INSERT INTO plus_library(canonical_key,email,checkout_success,confirmed_plus,hidden,sold,sold_at,first_added_at,updated_at,checkout_completed_at) "
                "VALUES('email:other@example.test','other@example.test',1,1,0,0,'','2026-11-03T00:00:00Z','','')"
            )
        with patch.object(self.manager, "_schedule_confirmed_plus_sync"):
            result = self.manager.plus_library("PLUS@example.test----private-password----private-totp\nplus@example.test\nmissing@example.test")
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["items"][0]["email"], "plus@example.test")
        self.assertNotIn("private-password", json.dumps(result))
        with self.assertRaisesRegex(ValueError, "完整邮箱"):
            self.manager.plus_library("plus@example.test\ninvalid")

    def test_existing_destination_is_not_reimported_from_legacy(self) -> None:
        with closing(sqlite3.connect(self.current)) as connection:
            connection.execute(
                "UPDATE plus_library SET email='kept@example.test' "
                "WHERE canonical_key='email:plus@example.test'"
            )
            connection.commit()
        second = PlusLibraryManager(
            self.current,
            accounts_path=lambda: self.root / "accounts.sqlite3",
            legacy_state_path=self.legacy,
        )
        self.addCleanup(second.stop)
        with closing(sqlite3.connect(self.current)) as connection:
            email = connection.execute(
                "SELECT email FROM plus_library WHERE canonical_key=?",
                ("email:plus@example.test",),
            ).fetchone()[0]
        self.assertEqual(email, "kept@example.test")


if __name__ == "__main__":
    unittest.main()
