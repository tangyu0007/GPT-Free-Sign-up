"""Keep all account consumers on the selected production backend."""
from __future__ import annotations

import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common import account_store, postgres_compat


class PostgresAccountRoutingTests(unittest.TestCase):
    def test_explicit_sqlite_identity_routes_to_postgres(self):
        db_path = account_store.ACCOUNTS_DB_FILE
        sentinel = object()
        with patch.dict(os.environ, {"ACCOUNT_STORE_BACKEND": "postgres"}), \
             patch.object(postgres_compat, "connect", return_value=sentinel) as pg_connect, \
             patch("sqlite3.connect", side_effect=AssertionError("stale SQLite read")):
            self.assertIs(account_store.open_account_readonly(db_path), sentinel)
            pg_connect.assert_called_once_with()

    def test_postgres_export_fetches_bounded_keyset_pages(self):
        values = [(f"key-{index:03d}", f"value-{index}") for index in range(250)]

        class Cursor:
            def __init__(self, rows):
                self.rows = rows

            def fetchall(self):
                return self.rows

        class Connection:
            is_postgres = True

            def __init__(self):
                self.calls = []

            def execute(self, sql, params):
                self.calls.append((sql, params))
                last_key = params[-1]
                return Cursor([row for row in values if row[0] > last_key][:200])

        connection = Connection()
        rows = list(account_store._iter_account_export_rows(
            connection, "payload", "health_status = ?", ["alive"],
        ))
        self.assertEqual(len(rows), 250)
        self.assertEqual(rows[0], ("value-0",))
        self.assertEqual(rows[-1], ("value-249",))
        self.assertEqual(len(connection.calls), 3)
        self.assertTrue(all("LIMIT 200" in sql for sql, _ in connection.calls))


if __name__ == "__main__":
    unittest.main()
