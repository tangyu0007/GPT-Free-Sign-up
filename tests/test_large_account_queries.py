"""SQLite panel queries must stay bounded when private account rows are large."""
from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
from common import account_store


class LargeAccountQueryTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        self.json_path = root / "registered_accounts.json"
        self.db_path = root / "registered_accounts.sqlite3"
        self.patchers = [
            patch.object(account_store, "ACCOUNTS_FILE", self.json_path),
            patch.object(account_store, "ACCOUNTS_DB_FILE", self.db_path),
        ]
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)
        account_store._SQLITE_SCHEMA_READY.clear()
        self.addCleanup(account_store._SQLITE_SCHEMA_READY.clear)

    def save(self, **fields):
        record = {
            "email": fields.pop("email"),
            "registered_at": fields.pop("registered_at", "2026-01-01T00:00:00Z"),
            "registration_state": fields.pop("registration_state", "complete"),
            "health_status": fields.pop("health_status", "alive"),
            # This stands in for the large cookie/session material in production.
            "cookies": {"private": "x" * 100_000},
            **fields,
        }
        account_store.upsert_account_record(record, self.json_path)

    def test_page_recovery_lookup_and_mailbox_queries_never_load_the_whole_store(self):
        self.save(email="owner@icloud.com", group_id="g1", account_id="acct-owner")
        self.save(
            email="owner+split1@icloud.com", group_id="g1",
            registration_state="security_pending", recovery_next_attempt_at=600,
            secondary_recovery_attempts=2,
            registration_recovery_kind="security_pending",
            registration_identity_required=True,
            security_completion_error="registration_identity_verification_required",
            remote_account_created=True,
            password="saved-password",
            totp_secret="JBSWY3DPEHPK3PXP",
        )
        self.save(
            email="recycled@icloud.com", group_id="g2",
            registration_state="registration_incomplete", recovery_disposition="recycled",
        )
        self.save(email="other@example.com", group_id="", health_status="legacy")

        with patch.object(account_store, "load_accounts", side_effect=AssertionError("full load")):
            page = account_store.query_account_public_page(
                group="g1", page=1, page_size=1, path=self.json_path,
            )
            self.assertEqual(page["total"], 2)
            self.assertEqual(len(page["items"]), 1)
            self.assertEqual(page["registration_counts"]["complete"], 1)
            self.assertEqual(page["registration_counts"]["pending"], 1)
            self.assertEqual(page["offer_counts"]["all"], 2)
            self.assertEqual(page["offer_counts"]["pending"], 2)
            pending = account_store.load_recovery_accounts(self.json_path)
            self.assertEqual([row["email"] for row in pending], ["owner+split1@icloud.com"])
            self.assertEqual(
                account_store.find_account_record("OWNER@ICLOUD.COM", self.json_path)["account_id"],
                "acct-owner",
            )
            exact_rows = account_store.load_account_public_views_for_emails(
                {"owner@icloud.com", "missing@icloud.com"}, self.json_path,
            )
            self.assertEqual([row["email"] for row in exact_rows], ["owner@icloud.com"])
            mailbox_rows = account_store.load_mailbox_account_public_views(
                {"owner@icloud.com"}, self.json_path,
            )
            self.assertEqual(
                {row["email"] for row in mailbox_rows},
                {"owner@icloud.com", "owner+split1@icloud.com"},
            )
            recovery_rows = account_store.load_mailbox_account_recovery_views(
                {"owner@icloud.com"}, self.json_path,
            )
            self.assertEqual(
                {row["email"] for row in recovery_rows},
                {"owner@icloud.com", "owner+split1@icloud.com"},
            )
            pending_row = next(
                row for row in recovery_rows
                if row["email"] == "owner+split1@icloud.com"
            )
            self.assertTrue(pending_row["has_password"])
            self.assertTrue(pending_row["has_totp"])
            self.assertTrue(pending_row["registration_identity_required"])
            self.assertEqual(pending_row["secondary_recovery_attempts"], 2)
            self.assertNotIn("cookies", pending_row)
            self.assertNotIn("saved-password", repr(recovery_rows))

        recycled = account_store.query_account_public_page(
            registration_status="recycled", path=self.json_path,
        )
        self.assertEqual(recycled["total"], 0)
        self.assertEqual(recycled["items"], [])
        unknown = account_store.query_account_public_page(
            status="unknown", group="ungrouped", path=self.json_path,
        )
        self.assertEqual(unknown["total"], 1)
        self.assertEqual(unknown["items"][0]["email"], "other@example.com")

    def test_mailbox_views_use_partial_base_email_index(self):
        self.save(email="owner@icloud.com")
        self.save(email="owner+split1@icloud.com", registration_state="security_pending")
        self.save(email="other@example.com")
        statements = []
        original_ensure = account_store._ensure_sqlite

        def traced(path):
            store = original_ensure(path)
            if store is not None:
                store[1].set_trace_callback(statements.append)
            return store

        with patch.object(account_store, "_ensure_sqlite", side_effect=traced):
            public = account_store.load_mailbox_account_public_views(
                {"owner@icloud.com"}, self.json_path,
            )
            recovery = account_store.load_mailbox_account_recovery_views(
                {"owner@icloud.com"}, self.json_path,
            )
        self.assertEqual(len(public), 2)
        self.assertEqual(len(recovery), 2)
        queries = [
            sql for sql in statements
            if "FROM accounts" in sql and "base_email IN" in sql
        ]
        self.assertEqual(len(queries), 2)
        connection = sqlite3.connect(self.db_path)
        try:
            for query in queries:
                plan = " ".join(
                    str(row[3])
                    for row in connection.execute("EXPLAIN QUERY PLAN " + query)
                )
                self.assertIn("USING INDEX idx_accounts_base_email", plan)
        finally:
            connection.close()

    def test_bounded_delete_can_skip_returning_all_private_records(self):
        self.save(email="delete@example.com")
        self.save(email="keep@example.com")
        removed, remaining = account_store.delete_account_records(
            ["email:delete@example.com"], include_records=False, path=self.json_path,
        )
        self.assertEqual(removed, 1)
        self.assertEqual(remaining, [])
        page = account_store.query_account_public_page(path=self.json_path)
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["email"], "keep@example.com")

    def test_legacy_database_adds_and_backfills_recovery_columns(self):
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "email": "legacy@icloud.com",
            "registration_state": "security_pending",
            "recovery_disposition": "",
            "recovery_next_attempt_at": 1234,
        }
        public = account_store.account_public_view(payload)
        connection = sqlite3.connect(self.db_path)
        try:
            connection.executescript(
                """
                CREATE TABLE accounts (
                    canonical_key TEXT PRIMARY KEY,
                    email TEXT NOT NULL DEFAULT '',
                    account_id TEXT NOT NULL DEFAULT '',
                    group_id TEXT NOT NULL DEFAULT '',
                    health_status TEXT NOT NULL DEFAULT '',
                    registered_epoch REAL NOT NULL DEFAULT 0,
                    updated_epoch REAL NOT NULL DEFAULT 0,
                    payload TEXT NOT NULL,
                    public_payload TEXT NOT NULL
                );
                CREATE TABLE account_meta (name TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO account_meta(name, value) VALUES ('json_migrated', '1');
                """
            )
            connection.execute(
                "INSERT INTO accounts VALUES (?, ?, '', '', ?, 0, 0, ?, ?)",
                (
                    "email:legacy@icloud.com", "legacy@icloud.com",
                    public["health_status"], json.dumps(payload), json.dumps(public),
                ),
            )
            connection.commit()
        finally:
            connection.close()

        pending = account_store.load_recovery_accounts(self.json_path)
        self.assertEqual([row["email"] for row in pending], ["legacy@icloud.com"])
        connection = sqlite3.connect(self.db_path)
        try:
            columns = {row[1] for row in connection.execute("PRAGMA table_info(accounts)")}
            row = connection.execute(
                "SELECT registration_state, recovery_disposition, recovery_next_attempt_at FROM accounts"
            ).fetchone()
        finally:
            connection.close()
        self.assertTrue({
            "registration_state", "recovery_disposition", "recovery_next_attempt_at",
        }.issubset(columns))
        self.assertEqual(row, ("registration_incomplete", "", 1234.0))

    def test_registered_over_three_days_filter_uses_indexed_registration_time(self):
        old = (datetime.now(timezone.utc) - timedelta(days=4)).isoformat()
        recent = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        self.save(email="old@icloud.com", registered_at=old)
        self.save(email="recent@icloud.com", registered_at=recent)
        page = account_store.query_account_public_page(
            registered_age="older_than_3d", path=self.json_path,
        )
        self.assertEqual(page["age_counts"], {"older_than_3d": 1})
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["email"], "old@icloud.com")

    def test_observed_exit_country_filters_page_jobs_and_export_consistently(self):
        credentials = {
            "access_token": "fixture-at", "password": "fixture-password",
            "totp_secret": "JBSWY3DPEHPK3PXP",
        }
        self.save(email="ph@icloud.com", network_exit={
            "ok": True, "ip": "203.0.113.1", "country": "PH",
        }, **credentials)
        self.save(email="in@icloud.com", network_exit={
            "ok": True, "ip": "203.0.113.2", "country": "IN",
        }, **credentials)
        self.save(email="unknown@icloud.com", **credentials)

        page = account_store.query_account_public_page(exit_country="IN", path=self.json_path)
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["email"], "in@icloud.com")
        self.assertEqual(page["exit_country_counts"], {
            "all": 3, "PH": 2, "IN": 1,
        })
        self.assertEqual(
            account_store.load_account_health_candidates(
                exit_country="IN", path=self.json_path,
            )[0]["email"],
            "in@icloud.com",
        )
        self.assertEqual(
            account_store.load_account_offer_candidates(
                exit_country="IN", path=self.json_path,
            )[0]["email"],
            "in@icloud.com",
        )
        self.assertEqual(account_store.count_account_export_rows(
            export_format="at", exit_country="IN", path=self.json_path,
        ), 1)
        self.assertEqual(len(list(account_store.iter_account_export_lines(
            export_format="security", exit_country="IN", path=self.json_path,
        ))), 1)
        self.assertEqual(account_store.query_account_public_page(
            exit_country="unknown", path=self.json_path,
        )["total"], 0)
        with patch.object(account_store, "_load_sqlite_public_views", side_effect=AssertionError("empty page scan")):
            self.assertEqual(account_store.query_account_public_page(
                exit_country="JP", path=self.json_path,
            )["total"], 0)
        connection = sqlite3.connect(self.db_path)
        try:
            plan = " ".join(str(row[3]) for row in connection.execute(
                "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM accounts "
                "WHERE is_plus = 0 AND recovery_disposition <> 'recycled' "
                f"AND {account_store._PANEL_EXIT_COUNTRY_SQL} = 'IN'"
            ))
        finally:
            connection.close()
        self.assertIn("idx_accounts_free_binary_country", plan)
        with self.assertRaisesRegex(ValueError, "出口国家"):
            account_store.load_account_health_candidates(
                exit_country="INVALID", path=self.json_path,
            )

    def test_unmeasured_exit_uses_saved_proxy_group_without_changing_measured_exit(self):
        credentials = {
            "access_token": "fixture-at", "password": "fixture-password",
            "totp_secret": "JBSWY3DPEHPK3PXP",
        }
        proxy = lambda country: f"socks5h://user-res-{country}-Lsid-1234:pw@proxy.invalid:9595"
        self.save(email="ph-unmeasured@icloud.com", proxy=proxy("PH"), **credentials)
        self.save(email="in-unmeasured@icloud.com", proxy=proxy("IN"), **credentials)
        self.save(email="unidentified@icloud.com", **credentials)
        self.save(email="observed-us@icloud.com", proxy=proxy("PH"),
                  network_exit={"ok": True, "ip": "203.0.113.4", "country": "US"},
                  **credentials)

        page = account_store.query_account_public_page(path=self.json_path)
        self.assertEqual(page["exit_country_counts"], {
            "all": 4, "PH": 3, "IN": 1,
        })
        for country, expected in (
            ("PH", {"ph-unmeasured@icloud.com", "unidentified@icloud.com", "observed-us@icloud.com"}),
            ("IN", {"in-unmeasured@icloud.com"}),
        ):
            selected = account_store.query_account_public_page(
                exit_country=country, path=self.json_path,
            )
            self.assertEqual({item["email"] for item in selected["items"]}, expected)
            self.assertEqual({item["email"] for item in account_store.load_account_health_candidates(
                exit_country=country, path=self.json_path,
            )}, expected)
            self.assertEqual(account_store.count_account_export_rows(
                export_format="at", exit_country=country, path=self.json_path,
            ), len(expected))
        self.assertEqual(account_store.query_account_public_page(
            exit_country="unknown", path=self.json_path,
        )["total"], 0)

    def test_recycled_accounts_are_hidden_from_library_actions_but_preserved(self):
        self.save(
            email="recycled@icloud.com",
            recovery_disposition="recycled",
            access_token="private-at",
            password="private-password",
            totp_secret="JBSWY3DPEHPK3PXP",
            mfa_enabled=True,
        )
        self.assertEqual(
            account_store.query_account_public_page(path=self.json_path)["total"],
            0,
        )
        self.assertEqual(
            account_store.load_account_offer_candidates(path=self.json_path),
            [],
        )
        self.assertEqual(
            account_store.load_account_health_candidates(path=self.json_path),
            [],
        )
        self.assertEqual(
            account_store.count_account_export_rows(
                export_format="at", path=self.json_path,
            ),
            0,
        )
        self.assertEqual(
            list(account_store.iter_account_export_lines(
                export_format="security", path=self.json_path,
            )),
            [],
        )
        stored = account_store.find_account_record("recycled@icloud.com", self.json_path)
        self.assertEqual(stored["access_token"], "private-at")
        self.assertEqual(stored["recovery_disposition"], "recycled")

    def test_free_library_filters_plus_from_pages_actions_and_exports(self):
        self.save(
            email="free@icloud.com", plan_type="free", access_token="at-free",
            password="password-free", totp_secret="JBSWY3DPEHPK3PXP",
        )
        self.save(
            email="plus@icloud.com", plan_type="chatgptplusplan", access_token="at-plus",
            password="password-plus", totp_secret="JBSWY3DPEHPK3PXQ",
        )

        self.assertEqual(
            account_store.query_account_public_page(path=self.json_path)["total"],
            2,
        )
        page = account_store.query_account_public_page(
            exclude_plus=True, path=self.json_path,
        )
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["health_counts"]["all"], 1)
        self.assertEqual(page["items"][0]["email"], "free@icloud.com")
        self.assertEqual(
            {row["email"] for row in account_store.load_account_offer_candidates(
                exclude_plus=True, path=self.json_path,
            )},
            {"free@icloud.com"},
        )
        self.assertEqual(
            {row["email"] for row in account_store.load_account_health_candidates(
                exclude_plus=True, path=self.json_path,
            )},
            {"free@icloud.com"},
        )
        self.assertEqual(
            account_store.count_account_export_rows(
                export_format="security", exclude_plus=True, path=self.json_path,
            ),
            1,
        )
        self.assertEqual(
            list(account_store.iter_account_export_lines(
                export_format="security", exclude_plus=True, path=self.json_path,
            )),
            ["free@icloud.com----password-free----JBSWY3DPEHPK3PXP\n"],
        )

    def test_free_library_facets_use_index_without_reading_private_rows(self):
        self.save(
            email="zero@icloud.com", plan_type="free",
            trial_eligibility_status="eligible", health_status="alive",
        )
        self.save(
            email="half@icloud.com", plan_type="free",
            trial_eligibility_status="ineligible",
            trial_eligibility_campaign_id="plus-half-price",
            health_status="invalid",
        )
        self.save(
            email="pending@icloud.com", plan_type="free",
            trial_eligibility_status="other",
        )
        self.save(
            email="plus@icloud.com", plan_type="chatgptplusplan",
            trial_eligibility_status="eligible",
        )
        self.save(
            email="recycled@icloud.com", plan_type="free",
            recovery_disposition="recycled",
        )
        statements = []
        original_ensure = account_store._ensure_sqlite

        def traced(path):
            store = original_ensure(path)
            if store is not None:
                store[1].set_trace_callback(statements.append)
            return store

        with patch.object(account_store, "_ensure_sqlite", side_effect=traced):
            page = account_store.query_account_public_page(
                exclude_plus=True, path=self.json_path,
            )
            filtered = account_store.query_account_public_page(
                exclude_plus=True, offer_status="discount", path=self.json_path,
            )
        self.assertEqual(page["total"], 3)
        self.assertEqual(page["offer_counts"], {
            "all": 3, "eligible": 1, "discount": 1,
            "ineligible": 0, "pending": 1,
        })
        self.assertEqual(filtered["total"], 1)
        self.assertEqual(filtered["items"][0]["email"], "half@icloud.com")

        facet_sql = next(sql for sql in statements if "GROUP BY 1,2,3,4" in sql)
        count_sql = next(
            sql for sql in statements
            if "SELECT COUNT(*) FROM accounts" in sql and "is_plus = 0" in sql
        )
        connection = sqlite3.connect(self.db_path)
        try:
            columns = {
                row[1] for row in connection.execute("PRAGMA table_xinfo(accounts)")
            }
            self.assertTrue({"offer_bucket", "is_plus"}.issubset(columns))
            facet_columns = [
                (row[2], row[3]) for row in connection.execute(
                    "PRAGMA index_xinfo('idx_accounts_free_facets')"
                ) if row[5] == 1
            ]
            self.assertEqual(facet_columns[:4], [
                ("offer_bucket", 0), ("registered_epoch", 1),
                ("email", 1), ("canonical_key", 0),
            ])
            facet_plan = " ".join(
                str(row[3])
                for row in connection.execute("EXPLAIN QUERY PLAN " + facet_sql)
            )
            self.assertIn("idx_accounts_free_facets", facet_plan)
            count_plan = " ".join(
                str(row[3])
                for row in connection.execute("EXPLAIN QUERY PLAN " + count_sql)
            )
            self.assertTrue(
                "idx_accounts_free_facets" in count_plan
                or "idx_accounts_free_binary_country" in count_plan
            )
            offer_page_sql = next(
                sql for sql in statements
                if "SELECT rowid FROM accounts" in sql
                and "offer_bucket = 'discount'" in sql
            )
            offer_plan = " ".join(
                str(row[3]) for row in connection.execute(
                    "EXPLAIN QUERY PLAN " + offer_page_sql,
                )
            )
            self.assertIn("SEARCH accounts USING INDEX idx_accounts_free_facets", offer_plan)
            self.assertNotIn("TEMP B-TREE", offer_plan)
            instructions = connection.execute("EXPLAIN " + facet_sql).fetchall()
            self.assertFalse([
                row for row in instructions
                if row[1] == "Column" and row[2] == 0
            ])
        finally:
            connection.close()

    def test_unrelated_campaign_is_not_displayed_as_half_price(self):
        self.save(
            email="go@icloud.com", access_token="at-go", plan_type="free",
            trial_eligibility_status="ineligible",
            trial_eligibility_campaign_id="go-1-month-free",
        )
        self.save(
            email="half@icloud.com", access_token="at-half", plan_type="free",
            trial_eligibility_status="ineligible",
            trial_eligibility_campaign_id="plus-half-price",
        )
        page = account_store.query_account_public_page(path=self.json_path)
        by_email = {row["email"]: row for row in page["items"]}
        self.assertEqual(by_email["go@icloud.com"]["trial_eligibility_label"], "无优惠")
        self.assertEqual(by_email["half@icloud.com"]["trial_eligibility_label"], "半价")
        self.assertEqual(page["offer_counts"]["discount"], 1)
        self.assertEqual(page["offer_counts"]["ineligible"], 1)
        self.assertEqual(
            account_store.find_account_record("go@icloud.com", self.json_path)[
                "trial_eligibility_campaign_id"
            ],
            "go-1-month-free",
        )

    def test_offer_selection_reads_keys_without_decoding_private_payloads(self):
        self.save(email="offer@icloud.com", access_token="private-at")
        self.save(
            email="renew@icloud.com", password="private-password",
            totp_secret="JBSWY3DPEHPK3PXP",
        )
        self.save(email="unusable@icloud.com")
        with patch.object(
            account_store, "_decode_payload", side_effect=AssertionError("decoded payload"),
        ):
            candidates = account_store.load_account_offer_candidates(path=self.json_path)
        self.assertEqual(candidates, [
            {"key": "email:offer@icloud.com", "email": "offer@icloud.com"},
            {"key": "email:renew@icloud.com", "email": "renew@icloud.com"},
        ])

    def test_filtered_page_selects_keys_before_loading_private_fields(self):
        for index in range(12):
            self.save(
                email=f"filtered-{index:02d}@icloud.com",
                registered_at=f"2026-01-{index + 1:02d}T00:00:00Z",
                plan_type="free", health_status="invalid",
                trial_eligibility_status="eligible",
            )
        statements = []
        original_ensure = account_store._ensure_sqlite

        def traced(path):
            store = original_ensure(path)
            if store is not None:
                store[1].set_trace_callback(statements.append)
            return store

        with patch.object(account_store, "_ensure_sqlite", side_effect=traced):
            page = account_store.query_account_public_page(
                status="invalid", offer_status="eligible", exclude_plus=True,
                page=2, page_size=2, path=self.json_path,
            )
        self.assertEqual(page["total"], 12)
        self.assertEqual(
            [row["email"] for row in page["items"]],
            ["filtered-09@icloud.com", "filtered-08@icloud.com"],
        )
        key_queries = [sql for sql in statements if "SELECT rowid FROM accounts" in sql]
        private_queries = [
            sql for sql in statements
            if "SELECT rowid, public_payload" in sql
        ]
        self.assertEqual(len(key_queries), 1)
        self.assertEqual(len(private_queries), 1)
        self.assertIn("INDEXED BY idx_accounts_free_facets", key_queries[0])
        self.assertIn("WHERE rowid IN (", private_queries[0])
        self.assertNotIn("ORDER BY", private_queries[0])

    def test_existing_facet_index_upgrades_without_losing_account_rows(self):
        self.save(email="kept@icloud.com", plan_type="free")
        connection = sqlite3.connect(self.db_path)
        try:
            connection.execute("DROP INDEX idx_accounts_free_facets")
            connection.execute(
                "CREATE INDEX idx_accounts_free_facets ON accounts "
                "(health_status, registration_state, recovery_disposition, "
                "registered_epoch, offer_bucket, group_id, email, account_id) "
                "WHERE is_plus = 0 AND recovery_disposition <> 'recycled'"
            )
            connection.commit()
        finally:
            connection.close()
        account_store._SQLITE_SCHEMA_READY.clear()

        page = account_store.query_account_public_page(
            exclude_plus=True, path=self.json_path,
        )
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["email"], "kept@icloud.com")
        connection = sqlite3.connect(self.db_path)
        try:
            facet_columns = [
                (row[2], row[3]) for row in connection.execute(
                    "PRAGMA index_xinfo('idx_accounts_free_facets')"
                ) if row[5] == 1
            ]
            self.assertEqual(facet_columns[:4], [
                ("offer_bucket", 0), ("registered_epoch", 1),
                ("email", 1), ("canonical_key", 0),
            ])
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM accounts").fetchone()[0], 1,
            )
            self.assertEqual(
                connection.execute("PRAGMA quick_check").fetchone()[0], "ok",
            )
        finally:
            connection.close()

    def test_exact_and_multiline_email_search_is_indexed_deduplicated_and_shared(self):
        self.save(
            email="first@icloud.com", account_id="acct-first",
            access_token="at-first", health_status="alive", plan_type="free",
        )
        self.save(
            email="second@icloud.com", account_id="acct-second",
            access_token="at-second", health_status="invalid", plan_type="free",
        )
        self.save(
            email="plus@icloud.com", account_id="acct-plus",
            access_token="at-plus", health_status="alive", plan_type="chatgptplusplan",
        )
        self.save(
            email="recycled@icloud.com", account_id="acct-recycled",
            access_token="at-recycled", health_status="alive",
            recovery_disposition="recycled",
        )

        exact_sql, exact_params = account_store._sqlite_keyword_predicate(
            " FIRST@ICLOUD.COM ",
        )
        self.assertEqual(exact_sql, "email <> '' AND email = ?")
        self.assertEqual(exact_params, ["first@icloud.com"])
        self.assertNotIn("LIKE", exact_sql)
        _, connection = account_store._ensure_sqlite(self.json_path)
        try:
            plan = " ".join(
                str(row[3]) for row in connection.execute(
                    "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM accounts "
                    f"WHERE recovery_disposition <> 'recycled' AND {exact_sql}",
                    exact_params,
                )
            )
        finally:
            connection.close()
        self.assertIn("idx_accounts_email", plan)

        query = "\n".join((
            "FIRST@ICLOUD.COM", "second@icloud.com", "first@icloud.com",
            "plus@icloud.com", "recycled@icloud.com",
        ))
        batch_sql, batch_params = account_store._sqlite_keyword_predicate(query)
        self.assertIn("email IN", batch_sql)
        self.assertEqual(batch_params.count("first@icloud.com"), 1)

        page = account_store.query_account_public_page(
            q=query, exclude_plus=True, path=self.json_path,
        )
        self.assertEqual(page["total"], 2)
        self.assertEqual(
            {row["email"] for row in page["items"]},
            {"first@icloud.com", "second@icloud.com"},
        )
        self.assertEqual(page["health_counts"]["all"], 2)
        self.assertEqual(page["health_counts"]["alive"], 1)
        self.assertEqual(page["health_counts"]["invalid"], 1)
        self.assertEqual(
            account_store.load_account_health_candidates(
                q=query, exclude_plus=True, path=self.json_path,
            ),
            [
                {"key": "account_id:acct-first", "email": "first@icloud.com"},
                {"key": "account_id:acct-second", "email": "second@icloud.com"},
            ],
        )
        self.assertEqual(
            account_store.count_account_export_rows(
                export_format="at", q=query, exclude_plus=True, path=self.json_path,
            ),
            2,
        )

    def test_multiline_email_search_rejects_invalid_or_oversized_batches(self):
        credential_sql, credential_params = account_store._sqlite_keyword_predicate(
            "FIRST@icloud.com----private-password----private-totp\nsecond@icloud.com"
        )
        self.assertIn("email IN", credential_sql)
        self.assertEqual(credential_params, ["first@icloud.com", "second@icloud.com"])
        self.assertNotIn("private-password", str(credential_params))
        with self.assertRaisesRegex(ValueError, "每行填写一个完整邮箱"):
            account_store._sqlite_keyword_predicate(
                "valid@icloud.com\nnot-an-email",
            )
        oversized = "\n".join(
            f"bulk-{index}@icloud.com"
            for index in range(account_store.ACCOUNT_SEARCH_MAX_EMAILS + 1)
        )
        with self.assertRaisesRegex(ValueError, "一次最多 500 个邮箱"):
            account_store._sqlite_keyword_predicate(oversized)

    def test_registered_date_uses_the_shanghai_calendar_day_everywhere(self):
        self.save(email="before@icloud.com", registered_at="2026-11-21T15:59:59Z", access_token="at-before")
        self.save(email="start@icloud.com", registered_at="2026-11-21T16:00:00Z", access_token="at-start")
        self.save(email="end@icloud.com", registered_at="2026-11-22T15:59:59Z", access_token="at-end")
        self.save(email="after@icloud.com", registered_at="2026-11-22T16:00:00Z", access_token="at-after")

        page = account_store.query_account_public_page(
            registered_date="2026-11-22", path=self.json_path,
        )
        self.assertEqual(
            {row["email"] for row in page["items"]},
            {"start@icloud.com", "end@icloud.com"},
        )
        self.assertEqual(page["total"], 2)
        self.assertEqual(
            {row["email"] for row in account_store.load_account_offer_candidates(
                registered_date="2026-11-22", path=self.json_path,
            )},
            {"start@icloud.com", "end@icloud.com"},
        )
        self.assertEqual(
            {row["email"] for row in account_store.load_account_health_candidates(
                registered_date="2026-11-22", path=self.json_path,
            )},
            {"start@icloud.com", "end@icloud.com"},
        )
        self.assertEqual(
            account_store.count_account_export_rows(
                export_format="at", registered_date="2026-11-22", path=self.json_path,
            ),
            2,
        )
        self.assertEqual(
            set(account_store.iter_account_export_lines(
                export_format="at", registered_date="2026-11-22", path=self.json_path,
            )),
            {"at-start\n", "at-end\n"},
        )

    def test_available_registration_dates_only_include_matching_free_accounts(self):
        self.save(email="before@icloud.com", registered_at="2026-11-21T15:59:59Z")
        self.save(
            email="match@icloud.com", registered_at="2026-11-21T16:00:00Z",
            trial_eligibility_status="eligible", access_token="at-match",
            network_exit={"ok": True, "country": "PH", "ip": "203.0.113.8"},
        )
        self.save(email="other@icloud.com", registered_at="2026-11-22T15:59:59Z")
        self.save(email="after@icloud.com", registered_at="2026-11-22T16:00:00Z")
        self.save(email="plus@icloud.com", registered_at="2026-11-22T00:00:00Z", plan_type="PLUS")
        self.save(email="recycled@icloud.com", registered_at="2026-11-22T00:00:00Z", recovery_disposition="recycled")

        self.assertEqual(
            account_store.query_account_registered_dates(exclude_plus=True, path=self.json_path),
            [
                {"date": "2026-11-23", "count": 1},
                {"date": "2026-11-22", "count": 2},
                {"date": "2026-11-21", "count": 1},
            ],
        )
        filters = {"offer_status": "eligible", "exit_country": "PH", "exclude_plus": True}
        self.assertEqual(
            account_store.query_account_registered_dates(**filters, path=self.json_path),
            [{"date": "2026-11-22", "count": 1}],
        )
        self.assertEqual(
            account_store.query_account_public_page(
                **filters, registered_date="2026-11-22", path=self.json_path,
            )["total"],
            1,
        )
        self.assertEqual(
            account_store.count_account_export_rows(
                **filters, export_format="at", registered_date="2026-11-22",
                path=self.json_path,
            ),
            1,
        )

    def test_offer_filter_is_shared_by_panel_detection_and_exports(self):
        self.save(
            email="zero@icloud.com", access_token="at-zero",
            trial_eligibility_status="eligible",
            trial_eligibility_label="零元优惠",
        )
        self.save(
            email="half@icloud.com", access_token="at-half",
            trial_eligibility_status="discount",
            trial_eligibility_label="半价优惠",
        )
        self.save(email="pending@icloud.com", access_token="at-pending")
        self.save(email="no-at@icloud.com")

        page = account_store.query_account_public_page(
            offer_status="eligible", path=self.json_path,
        )
        self.assertEqual(page["total"], 1)
        self.assertEqual(page["items"][0]["email"], "zero@icloud.com")

        pending = account_store.load_account_offer_candidates(
            offer_status="pending", path=self.json_path,
        )
        self.assertEqual([row["email"] for row in pending], ["pending@icloud.com"])
        pending_page = account_store.query_account_public_page(
            offer_status="pending", path=self.json_path,
        )
        self.assertEqual(
            {row["email"] for row in pending_page["items"]},
            {"pending@icloud.com", "no-at@icloud.com"},
        )
        self.assertTrue(all(row["trial_eligibility_label"] == "待检测" for row in pending_page["items"]))
        self.assertEqual(
            account_store.count_account_export_rows(
                export_format="at", offer_status="discount", path=self.json_path,
            ),
            1,
        )
        self.assertEqual(
            list(account_store.iter_account_export_lines(
                export_format="at", offer_status="discount", path=self.json_path,
            )),
            ["at-half\n"],
        )

    def test_health_candidates_follow_filters_without_loading_private_payloads(self):
        self.save(
            email="alive-offer@icloud.com", access_token="at-one",
            trial_eligibility_status="eligible",
        )
        self.save(
            email="invalid-offer@icloud.com", access_token="at-two",
            health_status="invalid", trial_eligibility_status="eligible",
        )
        candidates = account_store.load_account_health_candidates(
            status="alive", offer_status="eligible", path=self.json_path,
        )
        self.assertEqual(candidates, [{
            "key": "email:alive-offer@icloud.com",
            "email": "alive-offer@icloud.com",
        }])

    def test_recovery_scheduler_candidates_omit_large_private_session_fields(self):
        self.save(
            email="pending-light@icloud.com",
            registration_state="security_pending",
            access_token="at-private",
            session_token="session-private",
            password="password-private",
            recovery_next_attempt_at=123,
            secondary_recovery_attempts=1,
        )
        candidates = account_store.load_recovery_candidates(self.json_path)
        self.assertEqual(len(candidates), 1)
        candidate = candidates[0]
        self.assertEqual(candidate["email"], "pending-light@icloud.com")
        self.assertEqual(candidate["recovery_next_attempt_at"], 123)
        self.assertEqual(candidate["secondary_recovery_attempts"], 1)
        self.assertTrue(candidate["has_access_token"])
        for private in ("cookies", "access_token", "session_token", "password", "session"):
            self.assertNotIn(private, candidate)
        _, connection = account_store._ensure_sqlite(self.json_path)
        try:
            plan = " ".join(
                str(row[3]) for row in connection.execute(
                    "EXPLAIN QUERY PLAN "
                    "SELECT public_payload, recovery_next_attempt_at FROM accounts "
                    "INDEXED BY idx_accounts_recovery_pending_due "
                    "WHERE registration_state IN ('registration_incomplete', 'security_pending') "
                    "AND recovery_disposition IN ('', 'recycle_pending') "
                    "ORDER BY recovery_next_attempt_at, registered_epoch DESC, email"
                )
            )
        finally:
            connection.close()
        self.assertIn("idx_accounts_recovery_pending_due", plan)
        self.assertNotEqual(plan.strip(), "SCAN accounts")

    def test_json_reader_refuses_sqlite_without_renaming_the_database(self):
        custom = Path(self.directory.name) / "production.sqlite3"
        connection = sqlite3.connect(custom)
        try:
            connection.execute("CREATE TABLE fixture (id INTEGER PRIMARY KEY)")
            connection.commit()
        finally:
            connection.close()

        with self.assertRaisesRegex(ValueError, "refusing to read SQLite database as JSON"):
            account_store._read_unlocked(custom)

        self.assertTrue(custom.is_file())
        self.assertEqual(list(custom.parent.glob("production.bad-*.sqlite3")), [])

    def test_explicit_production_database_path_never_falls_back_to_json(self):
        record = {
            "email": "direct-db@icloud.com",
            "registered_at": "2026-01-01T00:00:00Z",
            "registration_state": "complete",
            "health_status": "alive",
        }

        account_store.upsert_account_records([record], self.db_path)

        saved = account_store.find_account_record("direct-db@icloud.com", self.db_path)
        self.assertEqual(saved["email"], "direct-db@icloud.com")
        connection = sqlite3.connect(self.db_path)
        try:
            self.assertEqual(
                connection.execute(
                    "SELECT value FROM account_meta WHERE name='json_migrated'"
                ).fetchone()[0],
                "1",
            )
            self.assertEqual(connection.execute("PRAGMA quick_check").fetchone()[0], "ok")
        finally:
            connection.close()
        self.assertEqual(list(self.db_path.parent.glob("registered_accounts.bad-*")), [])


if __name__ == "__main__":
    unittest.main()
