"""Explicitly confirmed profiles save metadata without remote authentication."""
from __future__ import annotations

import copy
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
from account_recovery import find_account, recovery_view
from common import account_store
from fastapi import HTTPException
from pydantic import ValidationError

EMAIL = "pending-profile@icloud.com"
PROFILE = {"name": "Fixture Actual User", "birthdate": "1990-01-01", "confirmed": True}
TEST_PROFILE = {
    "name": "Test Avery Quinn", "birthdate": "1990-01-01", "source": "generated_test",
    "test_confirmed": True, "confirmed": False,
}


class ConfirmedProfileSaveTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "accounts.sqlite3"
        self.job = app.JobState()
        self.automatic = SimpleNamespace(lock=threading.RLock(), wake=MagicMock(),
            snapshot=MagicMock(return_value={"active": False, "email": ""}))
        self.record = {"email": EMAIL, "registration_state": "security_pending",
            "registration_profile_required": True, "security_completion_error": "registration_profile_information_required",
            "password": "fixture-password", "password_set": True, "access_token": "fixture-token",
            "session_token": "fixture-session", "totp_secret": "JBSWY3DPEHPK3PXP",
            "account_id": "fixture-id", "mfa_enabled": False, "recovery_next_attempt_at": 1000000}
        account_store.upsert_account_record(self.record, self.path)
        for patcher in [patch.object(app, "engine", return_value={
                            "ACCOUNTS_FILE": self.path, "load_accounts": account_store.load_accounts,
                        }),
                        patch.object(app, "JOB", self.job), patch.object(app, "IDLE_RECOVERY", self.automatic)]:
            patcher.start()
            self.addCleanup(patcher.stop)
        self.start_job = patch.object(app, "start_job")
        self.start_mock = self.start_job.start()
        self.addCleanup(self.start_job.stop)

    def save(self, **fields):
        values = {"email": EMAIL, **PROFILE, **fields}
        return json.loads(app.api_account_profile(app.ConfirmedProfilePayload(**values)).body)

    def save_test(self, **fields):
        values = {"email": EMAIL, "name": TEST_PROFILE["name"],
                  "birthdate": TEST_PROFILE["birthdate"], "test_confirmed": True, **fields}
        return json.loads(app.api_account_test_profile(app.GeneratedTestProfilePayload(**values)).body)

    def test_save_updates_only_confirmed_profile_metadata_and_wakes_existing_worker(self):
        before = copy.deepcopy(find_account(EMAIL, self.path))
        result = self.save(email="  PENDING-PROFILE@ICLOUD.COM ")
        after = find_account(EMAIL, self.path)
        self.assertTrue(result["ok"])
        self.assertEqual(after["registration_profile"], PROFILE)
        self.assertTrue(after["registration_profile_required"])
        self.assertEqual(after["recovery_next_attempt_at"], 0)
        self.assertEqual(after["registration_state"], before["registration_state"])
        for key in ["password", "totp_secret", "access_token", "session_token", "account_id", "security_completion_error"]:
            self.assertEqual(after[key], before[key])
        self.assertTrue(recovery_view(after)["automatic_eligible"])
        self.automatic.wake.set.assert_called_once()
        self.start_mock.assert_not_called()
        serialized = json.dumps(result)
        for value in [PROFILE["name"], PROFILE["birthdate"], "fixture-password", "fixture-token", "fixture-session"]:
            self.assertNotIn(value, serialized)

    def test_unconfirmed_invalid_or_future_profiles_do_not_change_records(self):
        before = find_account(EMAIL, self.path)
        for fields in [{"confirmed": False}, {"birthdate": "2999-01-01"},
                       {"birthdate": "1990-02-31"}, {"name": "\nFixture"}, {"name": "   "}]:
            with self.subTest(fields=fields):
                with self.assertRaises(HTTPException) as raised:
                    self.save(**fields)
                self.assertEqual(raised.exception.status_code, 400)
                self.assertNotIn(PROFILE["name"], str(raised.exception.detail))
        self.assertEqual(find_account(EMAIL, self.path), before)
        self.automatic.wake.set.assert_not_called()

    def test_confirmation_is_strict_and_generated_source_is_forbidden(self):
        for fields in [{"confirmed": "true"}, {"confirmed": 1},
                       {"source": "generated_test"}, {"source": "random"}, {"test_confirmed": True}]:
            with self.subTest(fields=fields):
                with self.assertRaises(ValidationError):
                    app.ConfirmedProfilePayload(email=EMAIL, **{**PROFILE, **fields})

    def test_generated_test_profile_unblocks_and_wakes_existing_worker(self):
        result = self.save_test()
        after = find_account(EMAIL, self.path)
        self.assertTrue(result["ok"])
        self.assertEqual(after["registration_profile"], TEST_PROFILE)
        self.assertTrue(recovery_view(after)["automatic_eligible"])
        self.assertEqual(after["recovery_next_attempt_at"], 0)
        self.automatic.wake.set.assert_called_once()
        serialized = json.dumps(result)
        self.assertNotIn(TEST_PROFILE["name"], serialized)
        self.assertNotIn(TEST_PROFILE["birthdate"], serialized)

    def test_generated_test_profile_requires_strict_confirmation(self):
        before = find_account(EMAIL, self.path)
        with self.assertRaises(HTTPException) as raised:
            self.save_test(test_confirmed=False)
        self.assertEqual(raised.exception.status_code, 400)
        with self.assertRaises(ValidationError):
            app.GeneratedTestProfilePayload(email=EMAIL, name=TEST_PROFILE["name"],
                birthdate=TEST_PROFILE["birthdate"], test_confirmed="true")
        self.assertEqual(find_account(EMAIL, self.path), before)

    def test_batch_profile_save_covers_every_current_missing_account(self):
        second_email = "second-pending@icloud.com"
        account_store.upsert_account_record({
            **self.record, "email": second_email, "account_id": "fixture-second-id",
        }, self.path)
        account_store.upsert_account_record({
            **self.record, "email": "already-profiled@icloud.com", "account_id": "fixture-profiled-id",
            "registration_profile": TEST_PROFILE,
        }, self.path)
        targets = json.loads(app.api_account_profile_targets().body)
        self.assertEqual(targets["count"], 2)
        profiles = [
            {"key": item["key"], "name": f"Test Batch {index}", "birthdate": f"199{index}-01-01"}
            for index, item in enumerate(targets["items"])
        ]
        result = json.loads(app.api_account_test_profiles(app.GeneratedTestProfilesPayload(
            profiles=profiles, test_confirmed=True,
        )).body)
        self.assertEqual(result["updated"], 2)
        saved = {row["email"]: row for row in account_store.load_accounts(self.path)}
        for email in (EMAIL, second_email):
            self.assertTrue(recovery_view(saved[email])["automatic_eligible"])
            self.assertEqual(saved[email]["registration_profile"]["source"], "generated_test")
        self.assertEqual(saved["already-profiled@icloud.com"]["registration_profile"], TEST_PROFILE)
        self.automatic.wake.set.assert_called_once()

    def test_batch_profile_save_rejects_a_partial_target_list_without_changes(self):
        second_email = "second-pending@icloud.com"
        account_store.upsert_account_record({
            **self.record, "email": second_email, "account_id": "fixture-second-id",
        }, self.path)
        targets = json.loads(app.api_account_profile_targets().body)["items"]
        partial = [{"key": targets[0]["key"], "name": "Test Partial", "birthdate": "1990-01-01"}]
        with self.assertRaises(HTTPException) as raised:
            app.api_account_test_profiles(app.GeneratedTestProfilesPayload(
                profiles=partial, test_confirmed=True,
            ))
        self.assertEqual(raised.exception.status_code, 409)
        for row in account_store.load_accounts(self.path):
            self.assertNotIn("registration_profile", row)

    def test_busy_registration_and_same_active_account_are_protected(self):
        before = find_account(EMAIL, self.path)
        self.job.running = True
        self.job.tasks[1] = {"email": EMAIL, "status": "running"}
        with self.assertRaises(HTTPException) as raised:
            self.save()
        self.assertEqual(raised.exception.status_code, 409)
        self.job.running = False
        self.automatic.snapshot.return_value = {"active": True, "email": EMAIL.upper()}
        with self.assertRaises(HTTPException) as raised:
            self.save()
        self.assertEqual(raised.exception.status_code, 409)
        self.assertEqual(find_account(EMAIL, self.path), before)

    def test_unrelated_foreground_registration_does_not_block_profile_save(self):
        self.job.running = True
        self.job.tasks[1] = {"email": "another@icloud.com", "status": "running"}
        self.assertTrue(self.save()["ok"])
        self.assertEqual(find_account(EMAIL, self.path)["registration_profile"], PROFILE)

    def test_unknown_email_and_complete_account_cannot_be_recreated_or_overwritten(self):
        with self.assertRaises(HTTPException) as raised:
            self.save(email="foreign@icloud.com")
        self.assertEqual(raised.exception.status_code, 404)
        record = find_account(EMAIL, self.path)
        record.update(registration_state="complete", registration_profile_required=False)
        account_store.upsert_account_record(record, self.path)
        before = find_account(EMAIL, self.path)
        with self.assertRaises(HTTPException) as raised:
            self.save()
        self.assertEqual(raised.exception.status_code, 409)
        self.assertEqual(find_account(EMAIL, self.path), before)
        self.assertEqual(len(account_store.load_accounts(self.path)), 1)

    def test_other_active_account_does_not_block_save_or_clear_official_verification(self):
        record = find_account(EMAIL, self.path)
        record.update(registration_identity_required=True,
            security_completion_error="registration_identity_verification_required: fixture")
        account_store.upsert_account_record(record, self.path)
        self.automatic.snapshot.return_value = {"active": True, "email": "another@icloud.com"}
        result = self.save()
        after = find_account(EMAIL, self.path)
        self.assertTrue(after["registration_identity_required"])
        self.assertFalse(recovery_view(after)["identity_auto_retry"])
        self.assertEqual(
            recovery_view(after)["recovery_block_reason"],
            "identity_verification_required",
        )
        self.assertIn("直接安全移入邮箱回收站", result["message"])
        self.assertTrue(after["registration_profile_required"])
        self.start_mock.assert_not_called()

    def test_official_verification_cannot_be_requeued_to_background(self):
        record = find_account(EMAIL, self.path)
        record.update(
            registration_profile_required=False,
            registration_identity_required=True,
            identity_recovery_attempts=3,
            security_completion_error="registration_identity_verification_required: fixture",
            last_recovery_block_reason="identity_verification_required",
        )
        account_store.upsert_account_record(record, self.path)
        self.automatic.wake.reset_mock()

        with self.assertRaises(HTTPException) as raised:
            app.api_account_retry_auto_recovery(app.CredentialQuery(email=EMAIL))

        after = find_account(EMAIL, self.path)
        self.assertEqual(raised.exception.status_code, 409)
        self.assertTrue(after["registration_identity_required"])
        self.assertEqual(after["identity_recovery_attempts"], 3)
        self.assertEqual(after["last_recovery_block_reason"], "identity_verification_required")
        self.assertFalse(recovery_view(after)["identity_auto_retry"])
        self.automatic.wake.set.assert_not_called()
        self.start_mock.assert_not_called()

    def test_save_without_background_worker_preserves_record_for_later_start(self):
        with patch.object(app, "IDLE_RECOVERY", None):
            self.assertTrue(self.save()["ok"])
        self.assertEqual(find_account(EMAIL, self.path)["registration_profile"], PROFILE)
        self.assertNotEqual(find_account(EMAIL, self.path)["registration_state"], "complete")

    def test_account_list_exposes_only_profile_availability_flags(self):
        self.save()
        engine = {"ACCOUNTS_FILE": self.path, "GROUPS_FILE": "fixture-groups",
                  "list_groups": lambda *_: [], "load_account_public_views": account_store.load_account_public_views}
        with patch.object(app, "engine_or_none", return_value=engine):
            result = json.loads(app.api_accounts(page=1, page_size=25).body)["items"][0]
        self.assertTrue(result["registration_profile_required"])
        self.assertTrue(result["has_confirmed_registration_profile"])
        self.assertNotIn(PROFILE["name"], json.dumps(result))
        self.assertNotIn(PROFILE["birthdate"], json.dumps(result))


if __name__ == "__main__":
    unittest.main()
