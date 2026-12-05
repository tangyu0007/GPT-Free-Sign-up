import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
ENGINE = ROOT / "engine"
if str(ENGINE) not in sys.path:
    sys.path.insert(0, str(ENGINE))

from common import account_plan_jobs
from common.account_plan_jobs import AccountPlanJobs, detect_account_plan
from common.account_health import InvalidAccessTokenError


class AccountPlanJobsTests(unittest.TestCase):
    def test_renewal_context_reuses_effective_mailbox_index_across_workers(self):
        effective = {"mail": {"providers": [{"type": "icloud_api"}]}}
        loads = []

        def load():
            loads.append(1)
            return effective

        context = account_plan_jobs.AccountRenewalContext(load)
        with patch(
            "register.protocol._protocol_mailbox_provider_map",
            return_value={"account@example.com": "icloud_api"},
        ) as parser:
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(lambda _: context.resolve(), range(32)))
        self.assertEqual(len(loads), 1)
        parser.assert_called_once_with(effective["mail"])
        self.assertTrue(all(config is effective for config, _ in results))
        self.assertTrue(all(
            providers == {"account@example.com": "icloud_api"}
            for _, providers in results
        ))

    def test_password_relogin_gate_allows_twenty_parallel_logins(self):
        self.assertEqual(account_plan_jobs.PLAN_REAUTH_CONCURRENCY, 20)

    def test_password_relogin_wait_does_not_consume_runtime_deadline(self):
        record = {
            "email": "queued@example.com",
            "password": "fixture-password",
            "totp_secret": "FIXTURETOTP",
        }
        blocked_gate = threading.BoundedSemaphore(value=1)
        blocked_gate.acquire()
        stopped = threading.Event()
        errors = []

        with (
            patch.object(account_plan_jobs, "_PLAN_REAUTH_GATE", blocked_gate),
            patch("config_loader.load_config", return_value={}),
            patch("register.protocol._account_fingerprint", return_value={}),
            patch(
                "register.protocol_runtime.ProtocolRuntimeSettings.from_config",
            ) as runtime_factory,
        ):
            worker = threading.Thread(
                target=lambda: self._capture_error(
                    errors,
                    lambda: account_plan_jobs._credential_relogin(
                        record,
                        "",
                        stop_check=stopped.is_set,
                    ),
                ),
                daemon=True,
            )
            worker.start()
            time.sleep(0.35)
            self.assertTrue(worker.is_alive())
            runtime_factory.assert_not_called()
            stopped.set()
            worker.join(timeout=2)

        self.assertFalse(worker.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIn("套餐检测已停止", str(errors[0]))
        runtime_factory.assert_not_called()

    @staticmethod
    def _capture_error(target, action):
        try:
            action()
        except Exception as error:  # noqa: BLE001 - test helper
            target.append(error)

    def test_successful_plan_probe_clears_older_invalid_health(self):
        record = {
            "email": "plus@example.com",
            "access_token": "token",
            "health_status": "invalid",
            "health_error": "token invalidated (/backend-api/me)",
            "plan_type": "free",
        }
        with patch(
            "common.account_plan_jobs.check_trial_eligibility",
            return_value={
                "plan_type": "plus",
                "has_active_subscription": True,
                "is_deactivated": False,
                "checked_at": "2026-11-23T08:00:00Z",
            },
        ):
            result = detect_account_plan(record)
        self.assertEqual(result["plan_type"], "plus")
        self.assertTrue(result["subscription_is_active"])
        self.assertEqual(result["health_status"], "alive")
        self.assertEqual(result["status"], "正常")
        self.assertEqual(result["health_checked_at"], "2026-11-23T08:00:00Z")
        self.assertEqual(result["health_error"], "")
        self.assertGreaterEqual(result["plan_check_elapsed_seconds"], 0)

    def test_usage_failure_keeps_last_successful_quota_with_error(self):
        record = {
            "email": "plus@example.com",
            "access_token": "fixture-at",
            "plan_type": "plus",
            "codex_5h_remaining_percent": 64,
            "codex_7d_remaining_percent": 39,
            "codex_usage_checked_at": "2026-11-24T08:00:00Z",
        }
        with patch("common.account_plan_jobs.check_trial_eligibility", return_value={
            "plan_type": "plus",
            "has_active_subscription": True,
            "is_deactivated": False,
            "checked_at": "2026-11-25T08:00:00Z",
            "codex_usage_checked_at": "2026-11-25T08:00:00Z",
            "codex_usage_error": "额度接口 HTTP 503",
            "codex_5h_remaining_percent": None,
            "codex_7d_remaining_percent": None,
        }):
            result = detect_account_plan(record)
        self.assertEqual(result["codex_5h_remaining_percent"], 64)
        self.assertEqual(result["codex_7d_remaining_percent"], 39)
        self.assertEqual(result["codex_usage_checked_at"], "2026-11-24T08:00:00Z")
        self.assertEqual(result["codex_usage_error"], "额度接口 HTTP 503")

    def test_confirmed_free_plan_clears_stale_plus_quota(self):
        record = {
            "email": "free@example.com",
            "access_token": "fixture-at",
            "plan_type": "plus",
            "codex_5h_remaining_percent": 64,
            "codex_usage_checked_at": "2026-11-24T08:00:00Z",
        }
        with patch("common.account_plan_jobs.check_trial_eligibility", return_value={
            "plan_type": "free",
            "has_active_subscription": False,
            "is_deactivated": False,
            "checked_at": "2026-11-25T08:00:00Z",
        }):
            result = detect_account_plan(record)
        self.assertEqual(result["plan_type"], "free")
        self.assertIsNone(result["codex_5h_remaining_percent"])
        self.assertEqual(result["codex_usage_checked_at"], "")

    def test_plan_probe_skips_coupon_requests_and_reports_relogin_stage(self):
        record = {
            "email": "plus@example.com",
            "access_token": "revoked-at",
            "password": "fixture-password",
            "totp_secret": "FIXTURETOTP",
        }
        stages = []
        valid_result = {
            "plan_type": "plus",
            "has_active_subscription": True,
            "is_deactivated": False,
            "checked_at": "2026-11-23T08:00:00Z",
        }
        with (
            patch(
                "common.account_plan_jobs.check_trial_eligibility",
                side_effect=[InvalidAccessTokenError("token_invalidated"), valid_result],
            ) as query,
            patch("config_loader.load_config", return_value={}),
            patch("register.protocol._account_fingerprint", return_value={}),
            patch(
                "register.protocol.login_with_password_totp_one",
                return_value={"access_token": "fresh-at"},
            ),
        ):
            result = detect_account_plan(record, progress=stages.append)
        self.assertEqual(result["plan_type"], "plus")
        self.assertTrue(all(call.kwargs["probe_coupons"] is False for call in query.call_args_list))
        self.assertTrue(any("密码+2FA重新登录" in stage for stage in stages))

    def test_plan_probe_can_recover_an_account_with_no_saved_at(self):
        record = {
            "email": "renew@example.com",
            "password": "fixture-password",
            "totp_secret": "FIXTURETOTP",
        }
        def query(current, **_kwargs):
            if not current.get("access_token"):
                raise InvalidAccessTokenError("missing access_token")
            return {
                "plan_type": "plus", "has_active_subscription": True,
                "is_deactivated": False, "checked_at": "2026-11-23T08:00:00Z",
            }

        with patch(
            "common.account_plan_jobs.check_trial_eligibility", side_effect=query,
        ), patch(
            "common.account_plan_jobs._credential_relogin",
            return_value={**record, "access_token": "fresh-at"},
        ) as relogin:
            result = detect_account_plan(record)
        relogin.assert_called_once()
        self.assertEqual(result["access_token"], "fresh-at")
        self.assertEqual(result["plan_type"], "plus")

    def test_plan_probe_preserves_authoritative_deactivated_state(self):
        record = {
            "email": "closed@example.com",
            "access_token": "token",
            "health_status": "alive",
            "plan_type": "plus",
        }
        with patch(
            "common.account_plan_jobs.check_trial_eligibility",
            return_value={
                "plan_type": "plus",
                "has_active_subscription": True,
                "is_deactivated": True,
                "checked_at": "2026-11-23T08:10:00Z",
            },
        ):
            result = detect_account_plan(record)
        self.assertEqual(result["health_status"], "invalid")
        self.assertEqual(result["status"], "已封号")
        self.assertEqual(result["reauth_blocked_reason"], "account_deactivated")
        self.assertIn("account_deactivated", result["health_error"])

    def test_revoked_at_uses_password_totp_after_stale_session_refresh(self):
        record = {
            "email": "plus@example.com",
            "access_token": "revoked-at",
            "session_token": "stale-session",
            "password": "fixture-password",
            "totp_secret": "FIXTURETOTP",
            "device_id": "stable-device",
            "plan_type": "free",
        }
        valid_result = {
            "plan_type": "plus",
            "has_active_subscription": True,
            "is_deactivated": False,
            "checked_at": "2026-11-23T08:00:00Z",
        }
        with (
            patch(
                "common.account_plan_jobs.check_trial_eligibility",
                side_effect=[
                    InvalidAccessTokenError("token_invalidated"),
                    valid_result,
                ],
            ) as query,
            patch(
                "common.account_plan_jobs.refresh_chatgpt_session_tokens",
                side_effect=InvalidAccessTokenError("session expired"),
            ) as refresh,
            patch(
                "register.protocol._account_fingerprint",
                return_value={"impersonate": "firefox147"},
            ),
            patch(
                "config_loader.load_config",
                return_value={
                    "mail": {
                        "providers": [{
                            "type": "icloud_api",
                            "mailboxes": "plus@example.com----https://mail.test/inbox",
                        }],
                    },
                    "proxy": {"enabled": True, "url": "http://proxy.test"},
                    "registration": {"protocol_login_otp_timeout": 77},
                },
            ),
            patch(
                "register.protocol.login_with_password_totp_one",
                return_value={"access_token": "fresh-at", "plan_type": "plus"},
            ) as login,
        ):
            result = detect_account_plan(record)

        self.assertEqual(result["plan_type"], "plus")
        self.assertEqual(query.call_count, 2)
        refresh.assert_called_once()
        self.assertEqual(login.call_count, 1)
        self.assertEqual(login.call_args.kwargs["device_id"], "stable-device")
        self.assertTrue(login.call_args.kwargs["require_password_method"])
        self.assertEqual(login.call_args.kwargs["provider_type"], "icloud_api")
        self.assertEqual(login.call_args.kwargs["mail_config"]["wait_timeout"], 77)
        self.assertEqual(login.call_args.kwargs["proxy_config"]["url"], "http://proxy.test")
        self.assertTrue(callable(login.call_args.kwargs["error_sink"]))
        self.assertTrue(login.call_args.kwargs["allow_quarantined_mailbox"])
        self.assertEqual(result["fingerprint"], {"impersonate": "firefox147"})

    def test_revoked_at_uses_session_refresh_without_password_login(self):
        record = {
            "email": "plus@example.com", "access_token": "revoked-at",
            "session_token": "saved-session", "password": "saved-password",
            "totp_secret": "SAVEDTOTP", "plan_type": "free",
        }
        with (
            patch("common.account_plan_jobs.check_trial_eligibility", side_effect=[
                InvalidAccessTokenError("token_invalidated"),
                {"plan_type": "plus", "has_active_subscription": True,
                 "is_deactivated": False, "checked_at": "2026-11-23T08:00:00Z"},
            ]) as query,
            patch("common.account_plan_jobs.refresh_chatgpt_session_tokens", return_value={
                **record, "access_token": "renewed-at",
            }) as refresh,
            patch("common.account_plan_jobs._credential_relogin") as login,
        ):
            result = detect_account_plan(record)
        self.assertEqual(result["access_token"], "renewed-at")
        self.assertEqual(query.call_count, 2)
        refresh.assert_called_once()
        login.assert_not_called()

    def test_password_relogin_surfaces_mailbox_verification_error(self):
        record = {
            "email": "plus@example.com",
            "access_token": "revoked-at",
            "password": "fixture-password",
            "totp_secret": "FIXTURETOTP",
        }

        def rejected(*_args, **kwargs):
            kwargs["error_sink"]("邮箱验证码读取超时")
            return None

        with (
            patch(
                "common.account_plan_jobs.check_trial_eligibility",
                side_effect=InvalidAccessTokenError("token_invalidated"),
            ),
            patch("config_loader.load_config", return_value={}),
            patch("register.protocol._account_fingerprint", return_value={}),
            patch("register.protocol.login_with_password_totp_one", side_effect=rejected),
        ):
            with self.assertRaisesRegex(
                InvalidAccessTokenError,
                "邮箱验证码读取超时",
            ):
                detect_account_plan(record)

    def test_missing_icloud_pickup_credential_does_not_block_password_totp_login(self):
        record = {
            "email": "missing@icloud.com",
            "access_token": "revoked-at",
            "password": "fixture-password",
            "totp_secret": "FIXTURETOTP",
            "provider_type": "icloud_api",
        }
        valid_result = {
            "plan_type": "plus",
            "has_active_subscription": True,
            "is_deactivated": False,
            "checked_at": "2026-11-23T08:00:00Z",
        }
        with (
            patch(
                "common.account_plan_jobs.check_trial_eligibility",
                side_effect=[InvalidAccessTokenError("token_invalidated"), valid_result],
            ),
            patch("config_loader.load_config", return_value={"mail": {"providers": []}}),
            patch("register.protocol._account_fingerprint", return_value={}),
            patch(
                "register.protocol.login_with_password_totp_one",
                return_value={"access_token": "fresh-at"},
            ) as login,
        ):
            result = detect_account_plan(record)
        self.assertEqual(result["plan_type"], "plus")
        self.assertEqual(login.call_args.kwargs["provider_type"], "auto")

    def test_revoked_at_reports_renewal_methods_in_chinese(self):
        record = {
            "email": "free@example.com",
            "access_token": "revoked-at",
            "session_token": "stale-session",
        }
        with (
            patch(
                "common.account_plan_jobs.check_trial_eligibility",
                side_effect=InvalidAccessTokenError("token_invalidated"),
            ),
            patch(
                "common.account_plan_jobs.refresh_chatgpt_session_tokens",
                side_effect=InvalidAccessTokenError("session_invalid"),
            ),
        ):
            with self.assertRaisesRegex(
                InvalidAccessTokenError,
                "AT 已失效；已尝试会话刷新",
            ):
                detect_account_plan(record)

    def test_job_persists_batched_plan_results(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "accounts.sqlite3"
            jobs = AccountPlanJobs(path=path)
            records = {
                "email:plus@example.com": {"email": "plus@example.com", "plan_type": "free"},
                "email:free@example.com": {"email": "free@example.com", "plan_type": "free"},
            }
            saved = []

            def detect(record, **_kwargs):
                return {**record, "plan_type": "plus" if record["email"].startswith("plus") else "free"}

            with patch("common.account_plan_jobs.load_account_records_by_keys", side_effect=lambda keys, _path: {key: records[key] for key in keys if key in records}), patch(
                "common.account_plan_jobs.detect_account_plan", side_effect=detect,
            ), patch(
                "common.account_plan_jobs.upsert_account_records", side_effect=lambda rows, _path, include_records=False: saved.extend(list(rows)),
            ):
                job = jobs.start([
                    {"key": "email:plus@example.com", "email": "plus@example.com"},
                    {"key": "email:free@example.com", "email": "free@example.com"},
                ], concurrency=200)
                deadline = time.time() + 5
                while time.time() < deadline:
                    current = jobs.active()
                    if current and current["status"] == "completed":
                        break
                    time.sleep(0.01)
                current = jobs.active()
            self.assertEqual(current["plus"], 1)
            self.assertEqual(current["free"], 1)
            self.assertEqual(current["done"], 2)
            self.assertEqual(len(saved), 2)
            self.assertEqual(job["concurrency"], 200)

    def test_plan_job_reads_large_selection_in_batches(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "accounts.sqlite3"
            jobs = AccountPlanJobs(path=path)
            candidates = [
                {"key": f"email:plan-{index}@example.com", "email": f"plan-{index}@example.com"}
                for index in range(501)
            ]
            batch_sizes = []

            def load(keys, _path):
                batch = tuple(keys)
                batch_sizes.append(len(batch))
                return {key: {"email": key.removeprefix("email:")} for key in batch}

            with (
                patch("common.account_plan_jobs.load_account_records_by_keys", side_effect=load) as loader,
                patch(
                    "common.account_plan_jobs.detect_account_plan",
                    side_effect=lambda record, **_kwargs: {**record, "plan_type": "free"},
                ),
                patch("common.account_plan_jobs.upsert_account_records") as writer,
            ):
                jobs.start(candidates, concurrency=4)
                deadline = time.monotonic() + 5
                while jobs.active()["status"] != "completed" and time.monotonic() < deadline:
                    time.sleep(0.01)
                result = jobs.active()

            self.assertEqual(result["status"], "completed")
            self.assertEqual(result["done"], 501)
            self.assertEqual(loader.call_count, 2)
            self.assertEqual(batch_sizes, [500, 1])
            self.assertEqual(writer.call_count, 21)
            self.assertTrue(all(len(call.args[0]) <= 25 for call in writer.call_args_list))

    def test_plan_progress_advances_before_final_write_batch(self):
        with tempfile.TemporaryDirectory() as folder:
            jobs = AccountPlanJobs(path=Path(folder) / "accounts.sqlite3")
            slow_started = threading.Event()
            release_slow = threading.Event()

            def detect(record, **_kwargs):
                if record["email"] == "slow@example.com":
                    slow_started.set()
                    release_slow.wait(timeout=3)
                return {**record, "plan_type": "free"}

            with (
                patch(
                    "common.account_plan_jobs.load_account_records_by_keys",
                    side_effect=lambda keys, _path: {
                        key: {"email": key.removeprefix("email:")} for key in keys
                    },
                ),
                patch("common.account_plan_jobs.detect_account_plan", side_effect=detect),
                patch("common.account_plan_jobs.upsert_account_records") as writer,
            ):
                jobs.start([
                    {"key": "email:slow@example.com", "email": "slow@example.com"},
                    {"key": "email:fast@example.com", "email": "fast@example.com"},
                ], concurrency=2)
                self.assertTrue(slow_started.wait(timeout=2))
                deadline = time.monotonic() + 2
                while jobs.active()["processed"] < 1 and time.monotonic() < deadline:
                    time.sleep(0.01)
                interim = jobs.active()
                self.assertEqual(interim["done"], 1)
                writer.assert_not_called()
                release_slow.set()
                deadline = time.monotonic() + 3
                while jobs.active()["status"] != "completed" and time.monotonic() < deadline:
                    time.sleep(0.01)
                final = jobs.active()

            self.assertEqual(final["done"], 2)
            self.assertEqual(writer.call_count, 1)

    def test_job_persists_failed_plan_probe_without_erasing_last_plus_state(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "accounts.sqlite3"
            jobs = AccountPlanJobs(path=path)
            record = {
                "email": "failed-plus@example.com",
                "plan_type": "plus",
                "health_status": "alive",
            }
            saved = []
            with (
                patch(
                    "common.account_plan_jobs.load_account_records_by_keys",
                    return_value={"email:failed-plus@example.com": record},
                ),
                patch(
                    "common.account_plan_jobs.detect_account_plan",
                    side_effect=RuntimeError("token_invalidated: accounts/check HTTP 401"),
                ),
                patch(
                    "common.account_plan_jobs.upsert_account_records",
                    side_effect=lambda rows, _path, include_records=False: saved.extend(list(rows)),
                ),
            ):
                jobs.start([{
                    "key": "email:failed-plus@example.com",
                    "email": "failed-plus@example.com",
                }], concurrency=1)
                deadline = time.time() + 5
                while time.time() < deadline:
                    current = jobs.active()
                    if current and current["status"] == "completed":
                        break
                    time.sleep(0.01)
            self.assertEqual(current["failed"], 1)
            self.assertEqual(len(saved), 1)
            self.assertEqual(saved[0]["plan_type"], "plus")
            self.assertEqual(saved[0]["health_status"], "alive")
            self.assertIn("HTTP 401", saved[0]["plan_check_error"])
            self.assertTrue(saved[0]["plan_checked_at"])

    def test_job_passes_panel_effective_config_to_relogin_path(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "accounts.sqlite3"
            effective = {"mail": {"providers": [{"type": "icloud_api"}]}}
            jobs = AccountPlanJobs(path=path, config_loader=lambda: effective)
            seen = []
            with (
                patch(
                    "common.account_plan_jobs.load_account_records_by_keys",
                    return_value={"email:one@example.com": {"email": "one@example.com"}},
                ),
                patch(
                    "common.account_plan_jobs.detect_account_plan",
                    side_effect=lambda record, **kwargs: seen.append(
                        kwargs["renewal_context"].resolve()[0]
                    ) or {**record, "plan_type": "free"},
                ),
                patch("common.account_plan_jobs.upsert_account_records"),
            ):
                jobs.start([{"key": "email:one@example.com", "email": "one@example.com"}])
                deadline = time.time() + 5
                while time.time() < deadline:
                    current = jobs.active()
                    if current and current["status"] == "completed":
                        break
                    time.sleep(0.01)
            self.assertEqual(seen, [effective])


if __name__ == "__main__":
    unittest.main()
