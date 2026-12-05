from __future__ import annotations

import json
import threading
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException

import app


class SmsBatchTests(unittest.TestCase):
    def tearDown(self) -> None:
        with app._SMS_BATCH_LOCK:
            app._SMS_BATCH_JOBS.clear()
            app._SMS_BATCH_STOPS.clear()
            app._SMS_BATCH_THREADS.clear()
            app._SMS_BATCH_LOGS.clear()
            app._SMS_BATCH_LOG_SEQUENCES.clear()

    def test_parser_validates_complete_rows_and_deduplicates_email(self):
        rows = app._parse_sms_batch_entries(
            "One@example.com----password-one----JBSWY3DPEHPK3PXP\n"
            "one@example.com----another-password----JBSWY3DPEHPK3PXP\n"
            "two@example.com----password-two----otpauth://totp/Test?secret=JBSWY3DPEHPK3PXP"
        )
        self.assertEqual([row["email"] for row in rows], ["one@example.com", "two@example.com"])
        self.assertEqual(rows[1]["totp_secret"], "JBSWY3DPEHPK3PXP")

        for invalid in (
            "missing@example.com----only-password",
            "bad-address----password----JBSWY3DPEHPK3PXP",
            "missing-password@example.com--------JBSWY3DPEHPK3PXP",
            "bad-totp@example.com----password----not-a-secret",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(HTTPException):
                app._parse_sms_batch_entries(invalid)

    def test_public_job_never_contains_password_or_totp(self):
        password = "private-password-value"
        totp_secret = "JBSWY3DPEHPK3PXP"
        body = app.SmsBatchStartPayload(
            entries_text=f"safe@example.com----{password}----{totp_secret}",
        )
        with patch.object(
            app,
            "load_hero_sms_config",
            return_value={"enabled": True, "api_key": "provider-secret"},
        ), patch.object(app.threading.Thread, "start", return_value=None):
            response = app.api_sms_batch_start(body)

        payload_text = response.body.decode("utf-8")
        payload = json.loads(payload_text)
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["job"]["items"][0]["email"], "safe@example.com")
        self.assertNotIn(password, payload_text)
        self.assertNotIn(totp_secret, payload_text)
        self.assertNotIn("provider-secret", payload_text)

        job_id = payload["job"]["job_id"]
        app._sms_batch_update(
            job_id,
            0,
            status="failed",
            error=f"password={password} totp={totp_secret} phone=8613812345678 code=123456",
        )
        snapshot = app._sms_batch_snapshot(job_id)
        snapshot_text = json.dumps(snapshot, ensure_ascii=False)
        self.assertNotIn(password, snapshot_text)
        self.assertNotIn(totp_secret, snapshot_text)
        self.assertNotIn("8613812345678", snapshot_text)
        self.assertNotIn("123456", snapshot_text)
        self.assertIn("server_now_epoch", snapshot)

        boundary_password = "Z" * 80
        boundary_text = app._sms_batch_safe_text(
            "A" * 480 + boundary_password + " trailing",
            boundary_password,
        )
        self.assertNotIn("Z" * 10, boundary_text)
        self.assertEqual(
            app._sms_batch_safe_text(
                "Failed to perform, curl: (28) Operation timed out after "
                "30002 milliseconds with 0 bytes received"
            ),
            "代理线路连接 OpenAI 超时（30 秒未收到响应）",
        )

    def test_start_requires_enabled_provider_and_stop_is_idempotent(self):
        body = app.SmsBatchStartPayload(
            entries_text="safe@example.com----password----JBSWY3DPEHPK3PXP",
        )
        with patch.object(
            app.TRAFFIC_BREAKER, "is_tripped", return_value=True,
        ), patch.object(
            app.TRAFFIC_BREAKER,
            "snapshot",
            return_value={"reason": "代理流量不足，已停止新任务"},
        ), self.assertRaises(HTTPException) as traffic_blocked:
            app.api_sms_batch_start(body)
        self.assertEqual(traffic_blocked.exception.status_code, 409)

        with patch.object(
            app,
            "load_hero_sms_config",
            return_value={"enabled": False, "api_key": ""},
        ), self.assertRaises(HTTPException) as raised:
            app.api_sms_batch_start(body)
        self.assertEqual(raised.exception.status_code, 409)

        with patch.object(
            app,
            "load_hero_sms_config",
            return_value={"enabled": True, "api_key": "provider-secret"},
        ), patch.object(app.threading.Thread, "start", return_value=None):
            payload = json.loads(app.api_sms_batch_start(body).body)
        job_id = payload["job"]["job_id"]
        stopped = json.loads(app.api_sms_batch_stop(job_id).body)
        self.assertTrue(stopped["ok"])
        self.assertEqual(stopped["job"]["status"], "stopping")
        stopped_again = json.loads(app.api_sms_batch_stop(job_id).body)
        self.assertEqual(stopped_again["job"]["status"], "stopping")

    def test_shared_phone_mode_requires_exactly_two_accounts_and_forces_two_workers(self):
        one = app.SmsBatchStartPayload(
            entries_text="one@example.com----password----JBSWY3DPEHPK3PXP",
            mode="shared_phone_test",
        )
        with self.assertRaises(HTTPException) as raised:
            app.api_sms_batch_start(one)
        self.assertEqual(raised.exception.status_code, 422)

        two = app.SmsBatchStartPayload(
            entries_text=(
                "one@example.com----password-one----JBSWY3DPEHPK3PXP\n"
                "two@example.com----password-two----JBSWY3DPEHPK3PXP"
            ),
            concurrency=20,
            mode="shared_phone_test",
        )
        with patch.object(
            app.TRAFFIC_BREAKER, "is_tripped", return_value=False,
        ), patch.object(
            app,
            "load_hero_sms_config",
            return_value={"enabled": True, "api_key": "provider-secret"},
        ), patch.object(app.threading.Thread, "start", return_value=None):
            payload = json.loads(app.api_sms_batch_start(two).body)
        self.assertEqual(payload["job"]["mode"], "shared_phone_test")
        self.assertEqual(payload["job"]["concurrency"], 2)
        self.assertEqual(payload["job"]["activations"], [])

    def test_incremental_sms_logs_are_bounded_and_redacted(self):
        job_id = "log-job"
        with app._SMS_BATCH_LOCK:
            app._SMS_BATCH_JOBS[job_id] = {"job_id": job_id, "status": "running", "items": []}
            app._SMS_BATCH_LOGS[job_id] = app.deque(maxlen=app._SMS_BATCH_LOG_LIMIT)
            app._SMS_BATCH_LOG_SEQUENCES[job_id] = 0
        password = "private-password"
        for index in range(app._SMS_BATCH_LOG_LIMIT + 5):
            app._sms_batch_log(
                job_id,
                email="safe@example.com",
                stage="OpenAI 返回",
                message=f"row-{index} password={password}",
                response=(
                    "Authorization=Bearer provider-token phone=8613812345678 code=123456"
                ),
                secrets_to_hide=(password,),
            )
        rows, latest, has_more = app._sms_batch_logs_snapshot(job_id, after=0, limit=500)
        text = json.dumps(rows, ensure_ascii=False)
        self.assertEqual(len(rows), app._SMS_BATCH_LOG_LIMIT)
        self.assertEqual(latest, app._SMS_BATCH_LOG_LIMIT + 5)
        self.assertFalse(has_more)
        self.assertNotIn(password, text)
        self.assertNotIn("provider-token", text)
        self.assertNotIn("8613812345678", text)
        self.assertNotIn("123456", text)

    def test_worker_setup_failure_finishes_job_without_leaking_credentials(self):
        password = "setup-failure-password"
        totp_secret = "JBSWY3DPEHPK3PXP"
        body = app.SmsBatchStartPayload(
            entries_text=f"safe@example.com----{password}----{totp_secret}",
        )
        with patch.object(
            app,
            "load_hero_sms_config",
            return_value={"enabled": True, "api_key": "provider-secret"},
        ), patch.object(app.threading.Thread, "start", return_value=None):
            payload = json.loads(app.api_sms_batch_start(body).body)
        job_id = payload["job"]["job_id"]
        entries = app._parse_sms_batch_entries(body.entries_text)
        with patch.object(
            app,
            "_run_sms_batch_job_inner",
            side_effect=RuntimeError(f"initialization failed password={password} token={totp_secret}"),
        ):
            app._run_sms_batch_job(job_id, entries, 10)
        snapshot_text = json.dumps(app._sms_batch_snapshot(job_id), ensure_ascii=False)
        snapshot = json.loads(snapshot_text)
        self.assertEqual(snapshot["status"], "done")
        self.assertEqual(snapshot["failed"], 1)
        self.assertNotIn(password, snapshot_text)
        self.assertNotIn(totp_secret, snapshot_text)

    def test_success_history_groups_country_and_actual_price_without_credentials(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            app, "HERO_SMS_SUCCESS_STORE", Path(temporary) / "success.json",
        ):
            app.record_hero_sms_success("one@example.com", {
                "activation_id": "activation-1", "country": "4",
                "country_name": "菲律宾", "price": 0.08,
                "currency": "USD", "service": "dr",
                "phone_number": "+639123456789",
                "verified_at": "2026-11-23T12:00:00+00:00",
            })
            # Replayed completion events are de-duplicated by activation id.
            app.record_hero_sms_success("one@example.com", {
                "activation_id": "activation-1", "country": "4",
                "country_name": "菲律宾", "price": 0.08,
                "currency": "USD", "service": "dr",
                "phone_number": "+639123456789",
                "verified_at": "2026-11-23T12:00:00+00:00",
            })
            app.record_hero_sms_success("two@example.com", {
                "activation_id": "activation-2", "country": "52",
                "country_name": "泰国", "price": 0.03,
                "currency": "USD", "service": "dr",
                "phone_number": "+66123456789",
                "verified_at": "2026-11-23T12:01:00+00:00",
            })
            # One shared activation may legitimately verify two accounts.
            app.record_hero_sms_success("shared@example.com", {
                "activation_id": "activation-1", "country": "4",
                "country_name": "菲律宾", "price": 0.08,
                "currency": "USD", "service": "dr",
                "phone_number": "+639123456789",
                "verified_at": "2026-11-23T12:02:00+00:00",
            })
            stats = app.hero_sms_success_stats()
        self.assertEqual(stats["total_success"], 3)
        self.assertEqual({item["country"] for item in stats["items"]}, {"4", "52"})
        self.assertEqual(sum(item["success_count"] for item in stats["items"]), 3)
        self.assertEqual(
            next(item["price"] for item in stats["items"] if item["country"] == "52"),
            0.03,
        )
        self.assertEqual(
            [record["email"] for record in stats["records"]],
            ["shared@example.com", "two@example.com", "one@example.com"],
        )
        self.assertEqual(
            [record["phone_number"] for record in stats["records"]],
            ["+639123456789", "+66123456789", "+639123456789"],
        )

    def test_active_sms_blocks_memory_release_and_shutdown_join_is_bounded(self):
        job_id = "active-job"
        stop_event = threading.Event()
        worker = threading.Thread(target=stop_event.wait, daemon=True)
        with app._SMS_BATCH_LOCK:
            app._SMS_BATCH_JOBS[job_id] = {
                "job_id": job_id,
                "status": "running",
                "items": [],
            }
            app._SMS_BATCH_STOPS[job_id] = stop_event
            app._SMS_BATCH_THREADS[job_id] = worker
        worker.start()
        self.assertTrue(app._runtime_memory_busy())
        stop_event.set()
        self.assertIn(app._join_sms_batch_threads(1.0), {0, 1})
        self.assertFalse(worker.is_alive())

    def test_worker_requires_password_silences_logs_and_writes_only_fresh_delta(self):
        from common import account_store
        from register import protocol

        job_id = "worker-job"
        entry = {
            "email": "safe@example.com",
            "password": "password-value",
            "totp_secret": "JBSWY3DPEHPK3PXP",
        }
        with app._SMS_BATCH_LOCK:
            app._SMS_BATCH_JOBS[job_id] = {
                "job_id": job_id,
                "status": "running",
                "items": [{
                    "email": entry["email"], "status": "queued",
                    "phone_status": "", "stage": "等待处理",
                    "result": "", "error": "",
                }],
            }
            app._SMS_BATCH_STOPS[job_id] = threading.Event()

        original = {
            "email": entry["email"],
            "registered_at": "2026-01-01T00:00:00Z",
            "offer_status": "old-offer",
        }
        latest = {
            **original,
            "offer_status": "concurrent-new-offer",
            "health_status": "valid",
        }
        login_kwargs = {}

        def login(_index, **kwargs):
            login_kwargs.update(kwargs)
            return {
                "access_token": "new-at",
                "phone_verification_status": "not_confirmed",
                "phone_verified": False,
            }

        with patch.object(
            app, "engine", return_value={"ACCOUNTS_FILE": Path("unused.sqlite3")},
        ), patch.object(
            app,
            "effective_config",
            return_value={"proxy": {"enabled": False}, "registration": {}},
        ), patch.object(
            app,
            "load_hero_sms_config",
            return_value={"enabled": True, "api_key": "provider-key"},
        ), patch.object(
            account_store,
            "find_account_record",
            side_effect=[original, latest],
        ), patch.object(
            account_store, "upsert_account_record", return_value={},
        ) as upsert, patch.object(
            protocol, "_account_fingerprint", return_value={},
        ), patch.object(
            protocol, "login_with_password_totp_one", side_effect=login,
        ):
            app._run_sms_batch_job_inner(job_id, [entry], 1)

        self.assertTrue(login_kwargs["require_password_method"])
        self.assertTrue(login_kwargs["silent_log"])
        delta = upsert.call_args.args[0]
        self.assertEqual(delta["registered_at"], original["registered_at"])
        self.assertNotIn("offer_status", delta)
        self.assertNotIn("health_status", delta)
        self.assertEqual(delta["access_token"], "new-at")
        self.assertEqual(delta["phone_verification_status"], "not_confirmed")
        item = app._sms_batch_snapshot(job_id)["items"][0]
        self.assertEqual(item["status"], "success")
        self.assertEqual(item["result"], "登录正常，未触发接码")

    def test_worker_rotates_proxy_after_transport_timeout_and_reuses_fingerprint(self):
        from common import account_store
        from register import protocol

        job_id = "transport-retry-job"
        entry = {
            "email": "safe@example.com",
            "password": "password-value",
            "totp_secret": "JBSWY3DPEHPK3PXP",
        }
        with app._SMS_BATCH_LOCK:
            app._SMS_BATCH_JOBS[job_id] = {
                "job_id": job_id,
                "status": "running",
                "items": [{
                    "email": entry["email"], "status": "queued",
                    "phone_status": "", "stage": "等待处理",
                    "result": "", "error": "",
                }],
            }
            app._SMS_BATCH_STOPS[job_id] = threading.Event()

        original = {
            "email": entry["email"],
            "device_id": "device-stable",
            "registered_at": "2026-01-01T00:00:00Z",
        }
        attempts = []

        def login(_index, **kwargs):
            attempts.append(kwargs)
            if len(attempts) == 1:
                kwargs["error_sink"](
                    "Failed to perform, curl: (28) Operation timed out after "
                    "30002 milliseconds with 0 bytes received"
                )
                return None
            return {
                "access_token": "new-at",
                "phone_verification_status": "not_required",
                "phone_verified": False,
            }

        with patch.object(
            app, "engine", return_value={"ACCOUNTS_FILE": Path("unused.sqlite3")},
        ), patch.object(
            app,
            "effective_config",
            return_value={
                "proxy": {"enabled": True},
                "registration": {"protocol_login_retries": 1},
            },
        ), patch.object(
            app,
            "load_hero_sms_config",
            return_value={"enabled": True, "api_key": "provider-key"},
        ), patch(
            "proxy_util.resolve_proxy_pool",
            return_value=["socks5://proxy-one", "socks5://proxy-two"],
        ), patch.object(
            account_store,
            "find_account_record",
            side_effect=[original, original],
        ), patch.object(
            account_store, "upsert_account_record", return_value={},
        ), patch.object(
            protocol, "_account_fingerprint", return_value={"profile_id": "stable"},
        ), patch.object(
            protocol, "login_with_password_totp_one", side_effect=login,
        ):
            app._run_sms_batch_job_inner(job_id, [entry], 1)

        self.assertEqual(len(attempts), 2)
        self.assertEqual(attempts[0]["proxy"], "socks5://proxy-one")
        self.assertEqual(attempts[1]["proxy"], "socks5://proxy-two")
        self.assertIs(attempts[0]["fingerprint"], attempts[1]["fingerprint"])
        self.assertEqual(attempts[0]["device_id"], "device-stable")
        self.assertEqual(app._sms_batch_snapshot(job_id)["success"], 1)


if __name__ == "__main__":
    unittest.main()
