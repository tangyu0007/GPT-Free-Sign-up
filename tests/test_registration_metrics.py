"""Measured counters and persistence without external network traffic."""
from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from threading import Thread
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
from common import account_store
from common.registration_traffic import TRAFFIC_SINK, RegistrationMetrics, instrument_proxy_session, public_registration_metrics
from register import protocol


class FixtureSession:
    def __init__(self, response=None, error=None):
        self.response = response
        self.error = error

    def request(self, *_args, **_kwargs):
        if self.error:
            raise self.error
        return self.response


class RegistrationMetricsTests(unittest.TestCase):
    def average_records(self):
        def record(elapsed, size, complete=True, state="complete"):
            return {"registration_state": state, "registration_metrics": {"elapsed_seconds": elapsed, "total_bytes": size, "complete": complete}}
        return [record(10, 1024), record(30, 3072), record(50, 9999, False), record(900, 99999, True, "security_pending"), {}]

    def test_average_uses_recorded_successes_and_only_complete_traffic(self):
        with patch.object(account_store, "_ensure_sqlite", return_value=None), patch.object(account_store, "load_accounts", return_value=self.average_records()):
            result = account_store.registration_metric_summary(Path("fixture.json"))
        self.assertEqual(result, {"average_elapsed_seconds": 30.0, "duration_samples": 3, "average_traffic_bytes": 2048.0, "traffic_samples": 2})

    def test_sqlite_average_matches_json_without_accessing_private_payloads(self):
        connection = sqlite3.connect(":memory:")
        connection.execute("CREATE TABLE accounts (public_payload TEXT)")
        for record in self.average_records():
            connection.execute("INSERT INTO accounts VALUES (?)", (json.dumps(record),))
        with patch.object(account_store, "_ensure_sqlite", return_value=(Path("fixture.sqlite3"), connection)):
            result = account_store.registration_metric_summary()
        self.assertEqual(result["duration_samples"], 3)
        self.assertEqual(result["average_elapsed_seconds"], 30.0)
        self.assertEqual(result["traffic_samples"], 2)
        self.assertEqual(result["average_traffic_bytes"], 2048.0)

    def test_empty_average_is_unknown_and_measured_zero_is_a_valid_sample(self):
        with patch.object(account_store, "_ensure_sqlite", return_value=None), patch.object(account_store, "load_accounts", return_value=[]):
            empty = account_store.registration_metric_summary(Path("fixture.json"))
        self.assertIsNone(empty["average_elapsed_seconds"])
        self.assertIsNone(empty["average_traffic_bytes"])
        self.assertEqual(empty["duration_samples"], 0)
        self.assertEqual(empty["traffic_samples"], 0)
        with patch.object(account_store, "_ensure_sqlite", return_value=None), patch.object(account_store, "load_accounts", return_value=[{"registration_metrics": {"elapsed_seconds": 0, "total_bytes": 0, "complete": True}}]):
            result = account_store.registration_metric_summary(Path("fixture.json"))
        self.assertEqual(result["average_elapsed_seconds"], 0)
        self.assertEqual(result["average_traffic_bytes"], 0)
        self.assertEqual(result["duration_samples"], 1)
        self.assertEqual(result["traffic_samples"], 1)

    def test_curl_transfer_reports_actual_loopback_upload_and_download_bytes(self):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                self.send_response(200)
                self.send_header("Content-Length", "5")
                self.end_headers()
                self.wfile.write(b"hello" if body == b"abc" else b"error")
            def log_message(self, *_args):
                pass
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        metrics = RegistrationMetrics()
        token = TRAFFIC_SINK.set(metrics)
        try:
            from curl_cffi import requests
            with requests.Session(trust_env=False) as session:
                instrument_proxy_session(session, "")
                result = session.post(f"http://127.0.0.1:{server.server_port}/", data=b"abc", timeout=5)
                self.assertEqual(result.content, b"hello")
        finally:
            TRAFFIC_SINK.reset(token)
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
        result = metrics.snapshot()
        self.assertEqual(result["upload_bytes"], 3)
        self.assertEqual(result["download_bytes"], 5)
        self.assertEqual(result["total_bytes"], 8)
        self.assertTrue(result["complete"])

    def request(self, metrics, upload=100, download=200):
        token = TRAFFIC_SINK.set(metrics)
        try:
            session = FixtureSession(SimpleNamespace(upload_size=upload, download_size=download))
            instrument_proxy_session(session, "")
            instrument_proxy_session(session, "")
            return session.request("GET", "https://fixture.example.invalid/private?credential=never-recorded")
        finally:
            TRAFFIC_SINK.reset(token)

    def test_direct_request_is_measured_once_without_changing_response(self):
        metrics = RegistrationMetrics()
        response = self.request(metrics)
        result = metrics.snapshot()
        self.assertEqual(response.upload_size, 100)
        self.assertEqual(result["total_bytes"], 300)
        self.assertEqual(result["requests"], 1)
        self.assertTrue(result["complete"])
        self.assertNotIn("never-recorded", json.dumps(result))
        self.assertEqual(result["breakdown"]["other"]["total_bytes"], 300)

    def test_request_targets_are_reduced_to_fixed_safe_categories(self):
        metrics = RegistrationMetrics()
        token = TRAFFIC_SINK.set(metrics)
        try:
            session = instrument_proxy_session(
                FixtureSession(SimpleNamespace(upload_size=10, download_size=20)),
                "",
            )
            for url in (
                "https://auth.openai.com/api/accounts/authorize?secret=never-recorded",
                "https://sentinel.openai.com/sentinel/version/sdk.js",
                "https://chatgpt.com/api/auth/session",
                "https://chatgpt.com/cdn-cgi/trace",
                "https://platform.openai.com/oauth/token",
                "https://fixture.example.invalid/private/path",
            ):
                session.request("GET", url)
        finally:
            TRAFFIC_SINK.reset(token)
        result = metrics.snapshot()
        self.assertEqual(
            set(result["breakdown"]),
            {"auth", "sentinel", "chatgpt", "egress", "openai_other", "other"},
        )
        self.assertTrue(all(bucket["total_bytes"] == 30 for bucket in result["breakdown"].values()))
        serialized = json.dumps(result)
        self.assertNotIn("never-recorded", serialized)
        self.assertNotIn("fixture.example.invalid", serialized)
        self.assertNotIn("/private/path", serialized)

    def test_parallel_tasks_keep_separate_counters_and_restore_context(self):
        def run(amount):
            metrics = RegistrationMetrics()
            for _ in range(20):
                self.request(metrics, amount, 2 * amount)
            self.assertIsNone(TRAFFIC_SINK.get())
            return metrics.snapshot()
        with ThreadPoolExecutor(max_workers=2) as workers:
            first, second = list(workers.map(run, [1, 11]))
        self.assertEqual(first["total_bytes"], 60)
        self.assertEqual(second["total_bytes"], 660)
        self.assertIsNone(TRAFFIC_SINK.get())

    def test_failed_request_preserves_exception_and_marks_missing_measurement(self):
        metrics = RegistrationMetrics()
        self.request(metrics)
        error = RuntimeError("fixture transport failure")
        token = TRAFFIC_SINK.set(metrics)
        try:
            session = instrument_proxy_session(FixtureSession(error=error), "fixture-proxy")
            with self.assertRaises(RuntimeError) as caught:
                session.request("GET", "https://fixture.example.invalid/")
            self.assertIs(caught.exception, error)
        finally:
            TRAFFIC_SINK.reset(token)
        result = metrics.snapshot()
        self.assertEqual(result["total_bytes"], 300)
        self.assertEqual(result["unmeasured_requests"], 1)
        self.assertEqual(result["failed_requests"], 1)
        self.assertEqual(result["breakdown"]["other"]["failed_requests"], 1)
        self.assertEqual(result["breakdown"]["other"]["unmeasured_requests"], 1)
        self.assertFalse(result["complete"])

    def test_unknown_traffic_differs_from_measured_zero(self):
        self.assertIsNone(RegistrationMetrics().snapshot()["total_bytes"])
        metrics = RegistrationMetrics()
        self.request(metrics, 0, 0)
        self.assertEqual(metrics.snapshot()["total_bytes"], 0)
        self.assertTrue(metrics.snapshot()["complete"])

    def test_reused_task_accumulates_multiple_attempts_and_elapsed_time(self):
        with patch("common.registration_traffic.time.monotonic", side_effect=[10.0, 11.0, 15.0]):
            metrics = RegistrationMetrics()
            self.request(metrics, 10, 20)
            self.assertEqual(metrics.snapshot()["elapsed_seconds"], 1.0)
            self.request(metrics, 30, 40)
            result = metrics.snapshot()
        self.assertEqual(result["elapsed_seconds"], 5.0)
        self.assertEqual(result["total_bytes"], 100)

    def test_account_round_trip_retains_counters_and_public_view_filters_extra_fields(self):
        metrics = RegistrationMetrics()
        self.request(metrics)
        values = metrics.snapshot()
        values["private_token"] = "fixture-private-token"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "accounts.json"
            account_store.upsert_account_record({"email": "metrics@example.invalid", "access_token": "fixture-access", "registration_metrics": values}, path)
            rows = account_store.load_account_public_views(None, path)
        self.assertEqual(rows[0]["registration_metrics"]["total_bytes"], 300)
        self.assertNotIn("fixture-private-token", json.dumps(rows))
        self.assertIsNone(public_registration_metrics(None))

    def test_public_breakdown_is_whitelisted_and_rejects_invalid_counters(self):
        public = public_registration_metrics({
            "complete": True,
            "total_bytes": 30,
            "breakdown": {
                "auth": {
                    "total_bytes": 30,
                    "requests": 1,
                    "failed_requests": 0,
                    "private_url": "https://auth.openai.com/?token=never-leak",
                },
                "attacker.example": {"total_bytes": 999},
                "sentinel": {"total_bytes": -1, "requests": float("inf")},
            },
        })
        self.assertEqual(set(public["breakdown"]), {"auth", "sentinel"})
        self.assertEqual(public["breakdown"]["auth"]["total_bytes"], 30)
        self.assertIsNone(public["breakdown"]["sentinel"]["total_bytes"])
        self.assertNotIn("private_url", json.dumps(public))
        self.assertNotIn("never-leak", json.dumps(public))
        self.assertNotIn("attacker.example", json.dumps(public))

    def test_protocol_success_persists_and_emits_the_same_metrics(self):
        registrar = MagicMock()
        registrar.device_id = "fixture-device"
        registrar.fingerprint = {}
        def register(*_args, **_kwargs):
            protocol.step(1, "fixture-stage")
            session = instrument_proxy_session(FixtureSession(SimpleNamespace(upload_size=100, download_size=200)), "")
            session.request("POST", "https://fixture.example.invalid/")
            return {
                "email": "metrics@example.invalid",
                "access_token": "fixture-access",
                "registration_state": "security_pending",
            }
        registrar.register.side_effect = register
        trace = MagicMock()
        trace.path = ROOT / "engine/data/registration_logs/fixture-metrics.jsonl"
        events = []
        values = {"done": 0, "success": 0, "fail": 0, "skipped": 0, "start_time": time.time()}
        with patch.object(protocol, "PlatformRegistrar", return_value=registrar), patch.object(protocol, "RegistrationTrace", return_value=trace), patch.object(protocol, "_validate_protocol_account_result") as validate, patch.object(protocol, "_append_account") as save, patch.object(protocol, "log"), patch.object(protocol, "stats", values):
            result = protocol.register_one(1, mail_config={}, task_event=lambda index, status=None, **fields: events.append((status, fields)))
        stored = save.call_args.args[0]["registration_metrics"]
        succeeded = next(fields for status, fields in events if status == "success")
        self.assertEqual(stored["total_bytes"], 300)
        self.assertEqual(succeeded["registration_metrics"], stored)
        self.assertEqual(result["registration_metrics"], stored)
        self.assertFalse(validate.call_args.kwargs["require_security_fields"])
        self.assertIsNone(TRAFFIC_SINK.get())
        self.assertEqual(
            sum(call.kwargs.get("step") == "fixture-stage" for call in trace.event.call_args_list),
            1,
        )

    def test_task_and_account_api_expose_metrics_without_account_secrets(self):
        metrics = RegistrationMetrics()
        self.request(metrics)
        values = metrics.snapshot()
        with patch.object(app, "JOB", app.JobState()):
            app.build_task_event()(1, "success", email="metrics@example.invalid", registration_metrics=values)
            self.assertEqual(app.tasks_snapshot()[0]["registration_metrics"]["total_bytes"], 300)
        public = account_store.account_public_view({
            "email": "metrics@example.invalid", "access_token": "fixture-private-access",
            "registration_metrics": values,
            "network_exit": {"ok": True, "ip": "203.0.113.17", "country": "PH",
                             "country_name": "菲律宾", "private_proxy": "must-not-leak"},
        })
        engine = {"list_groups": lambda _path: [], "GROUPS_FILE": "fixture.json", "load_account_public_views": lambda *_: [public], "ACCOUNTS_FILE": "fixture.sqlite3"}
        with patch.object(app, "engine_or_none", return_value=engine):
            result = json.loads(app.api_accounts(page=1, page_size=25).body)
        self.assertEqual(result["items"][0]["registration_metrics"]["total_bytes"], 300)
        self.assertEqual(result["items"][0]["network_exit"], {
            "ok": True, "ip": "203.0.113.17", "country": "PH", "country_name": "菲律宾",
        })
        self.assertNotIn("fixture-private-access", json.dumps(result))
        self.assertNotIn("must-not-leak", json.dumps(result))


if __name__ == "__main__":
    unittest.main()
