from __future__ import annotations

import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from platform_adapter.server import (
    AdapterError,
    Handler,
    _normalize_response,
    live_metrics,
    upstream_json,
)


class FixtureHandler(BaseHTTPRequestHandler):
    def log_message(self, _format, *_args):
        return

    def do_GET(self):  # noqa: N802
        if self.path == "/api/platform/config":
            body = {
                "release_id": "fixture",
                "provider_profiles": {
                    "gopay": {
                        "implemented": True,
                        "manifest_version": 6,
                        "capabilities": {"checkout": True},
                    }
                },
                "direct_submission": {"min_concurrency": 100, "max_concurrency": 200, "payment_auto_retry": True},
                "checkout_payment_policies": {"gopay": {"automatic": True}},
            }
            self._json(200, body)
        elif self.path == "/api/platform/frontend/live":
            data = (
                'event: quotes\ndata: {"quotes":[{"provider_id":"gopay","cost_millis":4000,"available":true}]}\n\n'
                'event: payment_availability\ndata: {"provider_id":"gopay","available":12,"accepting_payments":true,"cooldown_within_hour":4,"cooldown_next_hour":156,"payments_succeeded":9169,"observed_at":"2026-12-06T15:00:00+08:00","return_schedule":{"timezone":"Asia/Shanghai","days":[{"date":"2026-12-06","earliest_at":"2026-12-06T15:15:00+08:00","count":1151},{"date":"2026-12-07","earliest_at":"2026-12-07T00:05:00+08:00","count":1060}]}}\n\n'
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        elif self.path == "/api/platform/frontend/bootstrap":
            self._json(200, {
                "ok": True,
                "snapshot": {"received_cursor": self.headers.get("X-Checkout-Task-Cursor", "")},
            })
        elif self.path.startswith("/api/platform/extraction-operations/op-targeted/tasks"):
            self._json(200, {
                "page": {"rows": [{"task_id": "task-targeted", "ordinal": 1, "state": "submitted"}]},
                "has_more": False,
            })
        else:
            self._json(404, {"error": "missing"})

    def do_POST(self):  # noqa: N802
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/api/platform/frontend/tasks":
            body = json.loads(raw or b"{}")
            self._json(200, {"ok": True, "workflows": {
                "workflows": [
                    {
                        "workflow_id": task_id,
                        "state": "failed",
                        "result": {},
                        "protocol_stages": [{"state": "failed", "error_code": "CHECKOUT_RISK_BLOCKED"}],
                    }
                    for task_id in body.get("task_ids", [])
                ],
                "total_count": len(body.get("task_ids", [])),
                "has_more": False,
            }})
            return
        if self.path != "/api/platform/extraction-operations/direct":
            self._json(404, {"error": "missing"})
            return
        html = self.headers.get("X-Client-Action-ID") == "fixture-html"
        body = (b"<html>private error page</html>" if html else json.dumps({
            "ok": False, "error": "too_many_requests", "code": "AT_DAILY_LIMIT_REACHED",
            "message": "private detail", "limited_ordinals": [1, 0, "private"],
        }).encode())
        self.send_response(429)
        self.send_header("Content-Type", "text/html" if html else "application/json")
        self.send_header("Retry-After", "120")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, status, value):
        body = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class PlatformAdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), FixtureHandler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}/"
        cls.adapter = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.adapter_thread = threading.Thread(target=cls.adapter.serve_forever, daemon=True)
        cls.adapter_thread.start()
        cls.adapter_base = f"http://127.0.0.1:{cls.adapter.server_port}/"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=2)
        cls.adapter.shutdown()
        cls.adapter.server_close()
        cls.adapter_thread.join(timeout=2)

    def test_json_request_keeps_upstream_status_and_value(self):
        result = upstream_json(
            {"base_url": self.base, "cdk": "fixture-cdk", "method": "GET", "path": "/api/platform/config"}
        )
        self.assertEqual(result["status"], 200)
        self.assertEqual(result["value"]["release_id"], "fixture")
        self.assertEqual(result["value"]["provider_profiles"]["gopay"]["manifest_version"], 6)
        self.assertEqual(result["value"]["direct_submission"]["max_concurrency"], 200)
        self.assertEqual(result["value"]["direct_submission"]["min_concurrency"], 100)
        self.assertIs(result["value"]["direct_submission"]["payment_auto_retry"], True)

    def test_submit_429_keeps_only_machine_code_and_retry_after(self):
        result = upstream_json({
            "base_url": self.base,
            "cdk": "fixture-cdk",
            "method": "POST",
            "path": "/api/platform/extraction-operations/direct",
            "body": {"access_tokens": ["fixture-token"]},
            "action_id": "fixture-action",
        })
        self.assertEqual(result["status"], 429)
        self.assertEqual(result["value"], {
            "error_code": "AT_DAILY_LIMIT_REACHED", "retry_after_seconds": 120, "limited_ordinals": [1],
        })

    def test_submit_html_429_keeps_retry_after_without_exposing_page(self):
        result = upstream_json({
            "base_url": self.base,
            "cdk": "fixture-cdk",
            "method": "POST",
            "path": "/api/platform/extraction-operations/direct",
            "body": {"access_tokens": ["fixture-token"]},
            "action_id": "fixture-html",
        })
        self.assertEqual(result["status"], 429)
        self.assertEqual(result["value"], {"retry_after_seconds": 120})

    def test_bootstrap_cursor_is_forwarded_only_to_the_bootstrap_endpoint(self):
        result = upstream_json({
            "base_url": self.base,
            "cdk": "fixture-cdk",
            "method": "GET",
            "path": "/api/platform/frontend/bootstrap",
            "checkout_task_cursor": "opaque-cursor-2",
        })
        self.assertEqual(result["status"], 200)
        self.assertEqual(result["value"]["snapshot"]["received_cursor"], "opaque-cursor-2")
        with self.assertRaises(AdapterError):
            upstream_json({
                "base_url": self.base,
                "cdk": "fixture-cdk",
                "method": "GET",
                "path": "/api/platform/config",
                "checkout_task_cursor": "opaque-cursor-2",
            })

    def test_operation_tasks_prime_a_targeted_bootstrap_lookup(self):
        credential = "fixture-targeted-cdk"
        operation = upstream_json({
            "base_url": self.base,
            "cdk": credential,
            "method": "GET",
            "path": "/api/platform/extraction-operations/op-targeted/tasks?after=0&limit=100",
        })
        self.assertEqual(operation["value"]["tasks"][0]["task_id"], "task-targeted")
        bootstrap = upstream_json({
            "base_url": self.base,
            "cdk": credential,
            "method": "GET",
            "path": "/api/platform/frontend/bootstrap",
        })
        rows = bootstrap["value"]["snapshot"]["workflows"]["workflows"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["workflow_id"], "task-targeted")
        self.assertEqual(rows[0]["error_code"], "CHECKOUT_RISK_BLOCKED")

    def test_live_metrics_normalize_gopay_price_and_pool(self):
        result = live_metrics({"base_url": self.base, "cdk": "fixture-cdk"})
        self.assertEqual(result["metrics"]["gopay_cost_millis"], 4000)
        self.assertEqual(result["metrics"]["payment_pool_available"], 12)
        self.assertIs(result["metrics"]["payment_accepting"], True)
        self.assertEqual(result["metrics"]["payment_cooldown_within_hour"], 4)
        self.assertEqual(result["metrics"]["payment_cooldown_next_hour"], 156)
        self.assertEqual(result["metrics"]["payment_succeeded"], 9169)
        self.assertEqual(result["metrics"]["payment_return_schedule"]["days"][0]["count"], 1151)

    def test_operation_task_page_flattens_rows_and_cursor(self):
        result = _normalize_response(
            "/api/platform/extraction-operations/op-fixture/tasks?after=0&limit=100",
            {
                "ok": True,
                "page": {
                    "rows": [
                        {"id": "task-a", "ordinal": 1, "status": "succeeded"},
                        {"task_id": "task-b", "ordinal": 2, "state": "failed", "error": "ACCESS_TOKEN_INVALID"},
                    ],
                    "has_more": True,
                    "next_cursor": 100,
                },
                "tasks": [],
            },
        )
        self.assertEqual(len(result["tasks"]), 2)
        self.assertEqual(result["tasks"][0]["task_id"], "task-a")
        self.assertEqual(result["tasks"][0]["state"], "succeeded")
        self.assertEqual(result["tasks"][1]["error_code"], "ACCESS_TOKEN_INVALID")
        self.assertIs(result["has_more"], True)
        self.assertEqual(result["next_after"], 100)

    def test_rejects_non_root_or_remote_plain_http_url(self):
        for url in ("http://example.com/", self.base + "api", "https://user:pass@example.com/"):
            with self.subTest(url=url), self.assertRaises(AdapterError):
                upstream_json({"base_url": url, "cdk": "fixture", "path": "/api/platform/config"})

    def test_http_contract_rejects_an_explicit_version_mismatch(self):
        request = Request(
            self.adapter_base + "v1/request",
            data=json.dumps({"contract_version": 2, "base_url": self.base}).encode(),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        with self.assertRaises(HTTPError) as raised:
            urlopen(request, timeout=3)
        self.assertEqual(raised.exception.code, 409)
        self.assertEqual(json.loads(raised.exception.read())["error"], "adapter_contract_version_mismatch")


if __name__ == "__main__":
    unittest.main()
