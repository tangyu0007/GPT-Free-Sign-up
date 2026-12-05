from __future__ import annotations

import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from platform_adapter.server import AdapterError, Handler, live_metrics, upstream_json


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
                "direct_submission": {"max_concurrency": 200, "payment_auto_retry": True},
                "checkout_payment_policies": {"gopay": {"automatic": True}},
            }
            self._json(200, body)
        elif self.path == "/api/platform/frontend/live":
            data = (
                'event: quotes\ndata: {"quotes":[{"provider_id":"gopay","cost_millis":4000,"available":true}]}\n\n'
                'event: payment_availability\ndata: {"provider_id":"gopay","available":12,"accepting_payments":true}\n\n'
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        else:
            self._json(404, {"error": "missing"})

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
        self.assertIs(result["value"]["direct_submission"]["payment_auto_retry"], True)

    def test_live_metrics_normalize_gopay_price_and_pool(self):
        result = live_metrics({"base_url": self.base, "cdk": "fixture-cdk"})
        self.assertEqual(result["metrics"]["gopay_cost_millis"], 4000)
        self.assertEqual(result["metrics"]["payment_pool_available"], 12)
        self.assertIs(result["metrics"]["payment_accepting"], True)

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
