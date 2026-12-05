"""Traffic-audit routing, persistence and UI contracts."""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

import app
import network_audit
from common import registration_traffic


class SendFixture:
    def send(self, _prepared, *_args, **_kwargs):
        return SimpleNamespace(status_code=200, _content=b"hello", _content_consumed=True)


class CurlFixture:
    def request(self, *_args, **_kwargs):
        return SimpleNamespace(status_code=200, upload_size=7, download_size=11)


class NetworkAuditTests(unittest.TestCase):
    def test_persistence_route_totals_and_reset(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "network.json"
            audit = network_audit.NetworkAudit(path, persist_interval=0)
            audit.record("registration", "proxy", 100, 200)
            audit.record("mail_pickup", "direct", 10, 20, failed=True)
            audit.record("other_network", "direct", failed=True, measured=False)
            audit.flush()

            restored = network_audit.NetworkAudit(path)
            result = restored.snapshot(current_routes={"registration": "proxy"})
            self.assertEqual(result["totals"]["proxy"]["total_bytes"], 300)
            self.assertEqual(result["totals"]["direct"]["total_bytes"], 30)
            self.assertEqual(result["totals"]["direct"]["unmeasured_requests"], 1)
            self.assertEqual(result["totals"]["direct"]["failed_requests"], 2)
            self.assertEqual(
                next(item for item in result["features"] if item["key"] == "registration")["current_route"],
                "proxy",
            )

            restored.reset()
            empty = network_audit.NetworkAudit(path).snapshot()
            self.assertEqual(empty["totals"]["all"]["requests"], 0)
            self.assertEqual(empty["totals"]["all"]["total_bytes"], 0)

    def test_standard_session_counts_prepared_body_without_sensitive_metadata(self):
        audit = network_audit.NetworkAudit()
        prepared = SimpleNamespace(body=b"secret-request")
        with patch.object(network_audit, "NETWORK_AUDIT", audit):
            session = network_audit.instrument_network_session(
                SendFixture(), "chatgpt2api", "direct"
            )
            response = session.send(prepared)
        self.assertEqual(response._content, b"hello")
        result = audit.snapshot()
        item = next(row for row in result["features"] if row["key"] == "chatgpt2api")
        self.assertEqual(item["upload_bytes"], len(b"secret-request"))
        self.assertEqual(item["download_bytes"], 5)
        serialized = json.dumps(result)
        self.assertNotIn("secret-request", serialized)
        self.assertNotIn("url", serialized.lower())

    def test_registration_sink_feature_and_actual_proxy_route_are_recorded(self):
        audit = network_audit.NetworkAudit()
        metrics = registration_traffic.RegistrationMetrics(feature="account_recovery")
        token = registration_traffic.TRAFFIC_SINK.set(metrics)
        try:
            with patch.object(registration_traffic, "NETWORK_AUDIT", audit):
                session = registration_traffic.instrument_proxy_session(
                    CurlFixture(), "socks5h://private-proxy.invalid:1080"
                )
                session.request("GET", "https://private.example.invalid/secret")
        finally:
            registration_traffic.TRAFFIC_SINK.reset(token)
        result = audit.snapshot()
        recovery = next(row for row in result["features"] if row["key"] == "account_recovery")
        self.assertEqual(recovery["route_breakdown"]["proxy"]["total_bytes"], 18)
        serialized = json.dumps(result)
        self.assertNotIn("private-proxy", serialized)
        self.assertNotIn("private.example", serialized)

    def test_api_catalog_includes_proxy_direct_and_external_features(self):
        audit = network_audit.NetworkAudit()
        audit.record("registration", "proxy", 1, 2)
        with (
            patch.object(app, "NETWORK_AUDIT", audit),
            patch.object(app, "effective_config", return_value={
                "proxy": {"enabled": True, "mode": "country_pool"},
                "registration": {"economy_mode": True, "economy_proxy_retries": 2},
            }),
            patch.object(app, "load_proxy_store", return_value={
                "enabled": True, "mode": "country_pool", "country": "PH", "lines": ["private"],
            }),
        ):
            result = json.loads(app.api_network_usage().body)
        by_key = {item["key"]: item for item in result["features"]}
        self.assertEqual(by_key["registration"]["current_route"], "proxy")
        self.assertEqual(by_key["mail_pickup"]["current_route"], "direct")
        self.assertEqual(by_key["browser_page_traffic"]["current_route"], "external")
        self.assertEqual(by_key["chatgpt2api"]["current_route"], "direct")
        self.assertNotIn("private", json.dumps(result))

    def test_page_has_named_traffic_audit_entry_and_controls(self):
        root = Path(__file__).resolve().parents[1]
        html = (root / "web" / "index.html").read_text(encoding="utf-8")
        script = (root / "web" / "traffic-audit.js").read_text(encoding="utf-8")
        self.assertIn('data-tab="traffic-audit"', html)
        self.assertIn('id="tab-traffic-audit"', html)
        self.assertIn('id="traffic-feature-rows"', html)
        self.assertIn('id="traffic-economy-mode"', html)
        self.assertNotIn('id="traffic-provider-summary"', html)
        self.assertNotIn('id="traffic-payment-summary"', html)
        self.assertNotIn('id="traffic-payment-rows"', html)
        self.assertNotIn('renderPayment(data)', script)
        self.assertNotIn('id="btn-provider-refresh"', html)
        self.assertIn("/api/network/usage", script)
        self.assertNotIn("/api/network/provider-refresh", script)
        self.assertIn("/api/network/settings", script)

    def test_settings_update_the_shared_proxy_route_and_economy_budget(self):
        proxy = {"enabled": True, "mode": "pool", "country": "PH", "lines": ["private"]}
        body = app.NetworkSettingsPayload(
            proxy_enabled=False,
            proxy_mode="country_pool",
            proxy_country="us",
            economy_mode=True,
            economy_proxy_retries=1,
        )
        with (
            patch.object(app, "load_proxy_store", return_value=proxy),
            patch.object(app, "save_proxy_store") as save_proxy,
            patch.object(app, "save_network_settings") as save_network,
            patch.object(app, "network_audit_snapshot", return_value={"features": []}),
        ):
            result = json.loads(app.api_network_settings(body).body)
        self.assertTrue(result["ok"])
        saved_proxy = save_proxy.call_args.args[0]
        self.assertFalse(saved_proxy["enabled"])
        self.assertEqual(saved_proxy["mode"], "country_pool")
        self.assertEqual(saved_proxy["country"], "US")
        self.assertEqual(save_network.call_args.args[0], {
            "economy_mode": True,
            "economy_proxy_retries": 1,
        })


if __name__ == "__main__":
    unittest.main()
