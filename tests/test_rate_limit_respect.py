"""Rate limits stop local replay and never mark inbox credentials as invalid."""
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import mail
import app
from register import protocol
from register.protocol_runtime import ProtocolRuntimeSettings, activate_runtime


class RateLimitRespectTests(unittest.TestCase):
    def test_proxy_connect_timeout_preserves_total_response_budget(self):
        runtime = ProtocolRuntimeSettings.from_config(
            {"protocol_connect_timeout": 8, "protocol_request_timeout": 30}
        )
        self.assertEqual(runtime.transport_timeout_for(30), (8, 22))
        self.assertEqual(runtime.transport_timeout_for(0.15), 0.15)

        response = SimpleNamespace(status_code=200, headers={})
        session = MagicMock()
        session.request.return_value = response
        with activate_runtime(runtime):
            result, error = protocol.request_with_local_retry(
                session, "GET", "https://example.invalid/fixture"
            )
        self.assertIs(result, response)
        self.assertEqual(error, "")
        self.assertEqual(session.request.call_args.kwargs["timeout"], (8, 22))

    def test_retry_recalculates_remaining_account_timeout(self):
        responses = [
            SimpleNamespace(status_code=503, headers={}),
            SimpleNamespace(status_code=200, headers={}),
        ]
        session = MagicMock()
        session.request.side_effect = responses
        runtime = MagicMock()
        runtime.request_timeout = 30
        runtime.expired.return_value = False
        runtime.transport_timeout_for.side_effect = [(10, 20), (4, 6)]
        with patch.object(protocol, "current_runtime_settings", return_value=runtime), patch.object(
            protocol.time, "sleep"
        ):
            result, error = protocol.request_with_local_retry(
                session, "GET", "https://example.invalid/fixture"
            )
        self.assertIs(result, responses[1])
        self.assertEqual(error, "")
        self.assertEqual(
            [call.kwargs["timeout"] for call in session.request.call_args_list],
            [(10, 20), (4, 6)],
        )

    def test_economy_runtime_fails_dead_routes_fast_and_defers_exit_probe(self):
        runtime = ProtocolRuntimeSettings(
            request_timeout=30,
            oauth_timeout=60,
            sentinel_http_timeout=30,
            economy_mode=True,
        ).for_proxy_attempt(0)
        self.assertEqual(runtime.request_timeout, 15)
        self.assertEqual(runtime.oauth_timeout, 30)
        self.assertEqual(runtime.sentinel_http_timeout, 20)
        self.assertFalse(runtime.observe_proxy_exit)

    def test_non_economy_runtime_keeps_timeouts_and_only_probes_first_attempt(self):
        base = ProtocolRuntimeSettings(
            request_timeout=27,
            oauth_timeout=53,
            sentinel_http_timeout=29,
            economy_mode=False,
        )
        first = base.for_proxy_attempt(0)
        retry = base.for_proxy_attempt(1)
        self.assertEqual(first.request_timeout, 27)
        self.assertEqual(first.oauth_timeout, 53)
        self.assertEqual(first.sentinel_http_timeout, 29)
        self.assertTrue(first.observe_proxy_exit)
        self.assertFalse(retry.observe_proxy_exit)

    def test_economy_success_exit_probe_is_bounded_to_two_and_a_half_seconds(self):
        registrar = object.__new__(protocol.PlatformRegistrar)
        registrar._network_exit_observed = False
        registrar.session = object()
        registrar.proxy = ""
        registrar.network_exit = {}
        runtime = ProtocolRuntimeSettings(economy_mode=True)
        with activate_runtime(runtime), patch.object(
            protocol,
            "observe_session_exit",
            return_value={"ok": True, "ip": "203.0.113.8", "country": "US"},
        ) as observe, patch.object(protocol, "step"):
            result = registrar.ensure_success_network_exit(1)
        self.assertEqual(result["ip"], "203.0.113.8")
        observe.assert_called_once_with(registrar.session, timeout=2.5, verify=True)

    def test_fast_session_verification_is_the_default(self):
        self.assertFalse(ProtocolRuntimeSettings.from_config({}).verify_chatgpt_me)

    def test_panel_uses_existing_economy_defaults_without_overriding_explicit_settings(self):
        for configured, expected in [({}, True), ({"economy_mode": False}, False)]:
            with self.subTest(configured=configured), patch.object(app, "load_engine_config", return_value={"registration": dict(configured), "mail": {"providers": []}}), patch.object(app, "engine", return_value={}), patch.object(app, "load_mailbox_store", return_value={}), patch.object(app, "load_proxy_store", return_value={"lines": []}):
                config = app.effective_config()["registration"]
            self.assertEqual(config["economy_mode"], expected)
            self.assertEqual(config["economy_proxy_retries"], 2)

    def test_429_is_returned_without_replay_even_without_a_dispatch_controller(self):
        response = SimpleNamespace(status_code=429, headers={"retry-after": "120"})
        session = MagicMock()
        session.request.return_value = response
        with patch.object(protocol.time, "sleep") as sleep:
            result, error = protocol.request_with_local_retry(session, "POST", "https://example.invalid/fixture")
        self.assertIs(result, response)
        self.assertIn("retry_after=120", error)
        session.request.assert_called_once()
        sleep.assert_not_called()

    def test_pickup_rate_limit_stops_polling_without_using_a_code(self):
        provider = object.__new__(mail.ICloudApiProvider)
        provider.conf = {"wait_timeout": 180, "wait_interval": 3}
        provider.pickup_parser = SimpleNamespace(regex="", paths=[])
        provider.request_pickup = MagicMock(side_effect=mail.PickupRateLimitedError("pickup_rate_limited"))
        token = mail.PICKUP_DIAGNOSTIC_SINK.set(lambda _message: None)
        try:
            with patch.object(mail.time, "sleep") as sleep:
                with self.assertRaises(mail.PickupRateLimitedError):
                    provider._wait_for_pickup_code({"address": "fixture+alias@icloud.com"})
            provider.request_pickup.assert_called_once()
            sleep.assert_not_called()
        finally:
            mail.PICKUP_DIAGNOSTIC_SINK.reset(token)

    def test_private_pickup_429_returns_only_a_fixed_error(self):
        provider = object.__new__(mail.ICloudApiProvider)
        provider.conf = {"request_timeout": 10}
        provider.pickup_parser = SimpleNamespace(mode="compatible")
        provider.session = MagicMock()
        provider.session.get.return_value = SimpleNamespace(status_code=429)
        with self.assertRaises(mail.PickupRateLimitedError) as error:
            provider._request_pickup({"address": "fixture@icloud.com", "api_key": "https://pickup.example.invalid/secret-fixture"})
        self.assertNotIn("secret-fixture", str(error.exception))
        provider.session.get.assert_called_once()


if __name__ == "__main__":
    unittest.main()
