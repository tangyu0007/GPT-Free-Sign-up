"""Proxy rotation is local-only and never opens a network connection."""
from __future__ import annotations

import asyncio
import base64
import json
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "engine"))

import proxy_util
import mail
from common import account_health, trial_proxy_pool
from register import protocol


class ProxyRotationTests(unittest.TestCase):
    def setUp(self):
        self.cursor = proxy_util._proxy_rotation_cursor
        self.counter = proxy_util._proxy_session_counter
        proxy_util._proxy_rotation_cursor = 0
        proxy_util._proxy_session_counter = 12_345_670

    def tearDown(self):
        proxy_util._proxy_rotation_cursor = self.cursor
        proxy_util._proxy_session_counter = self.counter

    def test_sticky_session_gets_a_fresh_same_shape_node(self):
        source = (
            "socks5h://fixture-res-PH-Lsid-12345678-TTL-900:"
            "fixture-password@proxy.invalid:9595"
        )
        first = proxy_util.rotate_proxy_node(source)
        second = proxy_util.rotate_proxy_node(source)
        self.assertNotEqual(first, source)
        self.assertNotEqual(second, first)
        self.assertIn("-Lsid-12345671-TTL-900", first)
        self.assertIn("-Lsid-12345672-TTL-900", second)
        self.assertTrue(first.endswith("@proxy.invalid:9595"))

    def test_single_sticky_gateway_expands_to_distinct_task_nodes(self):
        source = "http://user-Lsid-87654321-TTL-900:pw@proxy.invalid:8080"
        values = proxy_util.rotate_proxy_candidates([source], count=5)
        self.assertEqual(len(values), 5)
        self.assertEqual(len(set(values)), 5)

    def test_static_pool_is_selected_round_robin_across_operations(self):
        with tempfile.TemporaryDirectory() as directory:
            pool = Path(directory) / "proxies.txt"
            pool.write_text(
                "http://one.invalid:8000\nhttp://two.invalid:8000\n",
                encoding="utf-8",
            )
            config = {"enabled": True, "mode": "pool", "pool_file": str(pool)}
            first = proxy_util.resolve_rotating_proxy_pool(config, count=1)
            second = proxy_util.resolve_rotating_proxy_pool(config, count=1)
        self.assertEqual(first, ["http://one.invalid:8000"])
        self.assertEqual(second, ["http://two.invalid:8000"])

    def test_pool_cache_refreshes_after_file_change_and_is_not_mutable_from_callers(self):
        with tempfile.TemporaryDirectory() as directory:
            pool = Path(directory) / "proxies.txt"
            pool.write_text("http://one.invalid:8000\n", encoding="utf-8")
            config = {"enabled": True, "mode": "pool", "pool_file": str(pool)}
            with patch.object(proxy_util, "parse_proxy_pool", wraps=proxy_util.parse_proxy_pool) as parser:
                first = proxy_util.resolve_proxy_pool(config)
                first.append("http://injected.invalid:8000")
                self.assertEqual(proxy_util.resolve_proxy_pool(config), ["http://one.invalid:8000"])
                self.assertEqual(parser.call_count, 1)
                pool.write_text("http://two-longer.invalid:8000\n", encoding="utf-8")
                self.assertEqual(proxy_util.resolve_proxy_pool(config), ["http://two-longer.invalid:8000"])
                self.assertEqual(parser.call_count, 2)

    def test_native_parser_defers_unusual_proxy_shapes_to_python(self):
        raw = b"host.invalid:8080:user:password\nhttp://user-res-PH-sid-1:p@host:80\n"
        self.assertIsNone(proxy_util.parse_proxy_pool(raw, "PH"))
        self.assertEqual(
            proxy_util._parse_proxy_pool_python(raw, "PH"),
            ["http://user-res-PH-sid-1:p@host:80"],
        )

    def test_native_country_output_matches_python_and_concurrent_rotation(self):
        text = "".join(
            f"socks5h://user-res-{country}:pw@proxy-{index}.invalid:9595\n"
            for country in ("PH", "IN", "JP", "VN")
            for index in range(100)
        )
        raw = text.encode("utf-8")
        for country in ("", "PH", "IN", "JP", "VN"):
            native = proxy_util.parse_proxy_pool(raw, country)
            if native is not None:
                self.assertEqual(native, proxy_util._parse_proxy_pool_python(raw, country))
        with tempfile.TemporaryDirectory() as directory:
            pool = Path(directory) / "proxies.txt"
            pool.write_bytes(raw)
            config = {
                "enabled": True, "mode": "country_pool",
                "pool_file": str(pool), "selected_country": "PH",
            }
            with ThreadPoolExecutor(max_workers=32) as executor:
                selected = list(executor.map(
                    lambda _index: proxy_util.resolve_rotating_proxy_pool(config, count=1)[0],
                    range(32),
                ))
        self.assertEqual(len(set(selected)), 32)
        self.assertTrue(all("user-res-PH:" in proxy for proxy in selected))

    def test_retry_headroom_does_not_advance_the_next_tasks_first_choice(self):
        proxies = [
            "http://one.invalid:8000",
            "http://two.invalid:8000",
            "http://three.invalid:8000",
        ]
        first = proxy_util.rotate_proxy_candidates(proxies, count=6, advance=1)
        second = proxy_util.rotate_proxy_candidates(proxies, count=6, advance=1)
        self.assertEqual(first[0], proxies[0])
        self.assertEqual(second[0], proxies[1])
        self.assertEqual(proxy_util._proxy_rotation_cursor, 2)

    def test_retry_does_not_wait_for_another_active_registration_proxy(self):
        emails = [f"slot-{index}@example.invalid" for index in range(1, 11)]
        source = "http://user-Lsid-87654321-TTL-900:pw@proxy.invalid:8080"
        first_started = threading.Event()
        retry_started = threading.Event()
        release_first = threading.Event()
        attempts: dict[int, int] = {}
        selected: dict[tuple[int, int], str] = {}
        identities: dict[tuple[int, int], tuple[dict, str]] = {}
        selected_lock = threading.Lock()

        def register(index, **kwargs):
            with selected_lock:
                attempt = attempts.get(index, 0) + 1
                attempts[index] = attempt
                selected[(index, attempt)] = kwargs["proxy"]
                identities[(index, attempt)] = (
                    dict(kwargs["fingerprint"]), kwargs["device_id"],
                )
            if index == 1:
                first_started.set()
                release_first.wait(timeout=6)
            if index == 6 and attempt == 1:
                first_started.wait(timeout=2)
                kwargs["task_event"](
                    index, "running",
                    error="curl: (97) cannot complete SOCKS5 connection",
                )
                return None
            if index == 6 and attempt == 2:
                retry_started.set()
            return {"email": kwargs["fixed_email"]}

        config = {
            "proxy": {"enabled": True, "mode": "single_proxy", "url": source},
            "registration": {
                "max_transient_retries": 0,
                "economy_mode": True,
                "economy_proxy_retries": 1,
                "economy_waf_proxy_retries": 1,
            },
            "mail": {},
        }

        async def run():
            batch = asyncio.create_task(protocol.run_protocol_register(
                config, total=10, concurrency=10,
            ))
            try:
                self.assertTrue(await asyncio.to_thread(first_started.wait, 3))
                retry_before_release = await asyncio.to_thread(retry_started.wait, 2)
            finally:
                release_first.set()
            result = await asyncio.wait_for(batch, timeout=10)
            return retry_before_release, result

        with patch.object(mail, "release_stale_in_use", return_value=0), \
                patch.object(mail, "count_pool_capacity", return_value={
                    "available": 10, "total": 10, "emails": emails,
                }), \
                patch.object(protocol, "register_one", side_effect=register), \
                patch.object(protocol, "_make_browser_fingerprint", side_effect=lambda _proxy: {}):
            retry_before_release, result = asyncio.run(run())

        self.assertTrue(retry_before_release)
        self.assertEqual(len(result), 10)
        self.assertNotEqual(selected[(6, 2)], selected[(1, 1)])
        self.assertEqual(identities[(6, 1)], identities[(6, 2)])

    def test_two_single_task_protocol_batches_use_consecutive_static_nodes(self):
        proxies = [
            "http://one.invalid:8000",
            "http://two.invalid:8000",
            "http://three.invalid:8000",
        ]
        selected = []
        email = "proxy-rotation@example.invalid"

        def register(_index, **kwargs):
            selected.append(kwargs["proxy"])
            return {"email": kwargs["fixed_email"]}

        with tempfile.TemporaryDirectory() as directory:
            pool = Path(directory) / "proxies.txt"
            pool.write_text("\n".join(proxies) + "\n", encoding="utf-8")
            config = {
                "proxy": {"enabled": True, "mode": "pool", "pool_file": str(pool)},
                "registration": {"max_transient_retries": 0},
                "mail": {},
            }

            async def batches():
                for _ in range(2):
                    result = await protocol.run_protocol_register(
                        config, total=1, concurrency=1, fixed_email=email,
                    )
                    self.assertEqual(result, [{"email": email}])

            with patch.object(mail, "release_stale_in_use", return_value=0), \
                    patch.object(mail, "count_pool_capacity", return_value={
                        "available": 1, "total": 1, "emails": [email],
                        "fixed_email_mode": "exact_primary",
                    }), \
                    patch.object(protocol, "register_one", side_effect=register):
                asyncio.run(batches())

        self.assertEqual(selected, proxies[:2])

    def test_enabled_protocol_proxy_never_falls_back_to_direct_when_pool_is_empty(self):
        email = "no-proxy@example.invalid"
        config = {
            "proxy": {"enabled": True, "mode": "pool", "pool_file": "missing-proxy-pool.txt"},
            "registration": {"max_transient_retries": 0},
            "mail": {},
        }
        with patch.object(mail, "release_stale_in_use", return_value=0), \
                patch.object(mail, "count_pool_capacity", return_value={
                    "available": 1, "total": 1, "emails": [email],
                    "fixed_email_mode": "exact_primary",
                }), \
                patch.object(protocol, "register_one") as register:
            with self.assertRaisesRegex(RuntimeError, "registration_proxy_pool_unavailable"):
                asyncio.run(protocol.run_protocol_register(
                    config, total=1, concurrency=1, fixed_email=email,
                ))
        register.assert_not_called()

    def test_openai_waf_403_is_a_proxy_route_failure(self):
        for error in (
            "chatgpt_authorize_http_403",
            "platform_authorize_http_403",
            "auth_step_http_403: auth.openai.com",
            "password_add_chatgpt_home_http_403",
        ):
            with self.subTest(error=error):
                self.assertTrue(proxy_util.is_proxy_transport_error(error))
        self.assertFalse(proxy_util.is_proxy_transport_error(
            "registration_identity_verification_required"
        ))

    def test_health_tasks_advance_once_despite_three_retry_candidates(self):
        proxies = [
            "http://one.invalid:8000",
            "http://two.invalid:8000",
            "http://three.invalid:8000",
        ]
        selected = []

        def fetch(record):
            selected.append(record["proxy"])
            return {"health_status": "alive"}

        record = {"email": "health@example.invalid", "access_token": "fixture-token"}
        with patch.object(account_health, "is_registration_incomplete", return_value=False), \
                patch.object(account_health, "refresh_oauth_tokens", side_effect=lambda row, **_kwargs: row), \
                patch.object(account_health, "fetch_remote_account_info", side_effect=fetch):
            for _ in range(2):
                account_health.check_account(record, persist=False, proxy_candidates=proxies)

        self.assertEqual(selected, proxies[:2])

    def test_health_invalid_at_uses_saved_password_totp_renewal(self):
        record = {
            "email": "health-renew@example.invalid",
            "access_token": "expired-at",
            "password": "saved-password",
            "totp_secret": "SAVEDTOTP",
        }
        remote = {
            "status": "正常",
            "health_status": "alive",
            "health_checked_at": "2026-11-23T08:00:00Z",
            "health_error": "",
        }
        with (
            patch.object(account_health, "is_registration_incomplete", return_value=False),
            patch.object(
                account_health, "fetch_remote_account_info",
                side_effect=[account_health.InvalidAccessTokenError("expired"), remote],
            ),
            patch(
                "common.account_plan_jobs.account_renewal_attempts",
                return_value=[(
                    "密码+2FA重新登录",
                    lambda: {**record, "access_token": "fresh-at"},
                )],
            ),
        ):
            result = account_health.check_account(record, persist=False)
        self.assertEqual(result["health_status"], "alive")
        self.assertEqual(result["access_token"], "fresh-at")

    def test_health_uses_near_expiry_at_without_preemptive_refresh(self):
        payload = base64.urlsafe_b64encode(
            json.dumps({"exp": int(time.time()) + 120}).encode()
        ).decode().rstrip("=")
        record = {"email": "health@example.invalid", "access_token": f"x.{payload}.x", "session_token": "session"}
        with (
            patch.object(account_health, "is_registration_incomplete", return_value=False),
            patch.object(account_health, "refresh_chatgpt_session_tokens") as refresh,
            patch.object(account_health, "fetch_remote_account_info", return_value={"health_status": "alive"}) as probe,
        ):
            result = account_health.check_account(record, persist=False)
        self.assertEqual(result["health_status"], "alive")
        probe.assert_called_once()
        refresh.assert_not_called()

    def test_health_skips_known_expired_at_and_refreshes_session(self):
        payload = base64.urlsafe_b64encode(b'{"exp":1}').decode().rstrip("=")
        record = {"email": "health@example.invalid", "access_token": f"x.{payload}.x", "session_token": "session"}
        with (
            patch.object(account_health, "is_registration_incomplete", return_value=False),
            patch.object(account_health, "fetch_remote_account_info", return_value={"health_status": "alive"}) as probe,
            patch("common.account_plan_jobs.account_renewal_attempts", return_value=[
                ("会话刷新", lambda: {**record, "access_token": "fresh-at"}),
            ]),
        ):
            result = account_health.check_account(record, persist=False)
        self.assertEqual(result["access_token"], "fresh-at")
        probe.assert_called_once()

    def test_trial_tasks_advance_once_despite_prefetching_retry_candidates(self):
        proxies = [
            "http://one.invalid:8000",
            "http://two.invalid:8000",
            "http://three.invalid:8000",
        ]
        config = {
            "selected_country": "PH",
            "use_registration_proxy": False,
            "countries": [{"country": "PH", "text": "\n".join(proxies)}],
        }
        with patch.object(trial_proxy_pool, "read_trial_proxy_config", return_value=config):
            first = trial_proxy_pool.selected_trial_proxies(limit=3)[1]
            second = trial_proxy_pool.selected_trial_proxies(limit=3)[1]
        self.assertEqual([first[0], second[0]], proxies[:2])


if __name__ == "__main__":
    unittest.main()
