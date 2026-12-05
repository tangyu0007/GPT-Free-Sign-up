from __future__ import annotations

import threading
import unittest
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from register.protocol import PlatformRegistrar, SharedPhoneTestCoordinator  # noqa: E402


class _Response:
    def __init__(self, status: int = 200, text: str = "ok", *, retry_after: str = ""):
        self.status_code = status
        self.text = text
        self.headers = {"Retry-After": retry_after} if retry_after else {}

    def json(self):
        return {"continue_url": "https://auth.openai.com/continue"}


class _Registrar:
    def __init__(self, label: str, order: list[str], lock: threading.Lock, send_status: int = 200):
        self.label = label
        self.order = order
        self.lock = lock
        self.send_status = send_status
        self.phone_verification_meta = {}
        self.session = self

    def _phone_headers(self, _referer: str):
        return {}

    def post(self, url: str, **_kwargs):
        action = "send" if url.endswith("/add-phone/send") else "validate"
        with self.lock:
            self.order.append(f"{self.label}_{action}")
        if self.label == "second" and action == "send" and self.send_status != 200:
            return _Response(self.send_status, '{"error":"phone reuse wait"}', retry_after="7200")
        return _Response()


class SharedPhoneCoordinatorTests(unittest.TestCase):
    def _client(self, order: list[str], lock: threading.Lock):
        activation = SimpleNamespace(
            activation_id="activation-one",
            phone_number="+639123456789",
            country="4",
            price=0.08,
            currency="USD",
        )
        client = SimpleNamespace(service="dr")
        client.rent_number = lambda: self._record(order, lock, "rent", activation)
        codes = iter(("111111", "222222"))
        client.wait_code = lambda *_args, **_kwargs: self._record(
            order, lock, "wait_code", next(codes),
        )
        client.set_status = lambda _activation, status: self._record(
            order, lock, f"set_status_{status}", "ACCESS_RETRY_GET",
        )
        client.finish = lambda _activation: self._record(
            order, lock, "finish", "ACCESS_ACTIVATION",
        )
        return client

    @staticmethod
    def _record(order, lock, name, value):
        with lock:
            order.append(name)
        return value

    def test_two_logins_share_one_activation_in_input_order_and_finish_once(self):
        order: list[str] = []
        events: list[tuple[int, dict]] = []
        lock = threading.Lock()
        client = self._client(order, lock)
        coordinator = SharedPhoneTestCoordinator({
            "enabled": True,
            "api_key": "provider-secret",
            "service": "dr",
            "country": "4",
            "timeout": 30,
        })
        first = _Registrar("first", order, lock)
        second = _Registrar("second", order, lock)

        def sink(slot):
            return lambda payload: events.append((slot, dict(payload)))

        with patch("hero_sms.HeroSmsClient", return_value=client):
            with ThreadPoolExecutor(max_workers=2) as pool:
                second_future = pool.submit(
                    coordinator.complete,
                    second,
                    "https://auth.openai.com/add-phone",
                    2,
                    2,
                    sink(2),
                    lambda: False,
                )
                first_future = pool.submit(
                    coordinator.complete,
                    first,
                    "https://auth.openai.com/add-phone",
                    1,
                    1,
                    sink(1),
                    lambda: False,
                )
                self.assertTrue(first_future.result())
                self.assertTrue(second_future.result())

        self.assertEqual(order.count("rent"), 1)
        self.assertEqual(order.count("set_status_3"), 1)
        self.assertEqual(order.count("finish"), 1)
        self.assertLess(order.index("first_validate"), order.index("second_send"))
        self.assertTrue(first.phone_verification_meta.get("sms_phone_number"))
        self.assertEqual(
            first.phone_verification_meta.get("sms_phone_number"),
            second.phone_verification_meta.get("sms_phone_number"),
        )
        self.assertEqual(
            [slot for slot, event in events if event.get("event") == "finished"],
            [1, 2],
        )

    def test_second_account_rejection_records_retry_after_and_still_finishes(self):
        order: list[str] = []
        events: list[dict] = []
        lock = threading.Lock()
        client = self._client(order, lock)
        coordinator = SharedPhoneTestCoordinator({
            "enabled": True, "api_key": "provider-secret", "timeout": 30,
        })
        first = _Registrar("first", order, lock)
        second = _Registrar("second", order, lock, send_status=429)
        with patch("hero_sms.HeroSmsClient", return_value=client):
            coordinator.complete(first, "https://auth.openai.com/add-phone", 1, 1, events.append, lambda: False)
            with self.assertRaisesRegex(RuntimeError, "Retry-After=7200"):
                coordinator.complete(second, "https://auth.openai.com/add-phone", 2, 2, events.append, lambda: False)
        rejected = [
            event for event in events
            if event.get("operation") == "账号 2 使用同号发送手机号"
        ]
        self.assertEqual(rejected[-1]["http_status"], 429)
        self.assertEqual(rejected[-1]["retry_after"], "7200")
        self.assertEqual(order.count("finish"), 1)

    def test_codex_login_page_after_valid_account_login_is_not_account_failure(self):
        registrar = PlatformRegistrar.__new__(PlatformRegistrar)
        with patch.object(
            registrar,
            "_follow_codex_authorization",
            return_value=(None, "https://auth.openai.com/log-in"),
        ):
            status, tokens = registrar._complete_codex_phone_authorization(1)
        self.assertEqual(status, "not_confirmed")
        self.assertEqual(tokens, {})


if __name__ == "__main__":
    unittest.main()
