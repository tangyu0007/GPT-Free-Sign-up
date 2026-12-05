from __future__ import annotations

import json
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException

import app
import hero_sms
from hero_sms import (
    HERO_SMS_API_URL,
    HeroSmsActivation,
    HeroSmsClient,
    HeroSmsPrewarmLease,
    HeroSmsPrewarmPool,
    hero_sms_prewarm_delay_seconds,
    public_hero_sms_config,
)
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "engine"))
from register import protocol


class Response:
    def __init__(self, text="", payload=None, status=200):
        self.text = text
        self.payload = payload
        self.status_code = status

    def json(self):
        if self.payload is None:
            raise ValueError("not json")
        return self.payload


class HeroSmsTests(unittest.TestCase):
    def test_safe_prewarm_uses_wait_adjusted_age_and_recycles_unused_numbers(self):
        self.assertEqual(hero_sms_prewarm_delay_seconds(30), 90)
        self.assertEqual(hero_sms_prewarm_delay_seconds(60), 60)
        self.assertEqual(hero_sms_prewarm_delay_seconds(90), 30)
        self.assertEqual(hero_sms_prewarm_delay_seconds(120), 0)
        self.assertEqual(hero_sms_prewarm_delay_seconds(300), 0)
        events = []
        cancelled = []
        sequence = iter((1, 2))

        class Client:
            def __init__(self, _config):
                pass

            def rent_number(self):
                number = next(sequence)
                return HeroSmsActivation(
                    activation_id=f"prewarm-{number}",
                    phone_number=f"+6391234567{number:02d}",
                    country="4",
                    price=0.03,
                )

        with patch.object(
            hero_sms,
            "queue_hero_sms_cancellation",
            side_effect=lambda activation_id, **_kwargs: cancelled.append(activation_id),
        ):
            pool = HeroSmsPrewarmPool(
                {"api_key": "secret", "service": "dr", "country": "4"},
                count=2,
                wait_timeout=120,
                event=events.append,
                client_factory=Client,
            )
            pool.start()
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and pool.snapshot()["purchased"] < 2:
                time.sleep(0.01)
            lease = pool.acquire()
            self.assertIn(lease.activation.activation_id, {"prewarm-1", "prewarm-2"})
            snapshot = pool.close()

        self.assertEqual(snapshot["purchased"], 2)
        self.assertEqual(snapshot["assigned"], 1)
        self.assertEqual(len(cancelled), 1)
        self.assertTrue(any(item.get("event") == "prewarm_assigned" for item in events))
        self.assertTrue(any(item.get("event") == "prewarm_recycle_queued" for item in events))

    def test_cancellation_recycler_is_non_blocking_persistent_and_retries(self):
        calls = []

        class Client:
            def __init__(self, config):
                self.config = dict(config)

            def cancel_and_confirm(self, activation_id, **_kwargs):
                calls.append((activation_id, dict(self.config)))
                if len(calls) == 1:
                    raise hero_sms.HeroSmsError("temporary provider error")
                return {"cancelled": True}

        with tempfile.TemporaryDirectory() as folder:
            store = Path(folder) / "pending.json"
            recycler = hero_sms.HeroSmsCancellationRecycler(store)
            started = time.monotonic()
            try:
                with patch.object(hero_sms, "HeroSmsClient", Client):
                    recycler.schedule(
                        "activation-background",
                        config={"api_key": "must-not-be-persisted", "service": "dr"},
                        eligible_at=time.time() - 1,
                        reason="验证码等待超时",
                    )
                    self.assertLess(time.monotonic() - started, 0.5)

                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline:
                        with recycler.lock:
                            job = dict(recycler.jobs.get("activation-background") or {})
                        if int(job.get("attempts") or 0) >= 1:
                            break
                        time.sleep(0.01)
                    self.assertEqual(job.get("attempts"), 1)
                    self.assertIn("temporary provider error", str(job.get("last_error")))
                    self.assertNotIn("must-not-be-persisted", store.read_text(encoding="utf-8"))

                    with recycler.lock:
                        recycler.jobs["activation-background"]["next_attempt_at"] = time.time() - 1
                        recycler._persist_locked()
                    recycler.wake.set()
                    deadline = time.monotonic() + 2
                    while time.monotonic() < deadline and recycler.snapshot()["pending"]:
                        time.sleep(0.01)
                    self.assertEqual(recycler.snapshot()["pending"], 0)
                    self.assertEqual(recycler.snapshot()["completed"], 1)
                    self.assertEqual(len(calls), 2)
            finally:
                recycler.stop(1)

    def test_client_uses_official_sms_activate_endpoint_without_leaking_key(self):
        calls = []

        def get(url, **kwargs):
            calls.append((url, kwargs))
            return Response("ACCESS_BALANCE:12.5")

        client = HeroSmsClient({"api_key": "secret-key", "service": "dr", "country": "4"}, request_get=get)
        self.assertEqual(client.get_balance(), 12.5)
        self.assertEqual(calls[0][0], HERO_SMS_API_URL)
        self.assertEqual(calls[0][1]["params"], {"action": "getBalance", "api_key": "secret-key"})
        self.assertNotIn("secret-key", repr(public_hero_sms_config({"api_key": "secret-key"})))

    def test_inventory_and_activation_follow_provider_protocol(self):
        calls = []

        def get(_url, **kwargs):
            calls.append(kwargs["params"])
            action = kwargs["params"]["action"]
            if action == "getPrices":
                return Response(payload={"4": {"dr": {"cost": 0.08, "count": 30}}})
            if action == "getNumberV2":
                return Response(payload={
                    "activationId": "a-1", "phoneNumber": "639123456789",
                    "activationCost": 0.08, "currency": 840,
                })
            if action == "getStatus":
                return Response("STATUS_OK:Your code is 123456")
            return Response("ACCESS_READY")

        client = HeroSmsClient({
            "api_key": "key", "service": "dr", "country": "4", "max_price": 0.1,
        }, request_get=get)
        self.assertEqual(client.get_countries()[0]["name"], "菲律宾")
        activation = client.rent_number()
        self.assertEqual(activation.phone_number, "+639123456789")
        self.assertEqual(activation.currency, "USD")
        self.assertEqual(client.wait_code("a-1", timeout=20), "123456")
        client.finish("a-1")
        self.assertEqual(calls[1]["maxPrice"], 0.1)
        self.assertEqual(calls[-1]["status"], 6)

    def test_services_and_unrestricted_country_choose_lowest_price(self):
        calls = []

        def get(_url, **kwargs):
            calls.append(kwargs["params"])
            action = kwargs["params"]["action"]
            if action == "getServicesList":
                return Response(payload={"status": "success", "services": [
                    {"code": "go", "name": "Google"},
                    {"code": "dr", "name": "OpenAI"},
                ]})
            if action == "getPrices":
                return Response(payload={
                    "4": {"dr": {"cost": 0.08, "count": 30}},
                    "52": {"dr": {"cost": 0.03, "count": 2}},
                    "191": {"dr": {"cost": 0.05, "count": 1}},
                })
            if action == "getNumberV2":
                return Response(payload={
                    "activationId": "a-2", "phoneNumber": "66123456789",
                    "activationCost": 0.03, "currency": 840,
                })
            raise AssertionError(action)

        client = HeroSmsClient({
            "api_key": "key", "service": "dr", "country": "any", "max_price": 0.06,
        }, request_get=get)
        self.assertEqual([item["code"] for item in client.get_services()], ["go", "dr"])
        activation = client.rent_number()
        self.assertEqual(activation.country, "52")
        purchase = next(item for item in calls if item["action"] == "getNumberV2")
        self.assertEqual(purchase["country"], "52")
        self.assertEqual(purchase["maxPrice"], 0.06)

    def test_secret_store_is_json_only_atomic_and_blank_input_preserves_key(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "hero_sms_config.json"
            with patch.object(app, "HERO_SMS_CONFIG_STORE", path):
                saved = app.save_hero_sms_config({
                    "enabled": True, "api_key": "first-secret", "service": "dr",
                    "country": "4", "max_price": 0.1, "max_attempts": 4, "timeout": 180,
                })
                self.assertEqual(saved["api_key"], "first-secret")
                self.assertEqual(json.loads(path.read_text(encoding="utf-8"))["api_key"], "first-secret")
                response = app.api_hero_sms_config_save(app.HeroSmsConfigPayload(
                    enabled=True, api_key="", service="dr", country="52",
                    max_price=0.2, max_attempts=3, timeout=180,
                ))
                payload = json.loads(response.body)
                self.assertTrue(payload["config"]["api_key_saved"])
                self.assertNotIn("first-secret", response.body.decode("utf-8"))
                self.assertEqual(app.load_hero_sms_config()["country"], "52")

    def test_enabling_without_a_saved_key_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary, patch.object(
            app, "HERO_SMS_CONFIG_STORE", Path(temporary) / "hero_sms_config.json",
        ):
            with self.assertRaises(HTTPException) as caught:
                app.api_hero_sms_config_save(app.HeroSmsConfigPayload(
                    enabled=True, api_key="", service="dr", country="4",
                    max_price=0, max_attempts=3, timeout=180,
                ))
        self.assertEqual(caught.exception.status_code, 400)

    def test_sidebar_removes_retired_sms_and_adds_sold_library(self):
        html = (Path(__file__).resolve().parents[1] / "web/index.html").read_text(encoding="utf-8")
        self.assertIn('id="account-library-toggle"', html)
        self.assertIn('id="account-library-subnav" hidden', html)
        self.assertEqual(html.count('data-tab="plus-library"'), 1)
        self.assertLess(html.index('data-tab="accounts"'), html.index('data-tab="plus-library"'))
        self.assertIn('data-tab="sold-library"', html)
        self.assertLess(html.index('data-tab="sold-library"'), html.index('data-tab="pool"'))
        self.assertIn('id="tab-sold-library"', html)
        self.assertNotIn('data-tab="sms-config"', html)
        self.assertNotIn('id="tab-sms-config"', html)
        self.assertNotIn('/assets/sms-config.js', html)
        self.assertNotIn('id="hero-sms-api-key"', html)

    def test_unused_number_waits_two_minutes_then_confirms_cancellation(self):
        calls = []
        clock = [0.0]
        events = []

        def get(_url, **kwargs):
            calls.append(dict(kwargs["params"]))
            return Response("ACCESS_CANCEL")

        def advance(seconds):
            clock[0] += float(seconds)

        client = HeroSmsClient(
            {"api_key": "key", "service": "dr", "country": "4"},
            request_get=get,
        )
        with patch.object(hero_sms.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(hero_sms.time, "sleep", side_effect=advance):
            result = client.cancel_and_confirm(
                "activation-unused",
                rented_at=0.0,
                progress=events.append,
            )

        self.assertTrue(result["cancelled"])
        self.assertGreaterEqual(clock[0], 120.0)
        self.assertEqual(calls[-1]["status"], 8)
        self.assertTrue(any(event["event"] == "cancel_wait" for event in events))
        self.assertEqual(events[-1]["event"], "cancelled")

    def test_transient_cancel_error_is_retried_and_verified(self):
        calls = []
        clock = [120.0]

        def get(_url, **kwargs):
            params = dict(kwargs["params"])
            calls.append(params)
            if params["action"] == "setStatus" and sum(
                call["action"] == "setStatus" for call in calls
            ) == 1:
                raise hero_sms.requests.Timeout("temporary")
            if params["action"] == "getStatus":
                return Response("STATUS_WAIT_CODE")
            return Response("ACCESS_CANCEL")

        client = HeroSmsClient(
            {"api_key": "key", "service": "dr", "country": "4"},
            request_get=get,
        )
        with patch.object(hero_sms.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(
                    hero_sms.time, "sleep",
                    side_effect=lambda seconds: clock.__setitem__(0, clock[0] + float(seconds)),
                ):
            result = client.cancel_and_confirm("activation-retry", rented_at=0.0)

        self.assertTrue(result["cancelled"])
        self.assertEqual(result["attempts"], 2)
        self.assertEqual(result["provider_errors"], 1)

    def test_registration_add_phone_step_is_completed_through_hero_sms(self):
        class Activation:
            activation_id = "activation-1"
            phone_number = "+639123456789"
            country = "4"
            price = 0.08
            currency = "USD"

        class Client:
            def __init__(self, fail_finish=False):
                self.finished = []
                self.cancelled = []
                self.fail_finish = fail_finish

            def rent_number(self):
                return Activation()

            def wait_code(self, *_args, **_kwargs):
                return "123456"

            def finish(self, activation_id):
                self.finished.append(activation_id)
                if self.fail_finish:
                    raise RuntimeError("provider finish unavailable")

            def cancel(self, activation_id):
                self.cancelled.append(activation_id)

            def cancel_and_confirm(self, activation_id, **_kwargs):
                self.cancelled.append(activation_id)
                return {"cancelled": True, "response": "ACCESS_CANCEL"}

        class HttpResponse(Response):
            def __init__(self, payload):
                super().__init__(payload=payload, status=200)

        class Session:
            def __init__(self):
                self.calls = []

            def post(self, url, **kwargs):
                self.calls.append((url, kwargs))
                if url.endswith("phone-otp/validate"):
                    return HttpResponse({"continue_url": "https://chatgpt.com/api/auth/callback/openai?code=ok"})
                return HttpResponse({})

        client = Client()
        registrar = protocol.PlatformRegistrar.__new__(protocol.PlatformRegistrar)
        registrar.session = Session()
        registrar.phone_verification_meta = {}
        registrar._phone_headers = lambda _referer: {}
        token = protocol._SMS_CONFIG.set({
            "enabled": True, "api_key": "secret", "service": "dr",
            "country": "4", "max_attempts": 2, "timeout": 20,
        })
        try:
            with patch("hero_sms.HeroSmsClient", return_value=client), \
                    patch.object(protocol, "step"):
                next_url = registrar._complete_add_phone("https://auth.openai.com/add-phone", 1)
        finally:
            protocol._SMS_CONFIG.reset(token)
        self.assertIn("/api/auth/callback/openai", next_url)
        self.assertEqual(client.finished, ["activation-1"])
        self.assertEqual(client.cancelled, [])
        self.assertEqual(registrar.phone_verification_meta["phone_status"], "verified")
        finish_failed = Client(fail_finish=True)
        registrar_after_remote_success = protocol.PlatformRegistrar.__new__(protocol.PlatformRegistrar)
        registrar_after_remote_success.session = Session()
        registrar_after_remote_success.phone_verification_meta = {}
        registrar_after_remote_success._phone_headers = lambda _referer: {}
        token = protocol._SMS_CONFIG.set({
            "enabled": True, "api_key": "secret", "service": "dr",
            "country": "4", "max_attempts": 2, "timeout": 20,
        })
        try:
            with patch("hero_sms.HeroSmsClient", return_value=finish_failed), \
                    patch.object(protocol, "step"):
                next_url = registrar_after_remote_success._complete_add_phone(
                    "https://auth.openai.com/add-phone", 1,
                )
        finally:
            protocol._SMS_CONFIG.reset(token)
        self.assertIn("/api/auth/callback/openai", next_url)
        self.assertEqual(finish_failed.finished, ["activation-1"])
        self.assertEqual(finish_failed.cancelled, [])
        self.assertEqual(
            registrar_after_remote_success.phone_verification_meta["phone_status"],
            "verified",
        )
        self.assertEqual(
            protocol._registration_auth_step({"final_url": "https://auth.openai.com/add-phone"})[0],
            "add_phone",
        )

    def test_no_code_number_is_queued_for_recycle_before_failure(self):
        class Activation:
            activation_id = "activation-no-code"
            phone_number = "+639123456789"
            country = "4"
            price = 0.08
            currency = "USD"

        class Client:
            def __init__(self):
                self.last_wait_diagnostic = {
                    "last_status": "STATUS_WAIT_CODE", "poll_count": 48,
                    "resent": True,
                }
                self.cancelled = []

            def rent_number(self):
                return Activation()

            def wait_code(self, *_args, **_kwargs):
                return ""

        client = Client()
        registrar = protocol.PlatformRegistrar.__new__(protocol.PlatformRegistrar)
        registrar.session = type("Session", (), {
            "post": lambda _self, _url, **_kwargs: Response(payload={}, status=200),
        })()
        registrar.phone_verification_meta = {}
        registrar._phone_headers = lambda _referer: {}
        token = protocol._SMS_CONFIG.set({
            "enabled": True, "api_key": "secret", "service": "dr",
            "country": "4", "max_attempts": 1, "timeout": 30,
        })
        try:
            with patch("hero_sms.HeroSmsClient", return_value=client), \
                    patch("hero_sms.queue_hero_sms_cancellation") as queue_cancel, \
                    patch.object(protocol, "step"):
                with self.assertRaisesRegex(RuntimeError, "号码已进入后台回收队列"):
                    registrar._complete_add_phone("https://auth.openai.com/add-phone", 1)
        finally:
            protocol._SMS_CONFIG.reset(token)
        queue_cancel.assert_called_once()
        self.assertEqual(
            queue_cancel.call_args.args[0],
            "activation-no-code",
        )

    def test_number_switch_does_not_wait_for_background_recycle(self):
        class Activation:
            country = "4"
            price = 0.08
            currency = "USD"

            def __init__(self, number):
                self.activation_id = f"activation-{number}"
                self.phone_number = f"+6391234567{number:02d}"

        class Client:
            service = "dr"

            def __init__(self):
                self.rent_count = 0
                self.last_wait_diagnostic = {
                    "last_status": "STATUS_WAIT_CODE", "poll_count": 10,
                    "resent": False,
                }
                self.finished = []

            def rent_number(self):
                self.rent_count += 1
                return Activation(self.rent_count)

            def wait_code(self, *_args, **_kwargs):
                return "" if self.rent_count == 1 else "123456"

            def finish(self, activation_id):
                self.finished.append(activation_id)

        client = Client()
        registrar = protocol.PlatformRegistrar.__new__(protocol.PlatformRegistrar)
        registrar.session = type("Session", (), {
            "post": lambda _self, _url, **_kwargs: Response(
                payload={"continue_url": "https://chatgpt.com/api/auth/callback/openai?code=ok"},
                status=200,
            ),
        })()
        registrar.phone_verification_meta = {}
        registrar._phone_headers = lambda _referer: {}
        token = protocol._SMS_CONFIG.set({
            "enabled": True, "api_key": "secret", "service": "dr",
            "country": "4", "max_attempts": 2, "timeout": 30,
        })
        try:
            with patch("hero_sms.HeroSmsClient", return_value=client), \
                    patch("hero_sms.queue_hero_sms_cancellation") as queue_cancel, \
                    patch.object(protocol, "step"):
                next_url = registrar._complete_add_phone(
                    "https://auth.openai.com/add-phone", 1,
                )
        finally:
            protocol._SMS_CONFIG.reset(token)
        self.assertIn("/api/auth/callback/openai", next_url)
        self.assertEqual(client.rent_count, 2)
        self.assertEqual(client.finished, ["activation-2"])
        queue_cancel.assert_called_once()
        self.assertEqual(queue_cancel.call_args.args[0], "activation-1")
        self.assertEqual(registrar.phone_verification_meta["sms_country_name"], "菲律宾")
        self.assertEqual(registrar.phone_verification_meta["sms_price"], 0.08)

    def test_prewarmed_number_disables_short_resend_and_confirms_cancel_before_switch(self):
        activation = HeroSmsActivation(
            activation_id="activation-prewarmed",
            phone_number="+639123456789",
            country="4",
            price=0.03,
        )
        now_monotonic = time.monotonic()
        now_epoch = time.time()
        lease = HeroSmsPrewarmLease(
            activation=activation,
            rented_at_monotonic=now_monotonic - 130,
            rented_at_epoch=now_epoch - 130,
            ready_at_monotonic=now_monotonic - 5,
            ready_at_epoch=now_epoch - 5,
        )

        class Pool:
            def acquire(self, **_kwargs):
                return lease

        class Client:
            def __init__(self):
                self.wait_kwargs = {}
                self.cancel_kwargs = {}

            def rent_number(self):
                raise AssertionError("预热模式不应重复购买号码")

            def wait_code(self, _activation_id, **kwargs):
                self.wait_kwargs = dict(kwargs)
                return ""

            def cancel_and_confirm(self, _activation_id, **kwargs):
                self.cancel_kwargs = dict(kwargs)
                return {"cancelled": True, "response": "ACCESS_CANCEL"}

        client = Client()
        registrar = protocol.PlatformRegistrar.__new__(protocol.PlatformRegistrar)
        registrar.session = type("Session", (), {
            "post": lambda _self, _url, **_kwargs: Response(payload={}, status=200),
        })()
        registrar.phone_verification_meta = {}
        registrar._phone_headers = lambda _referer: {}
        token = protocol._SMS_CONFIG.set({
            "enabled": True,
            "api_key": "secret",
            "service": "dr",
            "country": "4",
            "max_attempts": 1,
            "timeout": 30,
            "_prewarm_pool": Pool(),
        })
        try:
            with patch("hero_sms.HeroSmsClient", return_value=client), patch(
                "hero_sms.queue_hero_sms_cancellation",
            ) as queue_cancel, patch.object(protocol, "step"):
                with self.assertRaisesRegex(RuntimeError, "已用尽 1 次尝试"):
                    registrar._complete_add_phone("https://auth.openai.com/add-phone", 1)
        finally:
            protocol._SMS_CONFIG.reset(token)

        self.assertIsNone(client.wait_kwargs["resend"])
        self.assertEqual(client.cancel_kwargs["confirmation_timeout"], 5.0)
        queue_cancel.assert_not_called()

    def test_credential_login_can_continue_into_phone_authorization(self):
        seen = {}

        class Registrar:
            def __init__(self, _proxy, *, fingerprint=None, device_id=None):
                self.fingerprint = dict(fingerprint or protocol.DEFAULT_BROWSER_FINGERPRINT)
                self.device_id = device_id or "device-test"
                self.phone_verification_meta = {
                    "sms_provider": "HeroSMS",
                    "sms_country": "4",
                    "phone_status": "verified",
                }

            def log_network_exit(self, _index):
                return None

            def login_with_password_totp(self, email, password, totp_secret, index, **_kwargs):
                seen["login"] = (email, password, totp_secret, index)
                seen["silent_log"] = protocol._SILENT_LOG.get()
                return {
                    "credential_login_method": "password_totp",
                    "access_token": "access-result",
                    "account_id": "account-result",
                }

            def confirm_phone_requirement_after_login(self, email, password, index):
                seen["sms_config"] = dict(protocol._SMS_CONFIG.get() or {})
                seen["confirm"] = (email, password, index)
                return "verified", {"refresh_token": "refresh-result"}

            def close(self):
                return None

        with patch.object(protocol, "PlatformRegistrar", Registrar), patch.object(protocol, "log"):
            result = protocol.login_with_password_totp_one(
                7,
                email="batch@example.com",
                password="password-value",
                totp_secret="JBSWY3DPEHPK3PXP",
                fingerprint=dict(protocol.DEFAULT_BROWSER_FINGERPRINT),
                sms_config={"enabled": True, "api_key": "provider-key"},
                confirm_phone=True,
                require_password_method=True,
                silent_log=True,
            )

        self.assertEqual(seen["login"][0], "batch@example.com")
        self.assertEqual(seen["confirm"][2], 7)
        self.assertEqual(seen["sms_config"]["api_key"], "provider-key")
        self.assertTrue(seen["silent_log"])
        self.assertTrue(result["phone_verified"])
        self.assertEqual(result["phone_verification_status"], "verified")
        self.assertEqual(result["refresh_token"], "refresh-result")
        self.assertIsNone(protocol._SMS_CONFIG.get())
        self.assertFalse(protocol._SILENT_LOG.get())


if __name__ == "__main__":
    unittest.main()
