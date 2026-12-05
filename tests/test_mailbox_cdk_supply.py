"""CDK mailbox persistence and registration quantity modes stay offline-testable."""
from __future__ import annotations

import io
import asyncio
import hashlib
import json
import sys
import tempfile
import threading
import time
import unittest
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

import app
from common.mailbox_cdk_supply import MailboxCDKSupply, SupplyError, YumihubClient, parse_codes, parse_delivery
from fastapi import HTTPException


CODE = "AAAA-BBBB-CCCC-DDDD"
SECOND = "EEEE-FFFF-GGGG-HHHH"
EMAIL = "new@example.invalid"
LINK = "https://card-redeem.yumihub.online/api/mailbox/private-pickup"


def delivery_archive(email=EMAIL, link=LINK):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as output:
        output.writestr("accounts.txt", email + "----" + link)
    return stream.getvalue()


def delivery_archive_many():
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as output:
        output.writestr("first.txt", EMAIL + "----" + LINK)
        output.writestr("second.txt", "second@example.invalid----" + LINK + "/second")
    return stream.getvalue()


class EffectiveMailboxConfigTests(unittest.TestCase):
    def test_imported_icloud_is_usable_when_yaml_list_is_empty_or_has_another_provider(self):
        import mail
        for configured in ([], [{"type": "outlook_token", "enable": False}]):
            with self.subTest(configured=configured), \
                    patch.object(app, "load_engine_config", return_value={"mail": {"providers": list(configured)}}), \
                    patch.object(app, "engine", return_value={}), \
                    patch.object(app, "load_mailbox_store", return_value={"icloud_api": [EMAIL + "----" + LINK]}), \
                    patch.object(app, "load_proxy_store", return_value={"lines": []}), \
                    patch.object(mail, "_load_state", return_value={}), \
                    patch.object(mail, "_known_mailbox_bindings", return_value={}), \
                    patch.object(mail, "reconcile_registered_mailbox_states", return_value=0), \
                    patch.object(mail, "pickup_health_snapshot", return_value={}):
                effective = app.effective_config()
                capacity = mail.count_pool_capacity(effective["mail"], provider_type="icloud_api")
            self.assertIn(mail.split_mailbox_address(EMAIL), capacity["emails"])
            self.assertNotIn(EMAIL, capacity["emails"])
            self.assertGreaterEqual(capacity["available"], 1)

    def test_concurrent_first_access_shares_one_cdk_manager(self):
        instance = object()

        def create(*_args, **_kwargs):
            time.sleep(0.02)
            return instance

        with patch.object(app, "_MAILBOX_CDK_SUPPLY", None), \
                patch.object(app, "engine", return_value={}), \
                patch("common.mailbox_cdk_supply.MailboxCDKSupply", side_effect=create) as factory:
            with ThreadPoolExecutor(max_workers=8) as executor:
                instances = list(executor.map(lambda _index: app.mailbox_cdk_supply(), range(8)))
        self.assertTrue(all(item is instance for item in instances))
        factory.assert_called_once()


class MailboxCDKSupplyTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)

    def test_codes_and_delivery_are_validated_before_import(self):
        self.assertEqual(parse_codes(CODE.lower() + "\n" + CODE), [CODE])
        with self.assertRaises(ValueError):
            parse_codes(CODE + "\nnot a code")
        self.assertEqual(parse_delivery(delivery_archive()), [{"email": EMAIL, "api_key": LINK}])

    def test_saved_card_imports_once_and_public_state_hides_secrets(self):
        client = Mock()
        client.acquire.return_value = delivery_archive()
        importer = Mock(return_value={"added": 1})
        manager = MailboxCDKSupply(self.root / "supply.json", importer,
            client_factory=lambda: client)
        saved = manager.configure(enabled=True, codes=CODE + "\n" + CODE)
        self.assertEqual(saved["added"], 1)
        result = manager.supply_one("default-group")
        self.assertEqual(result["added"], 1)
        importer.assert_called_once_with([{"email": EMAIL, "api_key": LINK}], "default-group")
        public = json.dumps(manager.snapshot())
        self.assertNotIn(CODE, public)
        self.assertNotIn(LINK, public)

    def test_unchanged_public_snapshot_reuses_file_summary(self):
        path = self.root / "supply.json"
        path.write_text(
            json.dumps({"version": 1, "enabled": True, "cards": [
                {"code": CODE, "state": "ready"},
            ]}),
            encoding="utf-8",
        )
        manager = MailboxCDKSupply(path, Mock())
        with patch.object(manager, "_read", wraps=manager._read) as read:
            first = manager.snapshot()
            second = manager.snapshot()
        self.assertEqual(first["ready"], 1)
        self.assertEqual(second["ready"], 1)
        self.assertEqual(read.call_count, 1)

    def test_supplier_confirmed_bad_mailbox_is_replaced_and_reimported(self):
        replacement = "replacement@example.invalid"
        client = Mock()
        client.acquire.return_value = delivery_archive()
        client.after_sale.side_effect = [
            {"results": [{"code": CODE, "ok": True, "scan": {
                "replaceable": 1,
                "items": [{"seq": 1, "email": EMAIL, "state": "replaceable",
                           "pickup_url": LINK}],
            }}]},
            {"results": [{"code": CODE, "ok": True, "replaced_count": 1,
                          "replaced": [{"seq": 1, "email": replacement}],
                          "scan": {"items": [
                              {"seq": 1, "email": EMAIL, "state": "replaceable",
                               "pickup_url": LINK},
                          ]}}], "archive": {"code": CODE}},
        ]
        importer = Mock(side_effect=[{"added": 1}, {"added": 1}])
        manager = MailboxCDKSupply(
            self.root / "supply.json", importer, client_factory=lambda: client,
        )
        manager.configure(enabled=True, codes=CODE)
        manager.supply_one("default-group")

        result = manager.replace_unavailable(EMAIL, "default-group")

        self.assertTrue(result["ok"])
        self.assertEqual(result["replaced"], 1)
        self.assertEqual(result["rows"], [{"email": replacement, "api_key": LINK}])
        self.assertEqual(client.after_sale.call_args_list[0].kwargs["apply"], False)
        self.assertEqual(client.after_sale.call_args_list[1].kwargs["apply"], True)
        self.assertEqual(importer.call_count, 2)
        self.assertEqual(manager.snapshot()["replaced"], 1)
        self.assertEqual(manager.snapshot()["imported"], 2)

    def test_supplier_blocked_mailbox_is_checked_but_never_replaced(self):
        client = Mock()
        client.acquire.return_value = delivery_archive()
        client.after_sale.return_value = {
            "results": [{"code": CODE, "ok": True, "scan": {
                "replaceable": 0,
                "items": [{"seq": 1, "email": EMAIL, "state": "blocked",
                           "block_reason": "邮箱仍可取件", "pickup_url": LINK}],
            }}],
        }
        importer = Mock(return_value={"added": 1})
        manager = MailboxCDKSupply(
            self.root / "supply.json", importer, client_factory=lambda: client,
        )
        manager.configure(enabled=True, codes=CODE)
        manager.supply_one("default-group")

        result = manager.replace_unavailable(EMAIL, "default-group")

        self.assertFalse(result["ok"])
        self.assertEqual(result["kind"], "not_replaceable")
        client.after_sale.assert_called_once()
        self.assertEqual(importer.call_count, 1)

    def test_all_supplier_operations_share_one_request_lane(self):
        factory = Mock()
        manager = MailboxCDKSupply(
            self.root / "supply.json",
            Mock(return_value={"added": 0}),
            client_factory=factory,
        )
        manager.configure(enabled=True, codes=CODE + "\n" + SECOND)
        manager.run_lock.acquire()
        try:
            for operation in (
                lambda: manager.supply_one("default-group"),
                lambda: manager.supply_many("default-group", limit=2),
                lambda: manager.replace_unavailable(EMAIL, "default-group"),
            ):
                with self.subTest(operation=operation), self.assertRaises(SupplyError) as raised:
                    operation()
                self.assertEqual(raised.exception.kind, "busy")
        finally:
            manager.run_lock.release()
        factory.assert_not_called()

    def test_redeem_client_always_clears_environment_and_explicit_proxies(self):
        session = Mock()
        session.proxies = {"http": "http://proxy.example.invalid:8080"}
        client = YumihubClient(session)
        self.assertIs(client.session, session)
        self.assertFalse(session.trust_env)
        self.assertEqual(session.proxies, {})

    def test_graceful_stop_before_redeem_never_submits_a_new_card(self):
        client = YumihubClient(Mock(proxies={}))
        stopped = [False]
        calls = []

        def response(payload):
            value = Mock(ok=True, headers={})
            value.json.return_value = payload
            return value

        def request(method, path, **_kwargs):
            calls.append((method, path))
            if path == "/api/public/redeem-settings":
                return response({"turnstile": {"required": False}})
            if path == "/api/redeem-status-batch":
                stopped[0] = True
                return response({"results": [{"status": "unused"}]})
            raise AssertionError(f"unexpected request after stop: {path}")

        client._request = request
        with self.assertRaises(SupplyError) as raised:
            client.acquire(CODE, "fixture-job", stop_check=lambda: stopped[0])
        self.assertEqual(raised.exception.kind, "stopped")
        self.assertEqual(calls, [
            ("GET", "/api/public/redeem-settings"),
            ("POST", "/api/redeem-status-batch"),
        ])

    def test_unused_card_with_replayed_request_requires_a_new_job_id(self):
        client = YumihubClient(Mock(proxies={}))

        def response(payload, *, ok=True, status=200):
            value = Mock(ok=ok, status_code=status, headers={"Content-Type": "application/json"})
            value.json.return_value = payload
            return value

        client._request = Mock(side_effect=[
            response({"turnstile": {"required": False}}),
            response({"results": [{"code": CODE, "status": "unused"}]}),
            response({"request_replayed": True}, ok=False, status=409),
        ])

        with self.assertRaises(SupplyError) as raised:
            client.acquire(CODE, "stale-job-id")

        self.assertEqual(raised.exception.kind, "replayed_unused")
        self.assertIn("新请求编号", str(raised.exception))

    def test_replayed_unused_card_is_requeued_then_imported_with_new_job_id(self):
        client = Mock()
        client.acquire.side_effect = [
            SupplyError("原请求编号已失效", "replayed_unused"),
            delivery_archive(),
        ]
        importer = Mock(return_value={"added": 1})
        path = self.root / "supply.json"
        manager = MailboxCDKSupply(path, importer, client_factory=lambda: client)
        manager.configure(enabled=True, codes=CODE)
        original_job_id = json.loads(path.read_text(encoding="utf-8"))["cards"][0]["job_id"]

        requeued = manager.supply_one("default-group")
        rotated = json.loads(path.read_text(encoding="utf-8"))["cards"][0]

        self.assertTrue(requeued["requeued"])
        self.assertEqual(rotated["state"], "ready")
        self.assertNotEqual(rotated["job_id"], original_job_id)
        importer.assert_not_called()

        completed = manager.supply_one("default-group")

        self.assertEqual(completed["added"], 1)
        self.assertEqual(client.acquire.call_args_list[0].args[1], original_job_id)
        self.assertEqual(client.acquire.call_args_list[1].args[1], rotated["job_id"])
        self.assertEqual(manager.snapshot()["used"], 1)
        self.assertEqual(manager.snapshot()["pending"], 0)

    def test_exhausted_batch_cards_recover_from_saved_shared_archive(self):
        client = Mock()
        client.confirm_batch_archive.return_value = 1
        importer = Mock(return_value={"added": 0})
        path = self.root / "supply.json"
        manager = MailboxCDKSupply(path, importer, client_factory=lambda: client)
        manager.configure(enabled=True, codes=CODE + "\n" + SECOND)
        batch_job_id = "saved-batch-job"
        state = json.loads(path.read_text(encoding="utf-8"))
        for card in state["cards"]:
            card.update(state="pending", batch_job_id=batch_job_id)
        path.write_text(json.dumps(state), encoding="utf-8")
        archive_dir = self.root / "mailbox_cdk_deliveries"
        archive_dir.mkdir()
        archive_name = "batch-" + hashlib.sha256(batch_job_id.encode()).hexdigest()[:24] + ".bin"
        (archive_dir / archive_name).write_bytes(delivery_archive_many())

        manager.supply_one("default-group")
        manager.supply_one("default-group")

        saved = json.loads(path.read_text(encoding="utf-8"))["cards"]
        self.assertEqual([card["state"] for card in saved], ["complete", "complete"])
        self.assertEqual([card["count"] for card in saved], [1, 1])
        self.assertTrue(all("deliveries" not in card for card in saved))
        self.assertEqual(manager.snapshot()["pending"], 0)
        self.assertEqual(importer.call_count, 2)
        client.acquire.assert_not_called()
        self.assertEqual(client.confirm_batch_archive.call_count, 2)

    def test_exhausted_card_requires_matching_saved_batch_archive(self):
        client = YumihubClient(Mock(proxies={}))
        response = Mock(ok=True)
        response.json.return_value = {"results": [{
            "code": CODE, "kind": "delivery", "status": "download_limit_reached",
            "archive_id": "supplier-archive", "redeemed_at": 123456,
            "archive_account_count": 2, "account_count": 1,
        }]}
        client._request = Mock(return_value=response)

        self.assertEqual(client.confirm_batch_archive(CODE, 2), 1)
        with self.assertRaises(SupplyError) as raised:
            client.confirm_batch_archive(CODE, 1)
        self.assertEqual(raised.exception.kind, "manual_review")

    def test_card_needing_manual_review_does_not_block_next_ready_card(self):
        client = Mock()
        client.acquire.side_effect = [
            SupplyError("下载次数已用尽", "manual_review"),
            delivery_archive(),
        ]
        manager = MailboxCDKSupply(
            self.root / "supply.json", Mock(return_value={"added": 1}),
            client_factory=lambda: client,
        )
        manager.configure(enabled=True, codes=CODE + "\n" + SECOND)

        with self.assertRaises(SupplyError):
            manager.supply_one("default-group")
        self.assertEqual(manager.snapshot()["review"], 1)
        self.assertEqual(manager.supply_one("default-group")["added"], 1)
        self.assertEqual(manager.snapshot()["ready"], 0)

    def test_small_batch_uses_one_status_and_one_redeem_request(self):
        session = Mock()
        session.proxies = {}

        def response(*, payload=None, content=b"", headers=None, status=200):
            value = Mock(
                ok=200 <= status < 300,
                status_code=status,
                content=content,
                headers=headers or {},
            )
            value.json.return_value = payload
            return value

        session.request.side_effect = [
            response(payload={"turnstile": {"required": False}}),
            response(payload={"results": [
                {"code": CODE, "status": "unused"},
                {"code": SECOND, "status": "unused"},
            ]}),
            response(
                content=delivery_archive_many(),
                headers={
                    "Content-Type": "application/zip",
                    "X-Redemption-Success-Count": "2",
                    "X-Redemption-Deferred-Count": "0",
                    "X-Redemption-Failure-Count": "0",
                    "X-Redemption-Already-Used-Count": "0",
                },
            ),
        ]
        client = YumihubClient(session)
        result = client.acquire_many([CODE, SECOND], "batch-job")
        self.assertTrue(result["confirmed_all"])
        self.assertEqual(result["redeemed_codes"], [CODE, SECOND])
        self.assertEqual(len(parse_delivery(result["redeemed_payload"])), 2)
        paths = [call.args[1].removeprefix("https://card-redeem.yumihub.online") for call in session.request.call_args_list]
        self.assertEqual(paths, [
            "/api/public/redeem-settings",
            "/api/redeem-status-batch",
            "/api/redeem-batch",
        ])

    def test_reserve_worker_can_import_a_small_card_batch(self):
        client = Mock()
        client.acquire_many.return_value = {
            "deliveries": {},
            "invalid": [],
            "pending": [],
            "redeemed_codes": [CODE, SECOND],
            "redeemed_payload": delivery_archive_many(),
            "confirmed_all": True,
        }
        importer = Mock(return_value={"added": 2})
        manager = MailboxCDKSupply(
            self.root / "supply.json",
            importer,
            client_factory=lambda: client,
        )
        manager.configure(enabled=True, codes=CODE + "\n" + SECOND)
        result = manager.supply_many("default-group", limit=2)
        self.assertEqual(result["cards"], 2)
        self.assertEqual(result["received"], 2)
        self.assertEqual(result["added"], 2)
        self.assertEqual(manager.snapshot()["used"], 2)
        importer.assert_called_once()

    def test_batch_refill_is_hard_capped_at_twenty_cards(self):
        codes = [f"CARD-{index:04d}-FIXTURE" for index in range(25)]
        client = Mock()

        def acquire_many(selected, _job_id, **_kwargs):
            return {
                "deliveries": {},
                "invalid": list(selected),
                "pending": [],
                "redeemed_codes": [],
                "redeemed_payload": None,
                "confirmed_all": True,
            }

        client.acquire_many.side_effect = acquire_many
        manager = MailboxCDKSupply(
            self.root / "supply.json",
            Mock(return_value={"added": 0}),
            client_factory=lambda: client,
        )
        manager.configure(enabled=True, codes="\n".join(codes))
        result = manager.supply_many("default-group", limit=1_000_000)
        self.assertEqual(result["cards"], 20)
        self.assertEqual(len(client.acquire_many.call_args.args[0]), 20)
        self.assertEqual(manager.snapshot()["ready"], 5)


class RegistrationQuantityModeTests(unittest.TestCase):
    def setUp(self):
        self.job = app.JobState()
        self.engine = {"count_pool_capacity": Mock(return_value={"available": 4, "total": 6})}
        self.manager = Mock()
        self.manager.can_refill.return_value = False
        self.manager.snapshot.return_value = {"enabled": False, "ready": 0, "pending": 0}
        self.started = []
        self.patchers = [
            patch.object(app, "JOB", self.job),
            patch.object(app, "engine_or_none", return_value=self.engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=self.manager),
            patch.object(app, "start_job", side_effect=lambda params: self.started.append(params)),
        ]
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    def start(self, **values):
        body = app.StartRequest(total=values.pop("total", 2), concurrency=values.pop("concurrency", 2), **values)
        return app.api_register_start(body)

    def test_fixed_mode_keeps_requested_total_and_requires_capacity(self):
        self.start(quantity_mode="fixed", total=3)
        self.assertEqual(self.started[0]["total"], 3)
        self.assertFalse(self.started[0]["_mailbox_cdk_refill"])
        self.engine["count_pool_capacity"].return_value = {"available": 1, "total": 6}
        with self.assertRaises(HTTPException) as raised:
            self.start(quantity_mode="fixed", total=3)
        self.assertEqual(raised.exception.status_code, 400)

    def test_start_without_cdk_refill_does_not_read_supply_store(self):
        self.start(quantity_mode="unlimited", cdk_auto_refill=False)
        self.manager.snapshot.assert_not_called()
        self.manager.can_refill.assert_not_called()

    def test_existing_traffic_breaker_is_reported_before_registration(self):
        breaker = Mock()
        breaker.is_tripped.return_value = True
        breaker.snapshot.return_value = {"reason": "fixture traffic exhausted"}
        with patch.object(app, "TRAFFIC_BREAKER", breaker):
            with self.assertRaises(HTTPException) as raised:
                self.start(quantity_mode="unlimited", cdk_auto_refill=False)
        self.assertEqual(raised.exception.status_code, 409)
        self.assertIn("fixture traffic exhausted", raised.exception.detail)

    def test_production_start_uses_recent_background_capacity(self):
        self.engine.update({
            "query_account_public_page": Mock(),
            "load_mailbox_account_public_views": Mock(),
        })
        with patch.object(app, "_STATUS_METRICS_CACHE", {
            "pool": {"available": 3, "total": 6, "total_slots": 6},
        }), patch.object(app, "_STATUS_METRICS_UPDATED_AT", time.monotonic()):
            self.start(quantity_mode="unlimited", cdk_auto_refill=False)
        self.engine["count_pool_capacity"].assert_not_called()
        self.assertEqual(self.started[0]["_pool_available"], 3)

    def test_production_start_fails_fast_while_capacity_is_loading(self):
        self.engine.update({
            "query_account_public_page": Mock(),
            "load_mailbox_account_public_views": Mock(),
        })
        with patch.object(app, "_STATUS_METRICS_CACHE", {}), \
                patch.object(app, "_STATUS_METRICS_UPDATED_AT", 0.0), \
                patch.object(app, "_STATUS_METRICS_REFRESHING", True):
            with self.assertRaises(HTTPException) as raised:
                self.start(quantity_mode="unlimited", cdk_auto_refill=False)
        self.assertEqual(raised.exception.status_code, 503)
        self.engine["count_pool_capacity"].assert_not_called()

    def test_fixed_shortage_queues_cdk_refill(self):
        self.engine["count_pool_capacity"].return_value = {"available": 1, "total": 6}
        self.manager.snapshot.return_value = {"enabled": True, "ready": 1, "pending": 0}
        self.start(quantity_mode="fixed", total=3)
        self.assertTrue(self.started[0]["_mailbox_cdk_refill"])
        self.assertEqual(self.started[0]["_requested_total"], 3)

    def test_unlimited_mode_uses_pool_total_and_refills_first_when_enabled(self):
        self.start(quantity_mode="unlimited", total=99)
        self.assertEqual(self.started[0]["total"], 4)
        self.assertEqual(self.started[0]["_requested_total"], 0)
        self.manager.snapshot.return_value = {"enabled": True, "ready": 1, "pending": 0}
        self.start(quantity_mode="unlimited", total=99)
        self.assertTrue(self.started[1]["_mailbox_cdk_refill"])

    def test_unlimited_mode_stays_running_when_enabled_cdk_queue_is_temporarily_empty(self):
        self.engine["count_pool_capacity"].return_value = {"available": 0, "total": 6}
        self.manager.can_refill.return_value = False
        self.manager.snapshot.return_value = {"enabled": True, "ready": 0, "pending": 0}
        self.start(quantity_mode="unlimited", total=99, cdk_auto_refill=True)
        self.assertTrue(self.started[0]["_mailbox_cdk_refill"])
        self.assertEqual(self.started[0]["total"], 1)


class RegistrationCDKPreparationTests(unittest.TestCase):
    def setUp(self):
        self.job = app.JobState()
        self.job.reset({"total": 1, "concurrency": 5})
        self.available = 1
        self.manager = Mock()
        self.manager.can_refill.side_effect = lambda: self.manager.supply_one.call_count < 2
        self.manager.supply_one.side_effect = self.add_supply
        self.engine = {"count_pool_capacity": lambda *_args, **_kwargs: {
            "available": self.available, "total": self.available,
        }}
        self.patchers = [
            patch.object(app, "JOB", self.job),
            patch.object(app, "engine", return_value=self.engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=self.manager),
        ]
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    def add_supply(self, *_args, **_kwargs):
        self.available += 2
        return {"added": 2}

    def test_preparation_refills_only_to_the_next_round_target(self):
        params = {"quantity_mode": "unlimited", "total": 1, "concurrency": 5}
        result = app._prepare_registration_mailbox_supply(params, "default-group", target=5)
        self.assertEqual(self.manager.supply_one.call_count, 2)
        self.assertEqual(result["available"], 5)
        self.assertEqual(result["target"], 5)
        self.assertEqual(params["total"], 1)

    def test_fixed_preparation_stops_as_soon_as_requested_capacity_exists(self):
        params = {"quantity_mode": "fixed", "total": 3, "_requested_total": 3, "concurrency": 5}
        result = app._prepare_registration_mailbox_supply(params, "default-group", target=3)
        self.assertEqual(self.manager.supply_one.call_count, 1)
        self.assertEqual(result["available"], 3)

    def test_graceful_stop_returns_without_redeeming_another_card(self):
        self.job.drain_requested = True
        result = app._prepare_registration_mailbox_supply(
            {"quantity_mode": "unlimited", "total": 1, "concurrency": 5},
            "default-group",
            target=5,
        )
        self.manager.supply_one.assert_not_called()
        self.assertTrue(result["stopped"])
        self.assertEqual(result["available"], 1)

    def test_transient_supply_error_is_retryable_and_does_not_block_the_run(self):
        self.manager.supply_one.side_effect = SupplyError(
            "temporary status lookup failure",
            "rate_limited",
            retry_after=7,
        )
        result = app._prepare_registration_mailbox_supply(
            {"quantity_mode": "unlimited", "total": 1, "concurrency": 5},
            "default-group",
            target=5,
        )
        self.assertTrue(result["retryable"])
        self.assertFalse(result["blocked"])
        self.assertEqual(result["error_kind"], "rate_limited")
        self.assertEqual(result["retry_after"], 7)


class RegistrationCDKRollingBatchTests(unittest.TestCase):
    def test_fixed_job_does_not_redeem_spare_cdks_after_all_slots_launch(self):
        job = app.JobState()
        params = {
            "quantity_mode": "fixed",
            "total": 10,
            "_requested_total": 10,
            "concurrency": 10,
            "_mailbox_cdk_refill": True,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [10]
        manager = Mock()
        manager.snapshot.return_value = {"enabled": True, "ready": 100, "pending": 0}

        def capacity(*_args, **_kwargs):
            return {"available": available[0], "total": available[0]}

        async def register(_config, **kwargs):
            available[0] -= kwargs["total"]
            for index in range(1, kwargs["total"] + 1):
                email = f"fixed-{index}@example.invalid"
                kwargs["task_event"](
                    index, "running", email=email,
                    step=f"邮箱创建完成[iCloud Pool]: {email}",
                )
            # Let the supply monitor observe the empty pool while all fixed
            # slots are already dispatched.
            await asyncio.sleep(0.35)
            rows = []
            for index in range(1, kwargs["total"] + 1):
                email = f"fixed-{index}@example.invalid"
                kwargs["task_event"](index, "success", email=email, step="注册完成")
                rows.append({"email": email})
            return rows

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patchers = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="default-group"),
        ]
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

        asyncio.run(app._run_job_async(params))

        manager.supply_one.assert_not_called()
        manager.supply_many.assert_not_called()
        self.assertEqual(job.params["mailbox_reserve_target"], 0)
        self.assertEqual(job.success, 10)

    def test_fixed_mode_refills_and_registers_in_concurrency_sized_rounds(self):
        job = app.JobState()
        params = {
            "quantity_mode": "fixed",
            "total": 40,
            "_requested_total": 40,
            "concurrency": 20,
            "_mailbox_cdk_refill": True,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [10]
        manager = Mock()
        manager.can_refill.side_effect = lambda: manager.supply_one.call_count < 3
        supply_threads = []

        def supply(*_args, **_kwargs):
            supply_threads.append(threading.current_thread().name)
            available[0] += 10
            return {"added": 10}

        manager.supply_one.side_effect = supply
        calls = []

        def capacity(*_args, **_kwargs):
            return {"available": available[0], "total": available[0]}

        async def register(_config, **kwargs):
            total = kwargs["total"]
            calls.append(total)
            available[0] -= total
            for index in range(1, total + 1):
                kwargs["task_event"](index, "success", email=f"round-{len(calls)}-{index}@example.invalid")
            return [{"email": f"result-{len(calls)}-{index}@example.invalid"} for index in range(total)]

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patchers = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="default-group"),
        ]
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

        asyncio.run(app._run_job_async(params))

        # Registration consumes whatever stock is already available. The
        # independent mailbox monitor keeps the ten-address reserve filled;
        # the registration coroutine never waits to build a concurrency-sized
        # CDK batch before it starts or replaces a finished slot.
        self.assertEqual(calls, [10, 10, 10, 10])
        self.assertEqual(manager.supply_one.call_count, 3)
        self.assertTrue(supply_threads)
        self.assertEqual(set(supply_threads), {"mailbox-cdk-supply-monitor"})
        self.assertEqual(job.total, 40)
        self.assertEqual(job.success, 40)
        self.assertEqual(sorted(job.tasks), list(range(1, 41)))

    def test_unlimited_mode_replaces_each_finished_slot_without_waiting_for_the_round(self):
        job = app.JobState()
        params = {
            "quantity_mode": "unlimited",
            "total": 1,
            "concurrency": 3,
            "_mailbox_cdk_refill": True,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [3]
        manager = Mock()
        manager.can_refill.side_effect = lambda: manager.supply_one.call_count < 2

        def supply(*_args, **_kwargs):
            available[0] += 1
            return {"added": 1}

        manager.supply_one.side_effect = supply
        calls: list[tuple[int, float]] = []
        completed: dict[str, float] = {}

        def capacity(*_args, **_kwargs):
            return {"available": available[0], "total": available[0]}

        async def register(_config, **kwargs):
            total = kwargs["total"]
            call_number = len(calls) + 1
            calls.append((total, time.monotonic()))
            available[0] -= total

            async def finish(local_index: int, delay: float):
                email = f"call-{call_number}-{local_index}@example.invalid"
                kwargs["task_event"](
                    local_index, "running", email=email,
                    step=f"邮箱创建完成[fixture]: {email}",
                )
                await asyncio.sleep(delay)
                kwargs["task_event"](local_index, "success", email=email, step="注册完成")
                completed[email] = time.monotonic()
                if len(completed) >= 5:
                    # Unlimited mode intentionally stays alive even after the
                    # currently saved CDKs are exhausted; this models the
                    # operator's graceful-stop request after the assertion
                    # target has been reached.
                    job.drain_requested = True
                return {"email": email}

            delays = [0.02, 0.20, 0.25] if total == 3 else [0.02]
            return await asyncio.gather(*(
                finish(index, delays[index - 1]) for index in range(1, total + 1)
            ))

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patchers = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="default-group"),
        ]
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

        asyncio.run(app._run_job_async(params))

        self.assertEqual([total for total, _started in calls], [3, 1, 1])
        self.assertLess(calls[1][1], completed["call-1-2@example.invalid"])
        self.assertEqual(manager.supply_one.call_count, 2)
        self.assertEqual(job.total, 5)
        self.assertEqual(job.success, 5)
        self.assertEqual(sorted(job.tasks), list(range(1, 6)))

    def test_unlimited_mode_keeps_running_after_transient_cdk_failure(self):
        job = app.JobState()
        params = {
            "quantity_mode": "unlimited",
            "total": 13,
            "concurrency": 100,
            "_mailbox_cdk_refill": True,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [13]
        supply_calls = [0]
        manager = Mock()
        manager.can_refill.return_value = True

        def supply(*_args, **_kwargs):
            supply_calls[0] += 1
            if supply_calls[0] == 5:
                raise SupplyError(
                    "temporary status lookup failure",
                    "rate_limited",
                    retry_after=0.001,
                )
            available[0] += 10
            return {"added": 10}

        manager.supply_one.side_effect = supply
        calls = []

        def capacity(*_args, **_kwargs):
            return {"available": available[0], "total": available[0]}

        async def register(_config, **kwargs):
            total = kwargs["total"]
            calls.append(total)
            available[0] -= total
            rows = []
            for index in range(1, total + 1):
                email = f"retry-{len(calls)}-{index}@example.invalid"
                kwargs["task_event"](
                    index,
                    "running",
                    email=email,
                    step=f"邮箱创建完成[iCloud Pool]: {email}",
                )
                kwargs["task_event"](index, "success", email=email, step="注册完成")
                rows.append({"email": email})
            if sum(calls) >= 100:
                job.drain_requested = True
            return rows

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patchers = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="default-group"),
            patch.object(app, "MAILBOX_SUPPLY_RETRY_BASE_SECONDS", 0.001),
            patch.object(app, "MAILBOX_SUPPLY_RETRY_MAX_SECONDS", 0.001),
        ]
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

        asyncio.run(app._run_job_async(params))

        # Dispatch uses the 13 already available mailboxes immediately. The
        # producer then replenishes in groups of ten after a transient error.
        self.assertEqual(calls[0], 13)
        self.assertTrue(all(1 <= amount <= 10 for amount in calls[1:]))
        self.assertGreaterEqual(sum(calls), 100)
        self.assertGreater(supply_calls[0], 5)
        self.assertEqual(job.total, sum(calls))
        self.assertEqual(job.success, sum(calls))
        self.assertEqual(job.params["mailbox_reserve_target"], 100)
        self.assertEqual(job.params["mailbox_supply_state"], "stopped")

    def test_unlimited_graceful_stop_finishes_active_slots_without_refill(self):
        job = app.JobState()
        params = {
            "quantity_mode": "unlimited",
            "total": 1,
            "concurrency": 2,
            "_mailbox_cdk_refill": True,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [2]
        manager = Mock()
        manager.can_refill.return_value = True
        calls = []

        def capacity(*_args, **_kwargs):
            return {"available": available[0], "total": available[0]}

        async def register(_config, **kwargs):
            calls.append(kwargs["total"])
            available[0] -= kwargs["total"]
            for index in range(1, kwargs["total"] + 1):
                kwargs["task_event"](index, "running", email=f"active-{index}@example.invalid")
            job.drain_requested = True
            await asyncio.sleep(0.02)
            rows = []
            for index in range(1, kwargs["total"] + 1):
                email = f"active-{index}@example.invalid"
                kwargs["task_event"](index, "success", email=email, step="注册完成")
                rows.append({"email": email})
            return rows

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patchers = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="default-group"),
        ]
        for patcher in patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

        asyncio.run(app._run_job_async(params))

        self.assertEqual(calls, [2])
        manager.supply_one.assert_not_called()
        self.assertEqual(job.success, 2)
        self.assertFalse(job.stop_requested)
        self.assertFalse(job.cancel_event.is_set())


class RegistrationGracefulStopAPITests(unittest.TestCase):
    def test_stop_requests_drain_without_setting_hard_cancel_event(self):
        job = app.JobState()
        job.reset({"total": 5, "concurrency": 2})
        job.paused = True
        job.cancel_event = Mock()
        job.loop = Mock()
        with patch.object(app, "JOB", job):
            response = app.api_register_stop()
        self.assertEqual(response.status_code, 200)
        self.assertTrue(job.drain_requested)
        self.assertFalse(job.stop_requested)
        self.assertFalse(job.paused)
        job.cancel_event.set.assert_not_called()
        job.loop.call_soon_threadsafe.assert_not_called()


if __name__ == "__main__":
    unittest.main()
