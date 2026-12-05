"""Live registration concurrency and current-batch metric regressions."""
from __future__ import annotations

import asyncio
import gc
import json
import sys
import threading
import time
import unittest
import weakref
from pathlib import Path
from unittest.mock import Mock, patch

from fastapi import HTTPException

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

import app
import mail
from common.registration_concurrency import DISPATCH_CONTROLLER
from register import protocol


async def wait_until(predicate, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("condition was not reached before timeout")
        await asyncio.sleep(0.01)


class DynamicConcurrencyAPITests(unittest.TestCase):
    def test_background_completion_replaces_foreground_pending_count(self):
        job = app.JobState()
        job.reset({"total": 1, "concurrency": 1})
        with patch.object(app, "JOB", job):
            app.build_task_event()(1, "pending", email="done@example.invalid")
            self.assertEqual(job.pending_count, 1)
            app.sync_foreground_recovery_outcome("done@example.invalid", "complete")
        self.assertEqual(job.pending_count, 0)
        self.assertEqual(job.success, 1)
        self.assertEqual(job.tasks[1]["status"], "success")

    def test_update_requires_a_live_registration_job(self):
        job = app.JobState()
        with patch.object(app, "JOB", job):
            with self.assertRaisesRegex(HTTPException, "没有运行中的注册任务"):
                app.api_register_concurrency(app.ConcurrencyRequest(concurrency=2))

            job.reset({"operation": "recovery", "total": 1, "concurrency": 1})
            with self.assertRaisesRegex(HTTPException, "补全任务不支持"):
                app.api_register_concurrency(app.ConcurrencyRequest(concurrency=2))

            job.params = {"total": 5, "concurrency": 2}
            job.drain_requested = True
            with self.assertRaisesRegex(HTTPException, "正在停止"):
                app.api_register_concurrency(app.ConcurrencyRequest(concurrency=3))

    def test_update_changes_params_without_restarting_or_cancelling(self):
        job = app.JobState()
        job.reset({"total": 8, "concurrency": 2})
        controller = Mock()
        job.dispatch_controller = controller
        original_started_at = job.started_at
        original_thread = job.thread
        with patch.object(app, "JOB", job):
            result = json.loads(
                app.api_register_concurrency(
                    app.ConcurrencyRequest(concurrency=5)
                ).body
            )
        controller.set_requested.assert_called_once_with(5)
        self.assertEqual(result["job"]["params"]["concurrency"], 5)
        self.assertEqual(job.started_at, original_started_at)
        self.assertIs(job.thread, original_thread)
        self.assertFalse(job.stop_requested)
        self.assertFalse(job.drain_requested)

    def test_mailbox_reserve_policy_updates_without_restarting_workers(self):
        job = app.JobState()
        job.reset({
            "total": 8,
            "concurrency": 4,
            "quantity_mode": "unlimited",
            "cdk_auto_refill": True,
            "mailbox_reserve_target": 10,
        })
        original_started_at = job.started_at
        with patch.object(app, "JOB", job):
            result = json.loads(app.api_register_mailbox_supply_settings(
                app.MailboxSupplySettingsRequest(enabled=True, minimum=17)
            ).body)
        self.assertTrue(result["job"]["params"]["cdk_auto_refill"])
        self.assertEqual(result["job"]["params"]["mailbox_reserve_target"], 4)
        self.assertEqual(job.started_at, original_started_at)
        self.assertFalse(job.stop_requested)


class DynamicDispatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_unlimited_registration_waits_for_pickup_and_resumes(self):
        job = app.JobState()
        params = {
            "quantity_mode": "unlimited", "total": 1, "concurrency": 1,
            "cdk_auto_refill": False, "_mailbox_cdk_refill": False,
            "engine": "protocol", "mail_type": "icloud_api",
        }
        job.reset(params)
        calls = 0

        async def register(_config, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("pickup_service_unavailable: fixture outage")
            kwargs["task_event"](1, "running", email="resumed@example.invalid", step="邮箱创建完成[fixture]")
            kwargs["task_event"](1, "success", email="resumed@example.invalid")
            job.drain_requested = True
            return [{"email": "resumed@example.invalid"}]

        engine = {
            "count_pool_capacity": lambda *_args, **_kwargs: {"available": 1, "total": 1},
            "run_register": register,
        }
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "resolve_group", return_value="fixture"),
            patch.object(app, "REGISTRATION_PICKUP_RETRY_SECONDS", 0.02),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        await asyncio.wait_for(app._run_job_async(params), timeout=3)
        self.assertEqual(calls, 2)
        self.assertEqual(job.success, 1)
        self.assertFalse(job.params.get("pickup_wait_reason"))
        self.assertFalse(job.last_error)

    async def test_unlimited_registration_can_stop_during_pickup_wait(self):
        job = app.JobState()
        params = {
            "quantity_mode": "unlimited", "total": 1, "concurrency": 1,
            "cdk_auto_refill": False, "_mailbox_cdk_refill": False,
            "engine": "protocol", "mail_type": "icloud_api",
        }
        job.reset(params)

        async def register(_config, **_kwargs):
            raise RuntimeError("pickup_service_unavailable: fixture outage")

        engine = {
            "count_pool_capacity": lambda *_args, **_kwargs: {"available": 1, "total": 1},
            "run_register": register,
        }
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "resolve_group", return_value="fixture"),
            patch.object(app, "REGISTRATION_PICKUP_RETRY_SECONDS", 0.02),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        task = asyncio.create_task(app._run_job_async(params))
        await wait_until(lambda: bool(job.params.get("pickup_wait_reason")))
        self.assertEqual(job.params.get("pickup_waiting_slots"), 1)
        job.stop_requested = True
        await asyncio.wait_for(task, timeout=3)
        self.assertFalse(job.last_error)
        self.assertFalse(job.params.get("pickup_wait_reason"))
        self.assertFalse(job.params.get("pickup_waiting_slots"))

    async def test_rolling_dispatch_releases_completed_batch_payloads(self):
        class Payload:
            pass

        job = app.JobState()
        params = {
            "quantity_mode": "unlimited",
            "total": 1,
            "concurrency": 1,
            "cdk_auto_refill": False,
            "_mailbox_cdk_refill": False,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [2]
        payload_refs = []
        first_payload_released = []
        calls = 0

        def capacity(*_args, **_kwargs):
            return {"available": available[0], "total": 2}

        async def register(_config, **kwargs):
            nonlocal calls
            calls += 1
            available[0] -= 1
            if calls == 2:
                gc.collect()
                first_payload_released.append(payload_refs[0]() is None)
                job.drain_requested = True
            email = f"released-{calls}@example.invalid"
            kwargs["task_event"](1, "running", email=email, step="邮箱创建完成[fixture]")
            kwargs["task_event"](1, "success", email=email)
            payload = Payload()
            payload_refs.append(weakref.ref(payload))
            return [payload]

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "resolve_group", return_value="fixture"),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        await asyncio.wait_for(app._run_job_async(params), timeout=3)
        self.assertEqual(calls, 2)
        self.assertEqual(first_payload_released, [True])
        self.assertEqual(job.success, 2)

    async def test_configured_auth_start_pacing_spreads_initial_workers(self):
        emails = [f"paced-{index}@example.invalid" for index in range(3)]
        started = []

        def worker(_index, **kwargs):
            started.append(time.monotonic())
            return {"email": kwargs["fixed_email"]}

        config = {
            "registration": {
                "engine": "protocol",
                "max_transient_retries": 0,
                "protocol_dispatch_interval_ms": 20,
                "protocol_dispatch_interval_max_ms": 20,
            },
            "mail": {},
            "proxy": {"enabled": False},
        }
        with patch.object(mail, "release_stale_in_use", return_value=0), patch.object(
            mail,
            "count_pool_capacity",
            return_value={"available": 3, "total": 3, "emails": emails},
        ), patch.object(protocol, "resolve_proxy_pool", return_value=[]), patch.object(
            protocol, "register_one", side_effect=worker
        ):
            rows = await protocol.run_protocol_register(
                config, total=3, concurrency=3
            )
        self.assertEqual(len(rows), 3)
        self.assertEqual(len(started), 3)
        self.assertGreaterEqual(started[1] - started[0], 0.015 - 1e-9)
        self.assertGreaterEqual(started[2] - started[1], 0.015 - 1e-9)

    async def test_planner_reserves_physical_inbox_not_individual_alias(self):
        primary = "shared-inbox@example.invalid"
        alias = mail.split_mailbox_address(primary)
        other = "other-inbox@example.invalid"
        with protocol._PLANNED_MAILBOX_LOCK:
            protocol._PLANNED_MAILBOXES.clear()
        selected = protocol._claim_planned_mailboxes(
            [alias, primary, other],
            3,
        )
        self.assertEqual(selected, [alias, other])
        protocol._release_planned_mailboxes(selected)
        with protocol._PLANNED_MAILBOX_LOCK:
            self.assertFalse(protocol._PLANNED_MAILBOXES)

    async def run_controlled_batch(
        self, initial: int, total: int, *, with_capacity: bool = False,
        quantity_mode: str = "fixed",
    ):
        job = app.JobState()
        params = {
            "quantity_mode": quantity_mode,
            "total": total,
            "_requested_total": total,
            "concurrency": initial,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        permits: asyncio.Queue[None] = asyncio.Queue()
        state = {"active": 0, "peak": 0, "started": 0, "finished": 0}

        async def register(_config, **kwargs):
            controller = DISPATCH_CONTROLLER.get()
            self.assertIsNotNone(controller)

            async def worker(index: int):
                async with controller.slot():
                    state["active"] += 1
                    state["started"] += 1
                    state["peak"] = max(state["peak"], state["active"])
                    kwargs["task_event"](
                        index,
                        "running",
                        email=f"dynamic-{index}@example.invalid",
                        step="邮箱创建完成[fixture]",
                    )
                    await permits.get()
                    state["active"] -= 1
                    state["finished"] += 1
                    kwargs["task_event"](
                        index,
                        "success",
                        email=f"dynamic-{index}@example.invalid",
                        registration_metrics={"complete": True, "total_bytes": 100},
                    )
                    return {"email": f"dynamic-{index}@example.invalid"}

            return await asyncio.gather(
                *(worker(index) for index in range(1, kwargs["total"] + 1))
            )

        fixture_engine = {"run_register": register}
        if with_capacity:
            fixture_engine["count_pool_capacity"] = lambda *_args, **_kwargs: {
                "available": total, "total": total,
            }
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=fixture_engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "resolve_group", return_value="fixture"),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        task = asyncio.create_task(app._run_job_async(params))
        return job, permits, state, task

    async def test_increase_admits_new_tasks_before_old_tasks_finish(self):
        job, permits, state, task = await self.run_controlled_batch(2, 4)
        await wait_until(lambda: state["started"] == 2)
        app.api_register_concurrency(app.ConcurrencyRequest(concurrency=4))
        await wait_until(lambda: state["started"] == 4)
        self.assertEqual(state["finished"], 0)
        self.assertEqual(state["peak"], 4)
        for _ in range(4):
            permits.put_nowait(None)
        await task
        self.assertEqual(job.params["concurrency"], 4)
        self.assertEqual(job.success, 4)

    async def test_icloud_large_batch_uses_requested_concurrency_when_stock_is_available(self):
        job, permits, state, task = await self.run_controlled_batch(
            100, 100, with_capacity=True, quantity_mode="unlimited",
        )
        await wait_until(lambda: state["started"] == 100)
        self.assertEqual(job.params["_scheduled_total"], 100)
        self.assertEqual(job.params["registration_active_slots"], 100)
        await wait_until(lambda: job.params.get("mailbox_reserve_target") == 100)
        job.drain_requested = True
        for _ in range(100):
            permits.put_nowait(None)
        await task
        self.assertEqual(state["started"], 100)
        self.assertEqual(job.success, 100)

    async def test_icloud_large_batch_stops_after_ten_without_success(self):
        job = app.JobState()
        params = {
            "quantity_mode": "fixed", "total": 100, "_requested_total": 100,
            "concurrency": 100, "engine": "protocol", "mail_type": "icloud_api",
        }
        job.reset(params)

        async def register(_config, **kwargs):
            for index in range(1, kwargs["total"] + 1):
                kwargs["task_event"](
                    index, "failed", email=f"outage-{index}@example.invalid",
                    error="pickup_service_unavailable: fixture",
                )
            return []

        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value={"run_register": register}),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "resolve_group", return_value="fixture"),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        with self.assertRaisesRegex(RuntimeError, "registration_no_success_guard"):
            await app._run_job_async(params)
        self.assertEqual(job.params["_scheduled_total"], 100)

    async def test_real_protocol_scheduler_and_worker_pool_expand_at_runtime(self):
        from register.batch import run_register as engine_run_register

        job = app.JobState()
        params = {
            "quantity_mode": "fixed",
            "total": 4,
            "_requested_total": 4,
            "concurrency": 2,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        emails = [f"protocol-{index}@example.invalid" for index in range(1, 5)]
        release = threading.Event()
        lock = threading.Lock()
        state = {"active": 0, "peak": 0, "started": 0}

        def worker(index, **kwargs):
            with lock:
                state["active"] += 1
                state["started"] += 1
                state["peak"] = max(state["peak"], state["active"])
            email = kwargs["fixed_email"]
            kwargs["task_event"](index, "running", email=email, step="邮箱创建完成[fixture]")
            try:
                release.wait(timeout=5)
                kwargs["task_event"](index, "success", email=email)
                return {"email": email}
            finally:
                with lock:
                    state["active"] -= 1

        config = {
            "registration": {"engine": "protocol", "max_transient_retries": 0},
            "mail": {},
            "proxy": {"enabled": False},
        }
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value={"run_register": engine_run_register}),
            patch.object(app, "effective_config", return_value=config),
            patch.object(app, "resolve_group", return_value="fixture"),
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 4, "total": 4, "emails": emails,
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=worker),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        task = asyncio.create_task(app._run_job_async(params))
        try:
            await wait_until(lambda: state["started"] == 2, timeout=4)
            app.api_register_concurrency(app.ConcurrencyRequest(concurrency=4))
            await wait_until(lambda: state["started"] == 4, timeout=4)
            self.assertEqual(state["peak"], 4)
        finally:
            release.set()
        await task
        self.assertEqual(job.success, 4)

    async def test_decrease_keeps_active_tasks_and_limits_future_admission(self):
        job, permits, state, task = await self.run_controlled_batch(4, 6)
        await wait_until(lambda: state["started"] == 4)
        app.api_register_concurrency(app.ConcurrencyRequest(concurrency=2))

        permits.put_nowait(None)
        permits.put_nowait(None)
        await wait_until(lambda: state["finished"] == 2)
        await asyncio.sleep(0.15)
        self.assertEqual(state["started"], 4)

        permits.put_nowait(None)
        await wait_until(lambda: state["started"] == 5)
        self.assertLessEqual(state["active"], 2)
        for _ in range(6):
            permits.put_nowait(None)
        await task
        self.assertEqual(job.success, 6)
        self.assertEqual(state["peak"], 4)

    async def test_fixed_cdk_window_expands_immediately_and_preserves_live_value(self):
        job = app.JobState()
        params = {
            "quantity_mode": "fixed",
            "total": 4,
            "_requested_total": 4,
            "concurrency": 2,
            "_mailbox_cdk_refill": True,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [2]
        lock = threading.Lock()
        release = asyncio.Event()
        calls: list[int] = []
        manager = Mock()
        manager.can_refill.return_value = True

        def capacity(*_args, **_kwargs):
            with lock:
                return {"available": available[0], "total": available[0]}

        def supply(*_args, **_kwargs):
            with lock:
                available[0] += 2
            return {"added": 2}

        manager.supply_one.side_effect = supply

        async def register(_config, **kwargs):
            total = kwargs["total"]
            calls.append(total)
            with lock:
                available[0] -= total
            for index in range(1, total + 1):
                kwargs["task_event"](
                    index,
                    "running",
                    email=f"cdk-{len(calls)}-{index}@example.invalid",
                    step="邮箱创建完成[fixture]",
                )
            await release.wait()
            rows = []
            for index in range(1, total + 1):
                email = f"cdk-{len(calls)}-{index}@example.invalid"
                kwargs["task_event"](index, "success", email=email)
                rows.append({"email": email})
            return rows

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="fixture"),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        task = asyncio.create_task(app._run_job_async(params))
        await wait_until(lambda: calls == [2])
        app.api_register_concurrency(app.ConcurrencyRequest(concurrency=4))
        await wait_until(lambda: calls == [2, 2])
        self.assertEqual(manager.supply_one.call_count, 1)
        self.assertEqual(job.params["concurrency"], 4)
        release.set()
        await task
        self.assertEqual(job.success, 4)
        self.assertEqual(job.params["_scheduled_total"], 4)

    async def test_fixed_job_does_not_redeem_cdk_after_final_slots_dispatch(self):
        job = app.JobState()
        params = {
            "quantity_mode": "fixed", "total": 4, "_requested_total": 4,
            "concurrency": 4, "cdk_auto_refill": True,
            "_mailbox_cdk_refill": True, "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        supplier_snapshot_started = threading.Event()
        release_supplier_snapshot = threading.Event()
        release_registration = asyncio.Event()
        manager = Mock()
        manager.snapshot.return_value = {"enabled": True, "ready": 1, "pending": 0}
        manager.supply_one.return_value = {"added": 1}

        def capacity(*_args, **_kwargs):
            if threading.current_thread().name == "mailbox-cdk-supply-monitor":
                if not supplier_snapshot_started.is_set():
                    supplier_snapshot_started.set()
                    release_supplier_snapshot.wait(timeout=2)
                    # The supplier saw a shortage before the dispatcher
                    # scheduled the last four tasks.
                    return {"available": 1, "total": 4}
            return {"available": 4, "total": 4}

        async def register(_config, **kwargs):
            for index in range(1, kwargs["total"] + 1):
                kwargs["task_event"](
                    index, "running", email=f"reserved-{index}@example.invalid",
                    step="邮箱创建完成[fixture]",
                )
            await release_registration.wait()
            for index in range(1, kwargs["total"] + 1):
                kwargs["task_event"](
                    index, "success", email=f"reserved-{index}@example.invalid",
                )
            return [{"email": f"reserved-{index}@example.invalid"}
                    for index in range(1, kwargs["total"] + 1)]

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="fixture"),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        task = asyncio.create_task(app._run_job_async(params))
        await wait_until(supplier_snapshot_started.is_set)
        await wait_until(lambda: job.params.get("_scheduled_total") == 4)
        release_supplier_snapshot.set()
        await asyncio.sleep(0.1)
        release_registration.set()
        await asyncio.wait_for(task, timeout=3)
        self.assertEqual(job.success, 4)
        self.assertEqual(manager.supply_one.call_count, 0)

    async def test_slow_unallocated_worker_does_not_block_a_finished_slot(self):
        job = app.JobState()
        params = {
            "quantity_mode": "unlimited",
            "total": 3,
            "concurrency": 2,
            "cdk_auto_refill": False,
            "mailbox_reserve_target": 10,
            "_mailbox_cdk_refill": False,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        available = [3]
        second_can_allocate = asyncio.Event()
        replacement_started = asyncio.Event()
        calls = []

        def capacity(*_args, **_kwargs):
            return {"available": available[0], "total": 3}

        async def register(_config, **kwargs):
            call_number = len(calls) + 1
            calls.append(kwargs["total"])
            if call_number == 1:
                available[0] -= 1
                kwargs["task_event"](1, "running", email="first@example.invalid",
                                     step="邮箱创建完成[fixture]")
                kwargs["task_event"](1, "success", email="first@example.invalid")
                await second_can_allocate.wait()
                available[0] -= 1
                kwargs["task_event"](2, "running", email="slow@example.invalid",
                                     step="邮箱创建完成[fixture]")
                kwargs["task_event"](2, "success", email="slow@example.invalid")
                return [{"email": "first@example.invalid"}, {"email": "slow@example.invalid"}]
            available[0] -= 1
            replacement_started.set()
            kwargs["task_event"](1, "running", email="replacement@example.invalid",
                                 step="邮箱创建完成[fixture]")
            kwargs["task_event"](1, "success", email="replacement@example.invalid")
            job.drain_requested = True
            return [{"email": "replacement@example.invalid"}]

        engine = {"count_pool_capacity": capacity, "run_register": register}
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value={"mail": {}}),
            patch.object(app, "resolve_group", return_value="fixture"),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        task = asyncio.create_task(app._run_job_async(params))
        await asyncio.wait_for(replacement_started.wait(), timeout=1)
        self.assertEqual(calls, [2, 1])
        second_can_allocate.set()
        await task

    def test_stale_planned_mailbox_falls_back_but_explicit_retry_stays_pinned(self):
        fallback_token = protocol._ALLOW_PLANNED_EMAIL_FALLBACK.set(True)
        try:
            with patch.object(protocol, "allocate_mailbox", side_effect=[
                RuntimeError("iCloud mailbox slot unavailable for stale@example.invalid"),
                {"address": "fresh@example.invalid"},
            ]) as allocate:
                result = protocol.create_mailbox("stale@example.invalid")
            self.assertEqual(result["address"], "fresh@example.invalid")
            self.assertEqual(allocate.call_args_list[0].args[1], "stale@example.invalid")
            self.assertIsNone(allocate.call_args_list[1].args[1])
        finally:
            protocol._ALLOW_PLANNED_EMAIL_FALLBACK.reset(fallback_token)

        with patch.object(protocol, "allocate_mailbox", side_effect=RuntimeError(
            "iCloud mailbox slot unavailable for stale@example.invalid"
        )) as allocate:
            with self.assertRaisesRegex(RuntimeError, "slot unavailable"):
                protocol.create_mailbox("stale@example.invalid")
        allocate.assert_called_once()

    def test_generic_pool_exhaustion_is_non_terminal_only_for_supply_wait(self):
        reason = (
            "[iCloud Pool] iCloud pool exhausted "
            "(500 total, tried 0; used=500)"
        )
        events = []
        stats = {"done": 0, "success": 0, "fail": 0, "start_time": time.time()}
        registrar = Mock()
        registrar.device_id = "fixture-device"
        registrar.fingerprint = {}
        registrar.register.side_effect = RuntimeError(reason)
        trace = Mock()
        trace.path = ROOT / "engine" / "data" / "registration_traces" / "fixture.jsonl"

        with (
            patch.object(protocol, "PlatformRegistrar", return_value=registrar),
            patch.object(protocol, "RegistrationTrace", return_value=trace),
        ):
            result = protocol.register_one(
                1,
                mail_config={},
                task_event=lambda index, status=None, **fields: events.append(
                    (index, status, fields)
                ),
                batch_stats=stats,
                wait_for_mailbox_supply=True,
            )

        self.assertIsNone(result)
        self.assertEqual(stats["done"], 0)
        self.assertEqual(stats["fail"], 0)
        self.assertEqual(events[-1][1], "queued")
        self.assertEqual(
            events[-1][2]["step"],
            "邮箱库存暂时不足，等待 CDK 补货",
        )
        self.assertNotIn("error", events[-1][2])

    async def test_generic_pool_exhaustion_waits_and_reuses_same_task_number(self):
        reason = (
            "[iCloud Pool] iCloud pool exhausted "
            "(500 total, tried 0; used=500)"
        )
        events = []
        calls = []
        wakeup = asyncio.Event()
        wakeup.set()

        def worker(index, **kwargs):
            calls.append(index)
            if len(calls) == 1:
                kwargs["task_event"](
                    index,
                    "queued",
                    mailbox_wait_reason=reason,
                    step="邮箱库存暂时不足，等待 CDK 补货",
                )
                return None
            kwargs["task_event"](
                index,
                "running",
                email="restocked@example.invalid",
                step="邮箱创建完成[fixture]",
            )
            kwargs["task_event"](
                index,
                "success",
                email="restocked@example.invalid",
            )
            return {"email": "restocked@example.invalid"}

        config = {
            "registration": {"engine": "protocol", "max_transient_retries": 0},
            "mail": {},
            "proxy": {"enabled": False},
        }
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": ["planned@example.invalid"],
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=worker),
        ):
            rows = await protocol.run_protocol_register(
                config,
                total=1,
                concurrency=1,
                task_event=lambda index, status=None, **fields: events.append(
                    (index, status, fields)
                ),
                mailbox_wait_check=lambda: True,
                mailbox_wakeup=wakeup,
            )

        self.assertEqual(calls, [1, 1])
        self.assertEqual(rows, [{"email": "restocked@example.invalid"}])
        self.assertFalse(any(status == "failed" for _, status, _ in events))
        self.assertTrue(any(status == "queued" for _, status, _ in events))
        self.assertEqual({index for index, _, _ in events}, {1})

    async def test_fixed_email_pool_error_keeps_original_terminal_semantics(self):
        reason = (
            "[iCloud Pool] iCloud pool exhausted "
            "(1 total, tried 0; used=1)"
        )
        events = []
        calls = []

        def worker(index, **kwargs):
            calls.append(index)
            kwargs["task_event"](
                index,
                "failed",
                error=reason,
                step=reason,
            )
            return None

        config = {
            "registration": {"engine": "protocol", "max_transient_retries": 0},
            "mail": {},
            "proxy": {"enabled": False},
        }
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 1,
                "total": 1,
                "emails": ["fixed@example.invalid"],
                "fixed_email_mode": "exact_primary",
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=worker),
        ):
            rows = await protocol.run_protocol_register(
                config,
                total=1,
                concurrency=1,
                fixed_email="fixed@example.invalid",
                task_event=lambda index, status=None, **fields: events.append(
                    (index, status, fields)
                ),
                mailbox_wait_check=lambda: True,
                mailbox_wakeup=asyncio.Event(),
            )

        self.assertEqual(calls, [1])
        self.assertEqual(rows, [])
        self.assertTrue(any(status == "failed" for _, status, _ in events))

    async def test_unlimited_job_backpressures_without_counting_a_failure(self):
        from register.batch import run_register as engine_run_register

        reason = (
            "[iCloud Pool] iCloud pool exhausted "
            "(500 total, tried 0; used=500)"
        )
        job = app.JobState()
        params = {
            "quantity_mode": "unlimited",
            "total": 1,
            "concurrency": 1,
            "cdk_auto_refill": True,
            "mailbox_reserve_target": 1,
            "_mailbox_cdk_refill": True,
            "engine": "protocol",
            "mail_type": "icloud_api",
        }
        job.reset(params)
        calls = []
        manager = Mock()
        manager.snapshot.return_value = {"enabled": True, "ready": 1, "pending": 0}
        manager.supply_one.return_value = {"added": 1}

        def capacity(*_args, **_kwargs):
            return {
                "available": 1,
                "total": 500,
                "emails": ["planned@example.invalid"],
            }

        def worker(index, **kwargs):
            calls.append(index)
            if len(calls) == 1:
                self.assertTrue(kwargs["wait_for_mailbox_supply"])
                kwargs["task_event"](
                    index,
                    "queued",
                    mailbox_wait_reason=reason,
                    step="邮箱库存暂时不足，等待 CDK 补货",
                )
                return None
            kwargs["task_event"](
                index,
                "running",
                email="restocked@example.invalid",
                step="邮箱创建完成[fixture]",
            )
            job.drain_requested = True
            kwargs["task_event"](
                index,
                "success",
                email="restocked@example.invalid",
            )
            return {"email": "restocked@example.invalid"}

        config = {
            "registration": {"engine": "protocol", "max_transient_retries": 0},
            "mail": {},
            "proxy": {"enabled": False},
        }
        engine = {
            "count_pool_capacity": capacity,
            "run_register": engine_run_register,
        }
        patches = [
            patch.object(app, "JOB", job),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "engine", return_value=engine),
            patch.object(app, "effective_config", return_value=config),
            patch.object(app, "mailbox_cdk_supply", return_value=manager),
            patch.object(app, "resolve_group", return_value="fixture"),
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", side_effect=capacity),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=worker),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)

        await asyncio.wait_for(app._run_job_async(params), timeout=3)
        self.assertEqual(calls, [1, 1])
        self.assertEqual(job.total, 1)
        self.assertEqual(job.success, 1)
        self.assertEqual(job.failed, 0)
        self.assertGreaterEqual(manager.supply_one.call_count, 1)

    async def test_overlapping_batches_never_plan_the_same_email(self):
        emails = ["planned-a@example.invalid", "planned-b@example.invalid"]
        first_started = threading.Event()
        release_first = threading.Event()
        seen = []
        seen_lock = threading.Lock()

        def worker(index, **kwargs):
            email = kwargs["fixed_email"]
            with seen_lock:
                seen.append(email)
            kwargs["task_event"](
                index,
                "running",
                email=email,
                step="邮箱创建完成[fixture]",
            )
            if email == emails[0]:
                first_started.set()
                release_first.wait(timeout=3)
            kwargs["task_event"](index, "success", email=email)
            return {"email": email}

        config = {
            "registration": {"engine": "protocol", "max_transient_retries": 0},
            "mail": {},
            "proxy": {"enabled": False},
        }
        events = []
        with protocol._PLANNED_MAILBOX_LOCK:
            protocol._PLANNED_MAILBOXES.clear()
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": 2,
                "total": 2,
                "emails": emails,
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=worker),
        ):
            first = asyncio.create_task(protocol.run_protocol_register(
                config,
                total=1,
                concurrency=1,
                task_event=lambda index, status=None, **fields: events.append(
                    (index, status, fields)
                ),
            ))
            await wait_until(first_started.is_set)
            second = asyncio.create_task(protocol.run_protocol_register(
                config,
                total=1,
                concurrency=1,
                task_event=lambda index, status=None, **fields: events.append(
                    (index, status, fields)
                ),
            ))
            second_rows = await asyncio.wait_for(second, timeout=2)
            release_first.set()
            first_rows = await asyncio.wait_for(first, timeout=2)

        self.assertEqual({row["email"] for row in first_rows + second_rows}, set(emails))
        self.assertEqual(seen.count(emails[0]), 1)
        self.assertEqual(seen.count(emails[1]), 1)
        with protocol._PLANNED_MAILBOX_LOCK:
            self.assertFalse(protocol._PLANNED_MAILBOXES)

    async def test_overlapping_batches_atomically_claim_distinct_retry_emails(self):
        emails = [
            "planned-a@example.invalid",
            "planned-b@example.invalid",
            "spare-c@example.invalid",
            "spare-d@example.invalid",
        ]
        first_started = threading.Event()
        first_attempts = threading.Barrier(2)
        seen = []
        seen_lock = threading.Lock()

        def worker(index, **kwargs):
            email = kwargs["fixed_email"]
            with seen_lock:
                seen.append(email)
            if email == emails[0]:
                first_started.set()
            if email in emails[:2]:
                first_attempts.wait(timeout=3)
                detail = f"temporary mailbox slot failure: {email}"
                kwargs["task_event"](
                    index,
                    "failed",
                    email=email,
                    error=detail,
                    step=detail,
                )
                return None
            kwargs["task_event"](
                index,
                "running",
                email=email,
                step="邮箱创建完成[fixture]",
            )
            kwargs["task_event"](index, "success", email=email)
            return {"email": email}

        config = {
            "registration": {"engine": "protocol", "max_transient_retries": 1},
            "mail": {},
            "proxy": {"enabled": False},
        }
        with protocol._PLANNED_MAILBOX_LOCK:
            protocol._PLANNED_MAILBOXES.clear()
        with (
            patch.object(mail, "release_stale_in_use", return_value=0),
            patch.object(mail, "count_pool_capacity", return_value={
                "available": len(emails),
                "total": len(emails),
                "emails": emails,
            }),
            patch.object(protocol, "resolve_proxy_pool", return_value=[]),
            patch.object(protocol, "register_one", side_effect=worker),
        ):
            first = asyncio.create_task(protocol.run_protocol_register(
                config,
                total=1,
                concurrency=1,
            ))
            await wait_until(first_started.is_set)
            second = asyncio.create_task(protocol.run_protocol_register(
                config,
                total=1,
                concurrency=1,
            ))
            first_rows, second_rows = await asyncio.wait_for(
                asyncio.gather(first, second),
                timeout=5,
            )

        retry_addresses = {row["email"] for row in first_rows + second_rows}
        self.assertEqual(retry_addresses, set(emails[2:]))
        self.assertEqual(len(seen), 4)
        self.assertEqual(len(set(seen)), 4)
        with protocol._PLANNED_MAILBOX_LOCK:
            self.assertFalse(protocol._PLANNED_MAILBOXES)


class BatchMetricAndUITests(unittest.TestCase):
    def test_current_batch_traffic_uses_only_complete_successes_and_reset_clears_it(self):
        job = app.JobState()
        job.reset({"total": 4, "concurrency": 2})
        with patch.object(app, "JOB", job):
            event = app.build_task_event()
            event(1, "success", registration_metrics={"complete": True, "total_bytes": 100})
            event(2, "success", registration_metrics={"complete": True, "total_bytes": 300})
            event(3, "failed", registration_metrics={"complete": True, "total_bytes": 900})
            event(4, "success", registration_metrics={"complete": False, "total_bytes": 700})
        metric = job.snapshot()["batch_traffic"]
        self.assertEqual(metric, {"total_bytes": 400, "average_bytes": 200.0, "account_count": 2})
        job.reset({"total": 1, "concurrency": 1})
        self.assertEqual(job.snapshot()["batch_traffic"]["account_count"], 0)
        self.assertIsNone(job.snapshot()["batch_traffic"]["average_bytes"])

    def test_browser_brand_metric_format_and_live_concurrency_controls_are_present(self):
        page = (ROOT / "web" / "index.html").read_text(encoding="utf-8")
        pipeline = (ROOT / "web" / "pipeline.js").read_text(encoding="utf-8")
        self.assertIn("<title>注册工作室</title>", page)
        self.assertIn('rel="icon"', page)
        self.assertIn("—/H", page)
        self.assertNotIn("个/小时", page)
        self.assertIn("job.batch_traffic", page)
        self.assertIn('/api/register/concurrency', page)
        self.assertNotIn('$("f-concurrency").disabled = Boolean(job.running);', pipeline)
        self.assertIn('unlimited\n      ? tasks', pipeline)
        self.assertIn('号 · #${agent.index}', pipeline)
        self.assertIn('<option value="unlimited" selected>无限注册</option>', page)
        self.assertIn('id="f-total" type="text" value="无限" readonly', page)
        self.assertNotIn('$("f-total-field").hidden = unlimited;', page)
        self.assertIn('total.value = "无限";', page)
        self.assertIn('id="f-cdk-auto-refill"', page)
        self.assertIn('id="f-mailbox-reserve-target"', page)
        self.assertIn('>补邮箱阈值</span>', page)
        self.assertNotIn('智能补邮箱', page)
        self.assertNotIn('id="registration-mailbox-thread-status"', page)
        self.assertIn('mailbox_reserve_target: mailboxReserveTarget', page)
        self.assertIn('/api/register/mailbox-supply-settings', page)
        self.assertIn('/api/background/tasks', page)
        self.assertIn('data-task-view="main"', pipeline)
        self.assertIn('data-task-view="background"', pipeline)
        self.assertIn('updateBackgroundTasks(next)', pipeline)
        self.assertNotIn('主线程：补邮箱', page)
        self.assertNotIn('主线程：补邮箱', pipeline)

    def test_task_feed_keeps_live_replacements_beyond_first_five_hundred(self):
        job = app.JobState()
        job.reset({"total": 1, "concurrency": 100, "quantity_mode": "unlimited"})
        with patch.object(app, "JOB", job):
            event = app.build_task_event()
            for index in range(1, 601):
                event(index, "success", email=f"done-{index}@example.invalid")
            for index in range(601, 621):
                event(index, "running", email=f"live-{index}@example.invalid")
            payload = json.loads(app.api_tasks(limit=100).body)
        indices = [row["index"] for row in payload["items"]]
        self.assertEqual(len(indices), 100)
        self.assertTrue(set(range(601, 621)).issubset(indices))
        self.assertNotIn(1, indices)

    def test_background_task_feed_is_bounded_and_redacts_runtime_secrets(self):
        recovery = Mock()
        recovery.task_snapshot.return_value = [{
            "index": 7,
            "email": "SECONDARY@EXAMPLE.INVALID",
            "status": "running",
            "kind": "account_recovery",
            "attempt": 2,
            "step": "请求 https://fixture.invalid/private-link",
            "error": "access_token=private-token Bearer private-bearer AAAA-BBBB-CCCC-DDDD",
            "password": "must-never-be-public",
        }]
        with patch.object(app, "IDLE_RECOVERY", recovery):
            payload = json.loads(app.api_background_tasks(limit=20).body)
        card = payload["items"][0]
        self.assertEqual(card["email"], "secondary@example.invalid")
        self.assertNotIn("password", card)
        serialized = json.dumps(card, ensure_ascii=False)
        for secret in ("private-link", "private-token", "private-bearer", "AAAA-BBBB-CCCC-DDDD"):
            self.assertNotIn(secret, serialized)


if __name__ == "__main__":
    unittest.main()
