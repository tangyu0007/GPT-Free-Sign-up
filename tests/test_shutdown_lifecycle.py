from __future__ import annotations

import asyncio
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import app
from mailbox_after_sale import MailboxAfterSaleWorker


class _StoppedWorker:
    def __init__(self, all_signalled):
        self.signalled = False
        self.all_signalled = all_signalled
        self.stop_timeouts = []

    def request_stop(self):
        self.signalled = True

    def stop(self, timeout=0):
        self.stop_timeouts.append(timeout)
        if not self.all_signalled():
            raise AssertionError("join started before every worker was signalled")
        time.sleep(0.04)


class ShutdownLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_signals_every_worker_then_joins_in_parallel(self):
        workers = []

        def all_signalled():
            return all(worker.signalled for worker in workers)

        mailbox = _StoppedWorker(all_signalled)
        recovery = _StoppedWorker(all_signalled)
        plus_library = _StoppedWorker(all_signalled)
        sms_recycler = _StoppedWorker(all_signalled)
        workers.extend((mailbox, recovery, plus_library, sms_recycler))

        fake_job = SimpleNamespace(
            lock=threading.RLock(),
            running=False,
            stop_requested=False,
            paused=False,
            thread=None,
            loop=None,
            concurrency_wakeup=None,
            mailbox_supply_wakeup=None,
            append_log=Mock(),
        )
        memory_thread = Mock()
        memory_thread.join.side_effect = lambda _timeout: time.sleep(0.04)
        audit = Mock()

        started = time.monotonic()
        with (
            patch.object(app, "JOB", fake_job),
            patch.object(app, "MAILBOX_AFTER_SALE", mailbox),
            patch.object(app, "IDLE_RECOVERY", recovery),
            patch.object(app, "PLUS_LIBRARY", plus_library),
            patch.object(app, "HERO_SMS_CANCELLATION_RECYCLER", sms_recycler),
            patch.object(
                app,
                "stop_hero_sms_cancellation_recycler",
                side_effect=lambda timeout: sms_recycler.stop(timeout),
            ),
            patch.object(app, "_MEMORY_MAINTENANCE_THREAD", memory_thread),
            patch.object(app, "_join_sms_batch_threads", side_effect=lambda _timeout: time.sleep(0.04)),
            patch.object(app, "save_last_job"),
            patch.object(app, "NETWORK_AUDIT", audit),
        ):
            result = await app._shutdown_panel_workers(0.5)
        elapsed = time.monotonic() - started

        # Independent 40ms waits must share one deadline instead of running serially.
        self.assertLess(elapsed, 0.18)
        self.assertLess(result["elapsed_seconds"], 0.18)
        self.assertEqual(result["errors"], {})
        self.assertTrue(all(worker.signalled for worker in workers))
        self.assertTrue(all(worker.stop_timeouts for worker in workers))
        audit.flush.assert_called_once_with()

    async def test_active_registration_is_checkpointed_and_woken_before_join(self):
        wake = Mock()
        supply_wake = Mock()
        running_thread = Mock()
        running_thread.is_alive.return_value = True
        fake_job = SimpleNamespace(
            lock=threading.RLock(),
            running=True,
            stop_requested=False,
            paused=True,
            thread=running_thread,
            loop=None,
            concurrency_wakeup=wake,
            mailbox_supply_wakeup=supply_wake,
            append_log=Mock(),
        )
        plus_library = _StoppedWorker(lambda: True)
        sms_recycler = _StoppedWorker(lambda: True)
        with (
            patch.object(app, "JOB", fake_job),
            patch.object(app, "MAILBOX_AFTER_SALE", None),
            patch.object(app, "IDLE_RECOVERY", None),
            patch.object(app, "PLUS_LIBRARY", plus_library),
            patch.object(app, "HERO_SMS_CANCELLATION_RECYCLER", sms_recycler),
            patch.object(
                app,
                "stop_hero_sms_cancellation_recycler",
                side_effect=lambda timeout: sms_recycler.stop(timeout),
            ),
            patch.object(app, "_MEMORY_MAINTENANCE_THREAD", None),
            patch.object(app, "_join_sms_batch_threads", return_value=0),
            patch.object(app, "_wake_registration_dispatch") as dispatch,
            patch.object(app, "save_last_job") as save,
            patch.object(app.NETWORK_AUDIT, "flush"),
        ):
            await app._shutdown_panel_workers(0.1)
        self.assertTrue(fake_job.stop_requested)
        self.assertFalse(fake_job.paused)
        dispatch.assert_called_once_with(None, wake)
        supply_wake.set.assert_called_once_with()
        save.assert_called_once_with()
        running_thread.join.assert_called_once()

    def test_mailbox_after_sale_two_joins_share_one_timeout(self):
        worker = MailboxAfterSaleWorker.__new__(MailboxAfterSaleWorker)
        worker.halt = threading.Event()
        worker.wake = threading.Event()
        worker.persist_wake = threading.Event()
        worker.lock = threading.RLock()
        worker._dirty = False
        release = threading.Event()
        worker.thread = threading.Thread(target=release.wait, daemon=True)
        worker.persist_thread = threading.Thread(target=release.wait, daemon=True)
        worker.thread.start()
        worker.persist_thread.start()
        started = time.monotonic()
        worker.stop(timeout=0.06)
        elapsed = time.monotonic() - started
        release.set()
        worker.thread.join(1)
        worker.persist_thread.join(1)
        self.assertLess(elapsed, 0.1)
        self.assertTrue(worker.halt.is_set())


class RegistrationFinishLifecycleTests(unittest.TestCase):
    def tearDown(self):
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            with app._PENDING_ACCOUNT_RECONCILE_LOCK:
                if not app._PENDING_ACCOUNT_RECONCILE_RUNNING:
                    app._PENDING_ACCOUNT_RECONCILE_REQUESTED = False
                    break
            time.sleep(0.01)

    def test_blocked_pending_reconcile_does_not_keep_registration_running(self):
        reconcile_started = threading.Event()
        release_reconcile = threading.Event()

        def blocked_reconcile():
            reconcile_started.set()
            release_reconcile.wait(2)
            return 0

        fake_job = SimpleNamespace(
            lock=threading.RLock(),
            running=True,
            paused=False,
            stop_requested=False,
            drain_requested=True,
            started_at="run-1",
            finished_at=None,
            dispatch_controller=None,
            concurrency_wakeup=None,
            mailbox_supply_wakeup=None,
            loop=None,
            append_log=Mock(),
        )
        with (
            patch.object(app, "JOB", fake_job),
            patch.object(app, "_run_job_async", new=AsyncMock(return_value=None)),
            patch.object(app, "reconcile_pending_accounts", side_effect=blocked_reconcile),
            patch.object(app, "save_last_job") as save,
        ):
            started = time.monotonic()
            app._run_job_thread({})
            elapsed = time.monotonic() - started
            self.assertTrue(reconcile_started.wait(0.5))
            self.assertLess(elapsed, 0.5)
            self.assertFalse(fake_job.running)
            self.assertFalse(fake_job.paused)
            self.assertIsNotNone(fake_job.finished_at)
            save.assert_called_once_with()

        release_reconcile.set()

    def test_repeated_reconcile_requests_are_coalesced_without_overlap(self):
        first_started = threading.Event()
        release_first = threading.Event()
        second_finished = threading.Event()
        state_lock = threading.Lock()
        state = {"calls": 0, "active": 0, "max_active": 0}

        def reconcile():
            with state_lock:
                state["calls"] += 1
                call = state["calls"]
                state["active"] += 1
                state["max_active"] = max(state["max_active"], state["active"])
            try:
                if call == 1:
                    first_started.set()
                    release_first.wait(2)
                else:
                    second_finished.set()
                return 0
            finally:
                with state_lock:
                    state["active"] -= 1

        fake_job = SimpleNamespace(append_log=Mock())
        with (
            patch.object(app, "JOB", fake_job),
            patch.object(app, "reconcile_pending_accounts", side_effect=reconcile),
        ):
            self.assertTrue(app.schedule_pending_account_reconciliation())
            self.assertTrue(first_started.wait(0.5))
            self.assertFalse(app.schedule_pending_account_reconciliation())
            self.assertFalse(app.schedule_pending_account_reconciliation())
            release_first.set()
            self.assertTrue(second_finished.wait(1))

        deadline = time.monotonic() + 1
        while time.monotonic() < deadline:
            with app._PENDING_ACCOUNT_RECONCILE_LOCK:
                if not app._PENDING_ACCOUNT_RECONCILE_RUNNING:
                    break
            time.sleep(0.01)
        self.assertEqual(state["calls"], 2)
        self.assertEqual(state["max_active"], 1)


if __name__ == "__main__":
    unittest.main()
