"""Persistent Sentinel workers release Node memory only after becoming idle."""
from __future__ import annotations

import sys
import threading
import unittest
import io
import json
import os
import select
from types import SimpleNamespace
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from register import protocol_sentinel as sentinel


class SentinelWorkerIdleTests(unittest.TestCase):
    @unittest.skipUnless(hasattr(select, "poll"), "requires poll-capable pipes")
    def test_persistent_worker_accepts_fd_above_select_limit(self):
        import resource

        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if hard <= 1050:
            self.skipTest("file descriptor limit is too low")
        resource.setrlimit(resource.RLIMIT_NOFILE, (max(soft, 1051), hard))
        read_fd, write_fd = os.pipe()
        high_fd = 1050
        try:
            os.dup2(read_fd, high_fd)
            os.close(read_fd)
            read_fd = -1
            os.write(write_fd, (json.dumps({
                "id": 1, "ok": True, "result": {"verified": True},
            }) + "\n").encode())
            with os.fdopen(high_fd, "r") as reader:
                process = SimpleNamespace(
                    stdin=io.StringIO(), stdout=reader, poll=lambda: None,
                )
                worker = sentinel._PersistentSentinelWorker()
                with patch.object(worker, "_start_locked", return_value=process):
                    self.assertEqual(worker._run_locked({"flow": "test"}, 2), {"verified": True})
        finally:
            if read_fd >= 0:
                os.close(read_fd)
            os.close(write_fd)
            resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))

    @staticmethod
    def worker_with_process(last_used=100.0):
        worker = sentinel._PersistentSentinelWorker()
        process = Mock()
        process.poll.return_value = None
        process.stdin = Mock()
        worker._proc = process
        worker._last_used = last_used
        return worker, process

    def test_idle_process_is_closed_but_worker_remains_reusable(self):
        worker, process = self.worker_with_process()
        self.assertTrue(worker.close_if_idle(60, now=161))
        self.assertIsNone(worker._proc)
        process.stdin.close.assert_called_once()
        process.terminate.assert_called_once()
        process.wait.assert_called_once_with(timeout=1.5)

    def test_recent_process_is_kept(self):
        worker, process = self.worker_with_process(last_used=150)
        self.assertFalse(worker.close_if_idle(60, now=161))
        self.assertIs(worker._proc, process)
        process.terminate.assert_not_called()

    def test_worker_in_use_is_never_interrupted(self):
        worker, process = self.worker_with_process()
        entered = threading.Event()
        release = threading.Event()

        def hold_worker():
            with worker._running():
                entered.set()
                release.wait(2)

        thread = threading.Thread(target=hold_worker)
        thread.start()
        self.assertTrue(entered.wait(1))
        self.assertFalse(worker.close_if_idle(0, now=1000))
        self.assertIs(worker._proc, process)
        release.set()
        thread.join(2)
        self.assertFalse(thread.is_alive())

    def test_configured_pool_accepts_thirty_two_workers_and_caps_at_forty_eight(self):
        for configured, expected in ((32, 32), (99, 48)):
            with self.subTest(configured=configured):
                workers = []
                with (
                    patch.object(sentinel, "_PERSISTENT_WORKERS", workers),
                    patch.object(sentinel, "_PERSISTENT_WORKER_CURSOR", 0),
                    patch.object(
                        sentinel,
                        "current_runtime_settings",
                        return_value=SimpleNamespace(
                            sentinel_worker_pool_size=configured
                        ),
                    ),
                    patch.object(sentinel, "_ensure_persistent_worker_reaper"),
                ):
                    worker = sentinel._get_persistent_worker()
                self.assertEqual(len(workers), expected)
                self.assertIs(worker, workers[0])

    def test_pool_reuses_warm_lane_before_starting_processless_lane(self):
        warm = Mock()
        warm.has_live_process.return_value = True
        warm.run_if_available.return_value = (True, {"proof": "ok"})
        cold = Mock()
        cold.has_live_process.return_value = False
        with (
            patch.object(sentinel, "_PERSISTENT_WORKERS", [cold, warm]),
            patch.object(
                sentinel,
                "_get_persistent_worker",
                return_value=cold,
            ),
        ):
            result = sentinel._run_persistent_sentinel({"mode": "proof"}, 1)
        self.assertEqual(result, {"proof": "ok"})
        warm.run_if_available.assert_called_once()
        cold.run_if_available.assert_not_called()

    def test_pool_starts_cold_lane_when_all_warm_lanes_are_busy(self):
        warm = Mock()
        warm.has_live_process.return_value = True
        warm.run_if_available.return_value = (False, None)
        cold = Mock()
        cold.has_live_process.return_value = False
        cold.run_if_available.return_value = (True, {"token": "ok"})
        with (
            patch.object(sentinel, "_PERSISTENT_WORKERS", [cold, warm]),
            patch.object(
                sentinel,
                "_get_persistent_worker",
                return_value=cold,
            ),
        ):
            result = sentinel._run_persistent_sentinel({"mode": "token"}, 1)
        self.assertEqual(result, {"token": "ok"})
        warm.run_if_available.assert_called_once()
        cold.run_if_available.assert_called_once()

    def test_close_pool_reports_live_processes_and_clears_workers(self):
        live, _process = self.worker_with_process()
        cold = sentinel._PersistentSentinelWorker()
        workers = [live, cold]
        with patch.object(sentinel, "_PERSISTENT_WORKERS", workers):
            self.assertEqual(sentinel.close_persistent_sentinel_workers(), 1)
            self.assertEqual(workers, [])
        self.assertIsNone(live._proc)


if __name__ == "__main__":
    unittest.main()
