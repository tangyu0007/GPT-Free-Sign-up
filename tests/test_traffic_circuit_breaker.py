from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import app
from traffic_circuit_breaker import (
    ProxyTrafficCircuitBreaker,
    is_proxy_quota_rejection,
)


REJECTION = (
    "us.rrp.bestgo.work:10000 · curl: (97) "
    "User was rejected by the SOCKS5 server (1 1)"
)


class ProxyTrafficCircuitBreakerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.path = Path(self.temporary.name) / "breaker.json"
        self.clock = [100.0]
        self.breaker = ProxyTrafficCircuitBreaker(
            self.path,
            threshold=5,
            window_seconds=30,
            clock=lambda: self.clock[0],
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_only_explicit_socks_rejection_matches(self):
        self.assertTrue(is_proxy_quota_rejection(REJECTION))
        self.assertFalse(is_proxy_quota_rejection("curl: (28) connection timed out"))
        self.assertFalse(is_proxy_quota_rejection("curl: (97) cannot complete SOCKS5 connection"))

    def test_single_rejection_does_not_trip(self):
        self.assertFalse(self.breaker.observe(REJECTION))
        self.assertFalse(self.breaker.is_tripped())
        self.assertFalse(self.path.exists())

    def test_five_rejections_trip_and_survive_restart(self):
        for index in range(4):
            self.clock[0] += 1
            self.assertFalse(self.breaker.observe(REJECTION), index)
        self.clock[0] += 1
        self.assertTrue(self.breaker.observe(REJECTION))
        state = self.breaker.snapshot()
        self.assertTrue(state["tripped"])
        self.assertEqual(state["endpoint"], "us.rrp.bestgo.work:10000")
        self.assertNotIn("password", self.path.read_text(encoding="utf-8"))
        restored = ProxyTrafficCircuitBreaker(self.path)
        self.assertTrue(restored.is_tripped())

    def test_old_and_unrelated_errors_do_not_combine(self):
        for _ in range(3):
            self.breaker.observe(REJECTION)
        self.clock[0] += 31
        for _ in range(4):
            self.assertFalse(self.breaker.observe(REJECTION))
        self.assertFalse(self.breaker.observe("curl: (28) timed out"))
        self.assertFalse(self.breaker.is_tripped())

    def test_reset_requires_explicit_action(self):
        for _ in range(5):
            self.breaker.observe(REJECTION)
        self.assertTrue(self.breaker.is_tripped())
        self.breaker.reset()
        self.assertFalse(self.breaker.is_tripped())

    def test_manual_guard_can_trip_immediately(self):
        self.assertTrue(self.breaker.trip(
            "B2Proxy 线路保护已触发",
            endpoint="us.rrp.bestgo.work:10000",
            source="manual_guard",
            remaining_gb=0.05,
        ))
        state = self.breaker.snapshot()
        self.assertTrue(state["tripped"])
        self.assertEqual(state["source"], "manual_guard")
        self.assertEqual(state["remaining_gb"], 0.05)
        self.assertFalse(self.breaker.trip("重复触发"))

    def test_sqlite_header_is_never_renamed_or_overwritten(self):
        payload = b"SQLite format 3\x00" + b"production-data"
        self.path.write_bytes(payload)
        breaker = ProxyTrafficCircuitBreaker(self.path)
        self.assertTrue(breaker.is_tripped())
        self.assertEqual(self.path.read_bytes(), payload)
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])


class GlobalTrafficStopTests(unittest.TestCase):
    class Idle:
        def __init__(self):
            self.calls = []

        def set_enabled(self, enabled, pause_reason=None):
            self.calls.append((enabled, pause_reason))

    class AfterSale:
        def __init__(self):
            self.stopped = False

        def stop(self, timeout=0):
            self.stopped = True

    def test_enforcement_stops_every_producer(self):
        idle = self.Idle()
        after_sale = self.AfterSale()
        with tempfile.TemporaryDirectory() as directory:
            breaker = ProxyTrafficCircuitBreaker(Path(directory) / "breaker.json", threshold=2)
            breaker.observe(REJECTION)
            breaker.observe(REJECTION)
            with patch.object(app, "TRAFFIC_BREAKER", breaker), \
                    patch.object(app, "IDLE_RECOVERY", idle), \
                    patch.object(app, "MAILBOX_AFTER_SALE", after_sale):
                with app.JOB.lock:
                    original = (
                        app.JOB.running,
                        app.JOB.stop_requested,
                        app.JOB.drain_requested,
                        app.JOB.paused,
                    )
                    app.JOB.running = True
                    app.JOB.stop_requested = False
                    app.JOB.drain_requested = False
                    app.JOB.paused = True
                try:
                    app._enforce_traffic_circuit_breaker()
                    self.assertTrue(app.JOB.stop_requested)
                    self.assertTrue(app.JOB.drain_requested)
                    self.assertFalse(app.JOB.paused)
                    self.assertEqual(idle.calls, [(False, "traffic_exhausted")])
                    self.assertTrue(after_sale.stopped)
                finally:
                    with app.JOB.lock:
                        (
                            app.JOB.running,
                            app.JOB.stop_requested,
                            app.JOB.drain_requested,
                            app.JOB.paused,
                        ) = original

if __name__ == "__main__":
    unittest.main()
