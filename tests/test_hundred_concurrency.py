"""Exercise 100 real worker threads against loopback HTTP, never signup services."""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
import mail
from common import account_store
from common.registration_traffic import TRAFFIC_SINK, instrument_proxy_session
from pydantic import ValidationError
from register import protocol
from register.scheduling import ProxyConcurrencyLimiter, process_proxy_slot, run_registration_thread


class HundredConcurrencyTests(unittest.TestCase):
    def test_api_accepts_one_hundred_and_rejects_over_the_limit(self):
        request = app.StartRequest(total=100, concurrency=100)
        self.assertEqual(request.concurrency, 100)
        self.assertEqual(request.quantity_mode, "unlimited")
        with self.assertRaises(ValidationError):
            app.StartRequest(total=100, concurrency=101)

    def test_real_protocol_dispatch_reaches_one_hundred_loopback_requests(self):
        lock, release = threading.Lock(), threading.Event()
        counts = {"active": 0, "peak": 0, "requests": 0}
        class Server(ThreadingHTTPServer):
            request_queue_size = 256
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                with lock:
                    counts["active"] += 1
                    counts["requests"] += 1
                    counts["peak"] = max(counts["peak"], counts["active"])
                try:
                    release.wait(timeout=12)
                    self.send_response(200)
                    self.send_header("Content-Length", "2")
                    self.end_headers()
                    self.wfile.write(b"ok")
                finally:
                    with lock:
                        counts["active"] -= 1
            def log_message(self, *_args):
                pass
        server = Server(("127.0.0.1", 0), Handler)
        serving = threading.Thread(target=server.serve_forever, daemon=True)
        serving.start()
        emails = [f"worker-{index}@example.invalid" for index in range(100)]
        worker_names = set()
        def worker(index, **kwargs):
            from curl_cffi import requests
            with lock:
                worker_names.add(threading.current_thread().name)
            callback = kwargs["task_event"]
            callback(index, "running", email=kwargs["fixed_email"])
            metrics = kwargs["registration_metrics"]
            token = TRAFFIC_SINK.set(metrics)
            try:
                with requests.Session(trust_env=False) as session:
                    instrument_proxy_session(session, "")
                    response = session.get(f"http://127.0.0.1:{server.server_port}/", timeout=15)
                    self.assertEqual(response.content, b"ok")
                record = {"email": kwargs["fixed_email"], "registration_metrics": metrics.snapshot()}
                callback(index, "success", email=record["email"], registration_metrics=record["registration_metrics"])
                return record
            finally:
                TRAFFIC_SINK.reset(token)

        async def run_register(config, **kwargs):
            from register.batch import run_register as dispatch
            pending = asyncio.create_task(dispatch(config, **kwargs))
            deadline = time.monotonic() + 10
            try:
                while counts["peak"] < 100 and not pending.done() and time.monotonic() < deadline:
                    await asyncio.sleep(0.01)
            finally:
                release.set()
            return await pending
        job = app.JobState()
        params = {"total": 100, "concurrency": 100, "engine": "protocol", "mail_type": "icloud_api"}
        job.reset(params)
        config = {"registration": {"engine": "protocol", "max_transient_retries": 0}, "mail": {}, "proxy": {"enabled": False}}
        try:
            with patch.object(app, "JOB", job), patch.object(app, "engine", return_value={"run_register": run_register}), patch.object(app, "effective_config", return_value=config), patch.object(app, "resolve_group", return_value="fixture"), patch.object(mail, "release_stale_in_use", return_value=0), patch.object(mail, "count_pool_capacity", return_value={"available": 100, "total": 100, "emails": emails}), patch.object(protocol, "resolve_proxy_pool", return_value=[]), patch.object(protocol, "register_one", side_effect=worker):
                asyncio.run(app._run_job_async(params))
        finally:
            release.set()
            server.shutdown()
            server.server_close()
            serving.join(timeout=2)
        self.assertEqual(counts["peak"], 100)
        self.assertEqual(counts["requests"], 100)
        self.assertEqual(counts["active"], 0)
        self.assertEqual(len(worker_names), 100)
        self.assertEqual(job.success, 100)
        self.assertEqual(len(job.tasks), 100)
        self.assertEqual({card["email"] for card in job.tasks.values()}, set(emails))
        self.assertTrue(all(card["registration_metrics"]["total_bytes"] == 2 for card in job.tasks.values()))
        print(json.dumps({"loopback_http_peak_concurrency": counts["peak"], "worker_threads": len(worker_names), "completed_mock_tasks": job.success}))

    def test_one_hundred_concurrent_account_writes_keep_every_record(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "accounts.json"
            database = Path(directory) / "accounts.sqlite3"
            with patch.object(account_store, "ACCOUNTS_FILE", path), patch.object(account_store, "ACCOUNTS_DB_FILE", database):
                def save(index):
                    account_store.upsert_account_record({"email": f"saved-{index}@example.invalid", "registration_metrics": {"elapsed_seconds": index + 1, "total_bytes": index + 1, "complete": True}}, path)
                with ThreadPoolExecutor(max_workers=100) as pool:
                    list(pool.map(save, range(100)))
                self.assertEqual(account_store.count_accounts(path), 100)
                self.assertEqual(len(account_store.account_email_set(path)), 100)
                summary = account_store.registration_metric_summary(path)
                self.assertEqual(summary["duration_samples"], 100)
                self.assertEqual(summary["traffic_samples"], 100)
                self.assertEqual(summary["average_elapsed_seconds"], 50.5)

    def test_protocol_drain_finishes_active_task_and_cancels_queued_dispatch(self):
        emails = [f"drain-{index}@example.invalid" for index in range(1, 4)]
        draining = [False]
        calls = []
        events = []

        async def worker(_function, index, **kwargs):
            calls.append(index)
            kwargs["task_event"](index, "running", email=kwargs["fixed_email"])
            draining[0] = True
            await asyncio.sleep(0.02)
            kwargs["task_event"](index, "success", email=kwargs["fixed_email"], step="注册完成")
            return {"email": kwargs["fixed_email"]}

        config = {
            "registration": {"engine": "protocol", "max_transient_retries": 0},
            "mail": {},
            "proxy": {"enabled": False},
        }
        with patch.object(mail, "release_stale_in_use", return_value=0), \
                patch.object(mail, "count_pool_capacity", return_value={
                    "available": 3, "total": 3, "emails": emails,
                }), \
                patch.object(protocol, "run_registration_thread", side_effect=worker):
            results = asyncio.run(protocol.run_protocol_register(
                config,
                total=3,
                concurrency=1,
                provider_type="icloud_api",
                drain_check=lambda: draining[0],
                task_event=lambda index, status=None, **fields: events.append((index, status, fields)),
            ))

        self.assertEqual(calls, [1])
        self.assertEqual([row["email"] for row in results], [emails[0]])
        cancelled = {index for index, status, _fields in events if status == "cancelled"}
        self.assertEqual(cancelled, {2, 3})

    def test_cancelled_thread_keeps_its_slot_until_the_worker_exits(self):
        entered, release, finished = threading.Event(), threading.Event(), threading.Event()
        def work():
            entered.set()
            release.wait(timeout=3)
            finished.set()
        async def run():
            task = asyncio.create_task(run_registration_thread(work))
            while not entered.is_set():
                await asyncio.sleep(0.005)
            task.cancel()
            await asyncio.sleep(0.02)
            self.assertFalse(task.done())
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(finished.is_set())
        asyncio.run(run())

    def test_same_proxy_is_exclusive_across_background_event_loops(self):
        first_entered = threading.Event()
        second_entered = threading.Event()
        release_first = threading.Event()
        lock = threading.Lock()
        counts = {"active": 0, "peak": 0}
        waits = []
        proxy = "socks5h://fixture-user:fixture-pass@127.0.0.1:19090"

        def run_slot(name, entered, wait_for_release=False):
            async def work():
                limiter = ProxyConcurrencyLimiter()
                async with limiter.slot(
                    proxy,
                    stop_check=lambda: False,
                    on_wait=lambda: waits.append(name),
                ):
                    with lock:
                        counts["active"] += 1
                        counts["peak"] = max(counts["peak"], counts["active"])
                    entered.set()
                    try:
                        if wait_for_release:
                            await asyncio.to_thread(release_first.wait, 3)
                        else:
                            await asyncio.sleep(0.02)
                    finally:
                        with lock:
                            counts["active"] -= 1
            asyncio.run(work())

        first = threading.Thread(
            target=run_slot, args=("foreground", first_entered, True), daemon=True
        )
        second = threading.Thread(
            target=run_slot, args=("background", second_entered), daemon=True
        )
        first.start()
        self.assertTrue(first_entered.wait(timeout=2))
        second.start()
        time.sleep(0.1)
        self.assertFalse(second_entered.is_set())
        self.assertIn("background", waits)
        release_first.set()
        first.join(timeout=3)
        second.join(timeout=3)
        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertTrue(second_entered.is_set())
        self.assertEqual(counts["peak"], 1)

    def test_synchronous_recovery_shares_foreground_proxy_gate(self):
        foreground_entered = threading.Event()
        recovery_entered = threading.Event()
        release = threading.Event()
        waited = threading.Event()
        proxy = "http://fixture-user:fixture-pass@127.0.0.1:19091"

        def foreground():
            async def work():
                limiter = ProxyConcurrencyLimiter()
                async with limiter.slot(proxy, stop_check=lambda: False, on_wait=lambda: None):
                    foreground_entered.set()
                    await asyncio.to_thread(release.wait, 3)
            asyncio.run(work())

        def recovery():
            with process_proxy_slot(
                proxy,
                stop_check=lambda: False,
                on_wait=waited.set,
            ):
                recovery_entered.set()

        first = threading.Thread(target=foreground, daemon=True)
        second = threading.Thread(target=recovery, daemon=True)
        first.start()
        self.assertTrue(foreground_entered.wait(timeout=2))
        second.start()
        self.assertTrue(waited.wait(timeout=2))
        self.assertFalse(recovery_entered.is_set())
        release.set()
        first.join(timeout=3)
        second.join(timeout=3)
        self.assertTrue(recovery_entered.is_set())
        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())

    def test_concurrent_protocol_batches_keep_independent_statistics(self):
        barrier = threading.Barrier(2)
        observed = []
        sentinel = {
            "done": 77,
            "success": 66,
            "fail": 5,
            "skipped": 6,
            "start_time": 1.0,
        }

        def capacity(_mail_config, **kwargs):
            email = str(kwargs.get("fixed_email") or "")
            return {
                "available": 1,
                "total": 1,
                "emails": [email],
                "fixed_email_mode": "exact_primary",
            }

        def register(_index, **kwargs):
            batch = kwargs["batch_stats"]
            batch_lock = kwargs["batch_stats_lock"]
            observed.append((id(batch), batch, batch_lock))
            barrier.wait(timeout=3)
            with batch_lock:
                batch["done"] += 1
                batch["success"] += 1
            return {"email": kwargs["fixed_email"]}

        config = {
            "registration": {"max_transient_retries": 0},
            "mail": {},
            "proxy": {"enabled": False},
        }

        async def run_both():
            return await asyncio.gather(
                protocol.run_protocol_register(config, total=1, concurrency=1,
                    fixed_email="foreground@example.invalid"),
                protocol.run_protocol_register(config, total=1, concurrency=1,
                    fixed_email="background@example.invalid"),
            )

        with patch.object(mail, "release_stale_in_use", return_value=0), \
                patch.object(mail, "count_pool_capacity", side_effect=capacity), \
                patch.object(protocol, "register_one", side_effect=register), \
                patch.object(protocol, "stats", sentinel):
            results = asyncio.run(run_both())

        self.assertEqual([len(result) for result in results], [1, 1])
        self.assertEqual(len({item[0] for item in observed}), 2)
        self.assertTrue(all(item[1]["done"] == 1 and item[1]["success"] == 1 for item in observed))
        self.assertEqual(sentinel["done"], 77)
        self.assertEqual(sentinel["success"], 66)


if __name__ == "__main__":
    unittest.main()
