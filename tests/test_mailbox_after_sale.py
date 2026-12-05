import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from app import _mailbox_after_sale_candidate
from mailbox_after_sale import MailboxAfterSaleWorker


EMAIL = "broken+split1@icloud.com"


class MailboxAfterSaleWorkerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue.json"

    def test_queue_is_persistent_and_deduplicated(self):
        worker = MailboxAfterSaleWorker(self.path, lambda *_args, **_kwargs: {})
        self.assertTrue(worker.enqueue(EMAIL, "g1", "timeout"))
        self.assertFalse(worker.enqueue(EMAIL.upper(), "g2", "again"))
        restored = MailboxAfterSaleWorker(self.path, lambda *_args, **_kwargs: {})
        snapshot = restored.snapshot()
        self.assertEqual(snapshot["pending"], 1)
        value = restored._read_unlocked()["items"][0]
        self.assertEqual(value["group_id"], "g1")
        self.assertEqual(value["reason"], "timeout")

    def test_success_survives_worker_restart_and_removes_item(self):
        first = MailboxAfterSaleWorker(self.path, lambda *_args, **_kwargs: {})
        first.enqueue(EMAIL, "g1", "timeout")
        called = threading.Event()

        def runner(email, group_id, **_kwargs):
            self.assertEqual(email, EMAIL)
            self.assertEqual(group_id, "g1")
            called.set()
            return {"ok": True, "added": 1}

        second = MailboxAfterSaleWorker(self.path, runner)
        second.start()
        self.assertTrue(called.wait(2))
        for _ in range(20):
            if second.snapshot()["pending"] == 0:
                break
            time.sleep(0.02)
        second.stop()
        self.assertEqual(second.snapshot()["pending"], 0)

    def test_rate_limit_is_saved_for_later_retry(self):
        clock = [1000.0]

        class Limited(RuntimeError):
            kind = "rate_limited"
            retry_after = 45

        called = threading.Event()

        def runner(*_args, **_kwargs):
            called.set()
            raise Limited("HTTP 429")

        worker = MailboxAfterSaleWorker(self.path, runner, clock=lambda: clock[0])
        worker.enqueue(EMAIL)
        worker.start()
        self.assertTrue(called.wait(2))
        for _ in range(20):
            item = worker._read_unlocked()["items"][0]
            if item["attempts"]:
                break
            time.sleep(0.02)
        worker.stop()
        item = worker._read_unlocked()["items"][0]
        self.assertEqual(item["attempts"], 1)
        self.assertEqual(item["retry_at"], 1045.0)

    def test_not_replaceable_is_terminal(self):
        worker = MailboxAfterSaleWorker(
            self.path,
            lambda *_args, **_kwargs: {
                "ok": False,
                "kind": "not_replaceable",
                "message": "pickup healthy",
            },
        )
        worker.enqueue(EMAIL)
        worker.start()
        for _ in range(50):
            if worker.snapshot()["pending"] == 0:
                break
            time.sleep(0.02)
        worker.stop()
        self.assertEqual(worker.snapshot()["pending"], 0)

    def test_untracked_is_terminal(self):
        worker = MailboxAfterSaleWorker(
            self.path,
            lambda *_args, **_kwargs: {
                "ok": False,
                "kind": "untracked",
                "message": "original CDK not found",
            },
        )
        worker.enqueue(EMAIL)
        worker.start()
        for _ in range(50):
            if worker.snapshot()["pending"] == 0:
                break
            time.sleep(0.02)
        worker.stop()
        self.assertEqual(worker.snapshot()["pending"], 0)

    def test_large_duplicate_burst_persists_while_supplier_call_is_busy(self):
        class Stopped(RuntimeError):
            kind = "stopped"

        entered = threading.Event()

        def runner(_email, _group_id, *, stop_check):
            entered.set()
            while not stop_check():
                time.sleep(0.005)
            raise Stopped("stopped")

        worker = MailboxAfterSaleWorker(self.path, runner)
        worker.start()
        started = time.monotonic()
        for index in range(1000):
            self.assertTrue(worker.enqueue(f"broken-{index}@example.invalid", "g1", "timeout"))
        for index in range(1000):
            self.assertFalse(worker.enqueue(f"BROKEN-{index}@EXAMPLE.INVALID", "g2", "again"))
        self.assertLess(time.monotonic() - started, 3.0)
        self.assertTrue(entered.wait(2))
        deadline = time.monotonic() + 2
        persisted = 0
        while time.monotonic() < deadline:
            if self.path.exists():
                persisted = len(json.loads(self.path.read_text(encoding="utf-8"))["items"])
                if persisted == 1000:
                    break
            time.sleep(0.02)
        self.assertEqual(persisted, 1000)
        worker.stop()
        restored = MailboxAfterSaleWorker(self.path, lambda *_args, **_kwargs: {})
        self.assertEqual(restored.snapshot()["pending"], 1000)

    def test_corrupt_json_is_preserved_and_reported(self):
        self.path.write_text("{broken", encoding="utf-8")
        messages = []
        worker = MailboxAfterSaleWorker(
            self.path,
            lambda *_args, **_kwargs: {},
            log=lambda text, level=None: messages.append((text, level)),
        )
        self.assertEqual(worker.snapshot()["pending"], 0)
        preserved = list(self.path.parent.glob(self.path.name + ".corrupt-*"))
        self.assertEqual(len(preserved), 1)
        self.assertEqual(preserved[0].read_text(encoding="utf-8"), "{broken")
        self.assertIn("原文件已保留", worker.snapshot()["last_message"])
        self.assertTrue(messages)

    def test_sqlite_header_is_never_treated_as_json_or_renamed(self):
        original = b"SQLite format 3\x00" + b"\x00" * 64
        self.path.write_bytes(original)
        worker = MailboxAfterSaleWorker(self.path, lambda *_args, **_kwargs: {})
        snapshot = worker.snapshot()
        self.assertIn("SQLite", snapshot["storage_error"])
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(list(self.path.parent.glob(self.path.name + ".corrupt-*")), [])


class MailboxAfterSaleCandidateTests(unittest.TestCase):
    def test_concrete_code_delivery_failures_are_candidates(self):
        for detail in (
            "本次邮箱未收到验证码，正在切换新邮箱重试",
            "验证码未投递，邮箱已隔离",
            "等待凭据登录验证码超时",
            "Mailbox slot unavailable; pickup_timeout=95",
        ):
            with self.subTest(detail=detail):
                candidate = _mailbox_after_sale_candidate({
                    "email": "BROKEN@EXAMPLE.INVALID",
                    "error": detail,
                })
                self.assertIsNotNone(candidate)
                self.assertEqual(candidate[0], "broken@example.invalid")

    def test_task_level_or_addressless_errors_are_not_candidates(self):
        self.assertIsNone(_mailbox_after_sale_candidate({
            "email": "healthy@example.invalid",
            "error": "当前代理连接失败",
        }))
        self.assertIsNone(_mailbox_after_sale_candidate({
            "error": "本次邮箱未收到验证码",
        }))


if __name__ == "__main__":
    unittest.main()
