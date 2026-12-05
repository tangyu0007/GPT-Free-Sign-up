"""Registration traces keep each account's events intact under concurrency."""
from __future__ import annotations

import json
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common import registration_trace


class RegistrationTraceTests(unittest.TestCase):
    def test_other_account_can_write_while_one_trace_lock_is_held(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(registration_trace, "TRACE_DIR", Path(folder)):
                first = registration_trace.RegistrationTrace(1)
                second = registration_trace.RegistrationTrace(2)
                for _ in range(20):
                    if registration_trace._trace_lock(first.path) is not registration_trace._trace_lock(second.path):
                        break
                    second = registration_trace.RegistrationTrace(2)
                else:
                    self.fail("could not select two independent trace locks")

                finished = threading.Event()
                lock = registration_trace._trace_lock(first.path)
                lock.acquire()
                try:
                    writer = threading.Thread(
                        target=lambda: (second.event("running", step="other account"), finished.set()),
                        daemon=True,
                    )
                    writer.start()
                    self.assertTrue(finished.wait(1), "another account blocked on this trace")
                finally:
                    lock.release()
                writer.join(timeout=1)
                self.assertFalse(writer.is_alive())

    def test_same_trace_remains_valid_jsonl_with_many_writers(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(registration_trace, "TRACE_DIR", Path(folder)):
                trace = registration_trace.RegistrationTrace(1)
                with ThreadPoolExecutor(max_workers=16) as pool:
                    list(pool.map(
                        lambda n: trace.event("running", step=f"stage {n}"),
                        range(320),
                    ))
                lines = trace.path.read_text(encoding="utf-8").splitlines()
                rows = [json.loads(line) for line in lines]
                self.assertEqual(len(rows), 321)
                self.assertEqual(rows[0]["type"], "trace_started")
                self.assertEqual(
                    {row["step"] for row in rows[1:]},
                    {f"stage {n}" for n in range(320)},
                )


if __name__ == "__main__":
    unittest.main()
