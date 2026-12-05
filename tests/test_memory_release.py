"""Finished jobs and idle periods return reconstructible memory safely."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

import app
from common import memory_release


class MemoryReleaseTests(unittest.TestCase):
    def test_process_release_collects_and_trims(self):
        with patch.object(memory_release.gc, "collect", return_value=17), \
                patch.object(memory_release, "_malloc_trim", return_value=True):
            self.assertEqual(
                memory_release.release_process_memory(),
                {"collected": 17, "trimmed": True},
            )

    def test_idle_release_skips_while_any_runtime_is_busy(self):
        with patch.object(app, "_runtime_memory_busy", return_value=True):
            self.assertEqual(
                app._release_idle_runtime_memory(),
                {"skipped": True, "reason": "runtime_busy"},
            )

    def test_idle_release_closes_workers_caches_and_trims(self):
        with patch.object(app, "_runtime_memory_busy", return_value=False), \
                patch.object(app, "_process_rss_bytes", side_effect=[900, 300]), \
                patch.object(app, "IDLE_RECOVERY", None), \
                patch.object(app, "_MAILBOX_ROWS_CACHE", [{}, {}]), \
                patch.object(app, "_MAILBOX_ROWS_CACHE_REFRESHING", False), \
                patch("register.protocol_sentinel.close_persistent_sentinel_workers", return_value=4), \
                patch("common.account_store.release_account_store_caches", return_value=7), \
                patch("common.memory_release.release_process_memory", return_value={"collected": 23, "trimmed": True}):
            result = app._release_idle_runtime_memory("test_idle")
        self.assertFalse(result["skipped"])
        self.assertEqual(result["sentinel_workers_closed"], 4)
        self.assertEqual(result["cache_rows_released"], 9)
        self.assertEqual(result["rss_before_bytes"], 900)
        self.assertEqual(result["rss_after_bytes"], 300)
        self.assertTrue(result["trimmed"])


if __name__ == "__main__":
    unittest.main()
