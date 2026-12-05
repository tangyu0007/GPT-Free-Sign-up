"""Sentinel SDK caching tests; no external network requests."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from register import protocol_sentinel as sentinel
from register.protocol_runtime import ProtocolRuntimeSettings, activate_runtime


class FakeSession:
    def __init__(self, versions: list[str]):
        self.versions = list(versions)
        self.calls: list[str] = []

    def get(self, url, **_kwargs):
        self.calls.append(str(url))
        if url == sentinel.SENTINEL_BOOTSTRAP_URL:
            version = self.versions.pop(0) if len(self.versions) > 1 else self.versions[0]
            sdk_url = f"https://sentinel.openai.com/sentinel/{version}/sdk.js"
            return SimpleNamespace(status_code=200, text=f'const sdk = "{sdk_url}";')
        return SimpleNamespace(status_code=200, text=f"sdk-source:{url}")


class SentinelSdkCacheTests(unittest.TestCase):
    def setUp(self):
        sentinel.clear_sentinel_sdk_cache()

    def tearDown(self):
        sentinel.clear_sentinel_sdk_cache()

    @staticmethod
    def load(session):
        return sentinel._load_live_sdk(
            session,
            user_agent="fixture-agent",
            sec_ch_ua="",
            accept_language="en-US",
        )

    def test_bootstrap_rechecks_after_five_minutes_without_redownloading_same_sdk(self):
        session = FakeSession(["version-a"])
        clock = [1000.0]
        runtime = ProtocolRuntimeSettings(
            sentinel_bootstrap_cache_ttl=300,
            sentinel_sdk_cache_ttl=86400,
        )
        with activate_runtime(runtime), patch.object(sentinel.time, "monotonic", side_effect=lambda: clock[0]):
            first = self.load(session)
            clock[0] += 301
            second = self.load(session)

        self.assertFalse(first[3])
        self.assertTrue(second[3])
        self.assertEqual(first[0:3], second[0:3])
        self.assertEqual(session.calls.count(sentinel.SENTINEL_BOOTSTRAP_URL), 2)
        self.assertEqual(sum(url.endswith("/sdk.js") and url != sentinel.SENTINEL_BOOTSTRAP_URL for url in session.calls), 1)

    def test_new_bootstrap_version_downloads_one_new_sdk(self):
        session = FakeSession(["version-a", "version-b"])
        clock = [2000.0]
        runtime = ProtocolRuntimeSettings(
            sentinel_bootstrap_cache_ttl=300,
            sentinel_sdk_cache_ttl=86400,
        )
        with activate_runtime(runtime), patch.object(sentinel.time, "monotonic", side_effect=lambda: clock[0]):
            first = self.load(session)
            clock[0] += 301
            second = self.load(session)

        self.assertNotEqual(first[0], second[0])
        self.assertNotEqual(first[2], second[2])
        self.assertEqual(session.calls.count(sentinel.SENTINEL_BOOTSTRAP_URL), 2)
        self.assertEqual(sum(url.endswith("/sdk.js") and url != sentinel.SENTINEL_BOOTSTRAP_URL for url in session.calls), 2)

    def test_concurrent_stale_generation_reuses_first_forced_refresh(self):
        session = FakeSession(["version-a"])
        runtime = ProtocolRuntimeSettings(
            sentinel_bootstrap_cache_ttl=300,
            sentinel_sdk_cache_ttl=86400,
        )
        with activate_runtime(runtime):
            original = self.load(session)
            refreshed = sentinel._load_live_sdk(
                session,
                user_agent="fixture-agent",
                sec_ch_ua="",
                accept_language="en-US",
                rejected_sdk_url=original[0],
                rejected_generation=original[2],
            )
            request_count = len(session.calls)
            reused = sentinel._load_live_sdk(
                session,
                user_agent="fixture-agent",
                sec_ch_ua="",
                accept_language="en-US",
                rejected_sdk_url=original[0],
                rejected_generation=original[2],
            )

        self.assertNotEqual(original[2], refreshed[2])
        self.assertEqual(refreshed[0:3], reused[0:3])
        self.assertEqual(len(session.calls), request_count)

    def test_cached_sdk_vm_error_forces_only_one_guarded_refresh(self):
        calls = []
        with patch.object(
            sentinel,
            "_load_live_sdk",
            side_effect=[
                ("https://sentinel.openai.com/sentinel/a/sdk.js", "old", 1, True),
                ("https://sentinel.openai.com/sentinel/b/sdk.js", "new", 2, False),
            ],
        ) as loader, patch.object(
            sentinel,
            "_build_live_sentinel_from_sdk",
            side_effect=[RuntimeError("sentinel_sdk_invalid_token: fixture"), ("token", "so", "cookie")],
        ) as builder:
            result = sentinel._build_live_sentinel(
                object(),
                "device",
                "oauth_create_account",
                user_agent="fixture-agent",
                sec_ch_ua="",
                diagnostic=calls.append,
                device_profile=None,
            )

        self.assertEqual(result, ("token", "so", "cookie"))
        self.assertEqual(loader.call_count, 2)
        self.assertEqual(builder.call_count, 2)
        self.assertIn("强制检查版本", calls[-1])


if __name__ == "__main__":
    unittest.main()
