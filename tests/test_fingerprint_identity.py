"""Regression coverage for stable, internally consistent account identities."""
from __future__ import annotations

import sys
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common import account_health, trial_eligibility  # noqa: E402
from register import protocol  # noqa: E402


class FingerprintIdentityTests(unittest.TestCase):
    def test_parallel_philippines_fingerprints_use_each_visible_combo_once(self):
        profile = protocol.REGISTER_BROWSER_PROFILES[0]
        with (
            patch.object(protocol, "REGISTER_BROWSER_PROFILES", (profile,)),
            patch.object(protocol, "_proxy_country_code", return_value="PH"),
            patch.object(protocol._claim_fingerprint_combo, "_state", {}, create=True),
        ):
            with ThreadPoolExecutor(max_workers=20) as pool:
                fingerprints = list(pool.map(
                    lambda _: protocol._make_browser_fingerprint("fixture-proxy"),
                    range(50),
                ))

        visible = {
            (
                item["impersonate"], item["screen"],
                item["hardware_concurrency"], item["device_memory"],
                item["device_pixel_ratio"], item["webgl_renderer"],
            )
            for item in fingerprints
        }
        self.assertEqual(len(visible), 50)
        self.assertEqual(len({item["profile_id"] for item in fingerprints}), 50)
        self.assertEqual(len({item["sentinel_sid"] for item in fingerprints}), 50)
        self.assertTrue(all(
            item["country"] == "PH"
            and item["locale"] == "en-PH"
            and item["timezone"] == "Asia/Manila"
            and item["timezone_offset_min"] == "-480"
            and item["impersonate"] == profile["impersonate"]
            and f"Firefox/{profile['full_version']}" in item["user_agent"]
            for item in fingerprints
        ))

    def test_clearance_user_agent_cannot_replace_an_established_browser(self):
        original = protocol._complete_browser_fingerprint(
            {"impersonate": "firefox144", "profile_id": "stable-profile"}
        )
        other_firefox = (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "rv:147.0 Gecko/20100101 Firefox/147.0"
        )

        self.assertEqual(
            protocol._fingerprint_with_user_agent(original, other_firefox),
            original,
        )
        headers = {"User-Agent": original["user_agent"]}
        with patch.object(
            protocol, "headers_with_clearance", return_value=headers
        ) as clearance:
            protocol._headers_with_clearance(
                headers,
                "https://auth.openai.com/fixture",
                user_agent_override=other_firefox,
            )
        self.assertEqual(clearance.call_args.args[3], original["user_agent"])

    def test_firefox_profile_removes_legacy_chromium_client_hints(self):
        fingerprint = protocol._complete_browser_fingerprint(
            {
                "impersonate": "firefox144",
                "user_agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "rv:144.0 Gecko/20100101 Firefox/144.0"
                ),
                "sec_ch_ua": '"Chromium";v="145"',
                "sec_ch_ua_full_version_list": '"Chromium";v="145.0.0.0"',
            }
        )

        self.assertEqual(fingerprint["major"], "144")
        self.assertEqual(fingerprint["impersonate"], "firefox144")
        self.assertEqual(fingerprint["sec_ch_ua"], "")
        self.assertEqual(fingerprint["sec_ch_ua_full_version_list"], "")
        headers = protocol._header_fingerprint(
            {
                "User-Agent": "legacy",
                "Sec-CH-UA": '"Chromium";v="145"',
                "sec-ch-ua-platform": '"Windows"',
            },
            fingerprint,
        )
        self.assertFalse(any(key.lower().startswith("sec-ch-") for key in headers))

    def test_legacy_chrome_account_keeps_its_supported_tls_and_http_identity(self):
        fingerprint = protocol._complete_browser_fingerprint(
            {
                "impersonate": "chrome145",
                "user_agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/145.0.0.0 Safari/537.36"
                ),
                "sec_ch_ua": '"Chromium";v="145", "Google Chrome";v="145"',
            }
        )

        self.assertEqual(fingerprint["impersonate"], "chrome145")
        self.assertEqual(fingerprint["major"], "145")
        self.assertIn("Chrome/145.0.0.0", fingerprint["user_agent"])
        self.assertIn("Chromium", fingerprint["sec_ch_ua"])

    def test_health_reuses_nested_registration_fingerprint(self):
        record = {
            "email": "nested@example.invalid",
            "device_id": "stable-device",
            "fingerprint": {
                "impersonate": "firefox144",
                "major": "144",
                "full_version": "144.0",
                "user_agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "rv:144.0 Gecko/20100101 Firefox/144.0"
                ),
                "accept_language": "en-PH,en;q=0.9,fil;q=0.8",
                "locale": "en-PH",
                "timezone": "Asia/Manila",
                "timezone_offset_min": "-480",
            },
        }

        identity = account_health._request_identity(record)

        self.assertEqual(identity["impersonate"], "firefox144")
        self.assertIn("Firefox/144.0", identity["user_agent"])
        self.assertEqual(identity["accept_language"], "en-PH,en;q=0.9,fil;q=0.8")
        self.assertEqual(identity["locale"], "en-PH")
        self.assertEqual(identity["timezone"], "Asia/Manila")
        self.assertEqual(identity["timezone_offset_min"], "-480")
        self.assertEqual(identity["device_id"], "stable-device")

    def test_health_never_sends_chromium_hints_with_firefox_tls(self):
        identity = account_health._request_identity(
            {
                "email": "legacy@example.invalid",
                "tls_impersonate": "firefox147",
                "sec_ch_ua": '"Chromium";v="145"',
            }
        )

        self.assertEqual(identity["sec_ch_ua"], "")
        headers = account_health._identity_headers(identity)
        self.assertFalse(any(key.lower().startswith("sec-ch-") for key in headers))

    def test_health_repairs_a_stored_tls_and_user_agent_version_mismatch(self):
        identity = account_health._request_identity(
            {
                "email": "legacy-mismatch@example.invalid",
                "fingerprint": {
                    "impersonate": "firefox144",
                    "user_agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "rv:147.0 Gecko/20100101 Firefox/147.0"
                    ),
                },
            }
        )

        self.assertEqual(identity["impersonate"], "firefox144")
        self.assertIn("Firefox/144.0", identity["user_agent"])
        self.assertNotIn("Firefox/147.0", identity["user_agent"])

    def test_offer_check_uses_the_resolved_account_timezone(self):
        response = Mock(status_code=200, text="")
        response.json.return_value = {
            "accounts": {
                "default": {
                    "account": {"plan_type": "plus", "is_deactivated": False},
                    "entitlement": {"has_active_subscription": True},
                    "eligible_promo_campaigns": {},
                }
            }
        }
        session = Mock()
        session.get.return_value = response
        identity = {
            "impersonate": "firefox144",
            "locale": "en-PH",
            "timezone_offset_min": "-480",
        }
        with (
            patch.object(trial_eligibility, "_session", return_value=session),
            patch.object(trial_eligibility, "_request_identity", return_value=identity),
            patch.object(trial_eligibility, "_identity_headers", return_value={}),
        ):
            trial_eligibility.check_trial_eligibility(
                {"access_token": "fixture-at", "plan_type": "plus"}
            )

        requested_url = session.get.call_args.args[0]
        self.assertIn("timezone_offset_min=-480", requested_url)

    def test_country_traits_derive_offset_from_the_named_timezone(self):
        with (
            patch.object(protocol, "_proxy_country_code", return_value="CA"),
            patch.object(protocol, "_timezone_offset_for_timezone", return_value=321) as offset,
        ):
            traits = protocol._country_fingerprint_traits("fixture-proxy")

        self.assertEqual(traits["timezone"], "America/Toronto")
        self.assertEqual(traits["country"], "CA")
        self.assertEqual(traits["timezone_offset_min"], "321")
        offset.assert_called_once_with("America/Toronto", fallback=240)

    def test_japan_traits_keep_the_selected_japan_webgl_profile(self):
        with (
            patch.object(protocol, "_proxy_country_code", return_value="JP"),
            patch.object(protocol.secrets, "choice", side_effect=lambda values: values[0]),
        ):
            traits = protocol._country_fingerprint_traits("fixture-proxy")

        self.assertEqual(traits["timezone"], "Asia/Tokyo")
        self.assertEqual(traits["timezone_offset_min"], "-540")
        self.assertEqual(
            traits["webgl_renderer"],
            protocol.REGISTER_JAPAN_WEBGL_TRAITS[0]["renderer"],
        )

    def test_legacy_fingerprint_recovers_country_and_stable_sentinel_sid(self):
        record = {
            "email": "legacy@example.invalid",
            "device_id": "stable-device-id",
            "tls_impersonate": "firefox144",
            "user_agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "rv:144.0 Gecko/20100101 Firefox/144.0"
            ),
            "timezone": "Asia/Manila",
            "timezone_offset_min": "-480",
            "accept_language": "en-PH,en;q=0.9,fil;q=0.8",
            "protocol_profile_id": "legacy-profile",
        }

        first = protocol._account_fingerprint(record)
        second = protocol._account_fingerprint(record)

        self.assertEqual(first["country"], "PH")
        self.assertEqual(first["locale"], "en-PH")
        self.assertTrue(first["sentinel_sid"])
        self.assertEqual(first["sentinel_sid"], second["sentinel_sid"])
        self.assertEqual(first["profile_id"], "legacy-profile")

    def test_legacy_checkpoint_without_profile_keeps_identity_across_proxies(self):
        account = {"email": "unprofiled@example.invalid", "device_id": "old-device"}
        first = protocol._account_fingerprint(account, "first-proxy")
        second = protocol._account_fingerprint(account, "different-proxy")
        other = protocol._account_fingerprint(
            {"email": "another@example.invalid", "device_id": "another-device"}
        )

        self.assertEqual(first, second)
        self.assertEqual(first["impersonate"], "firefox147")
        self.assertEqual(first["country"], "JP")
        self.assertNotEqual(first["profile_id"], other["profile_id"])
        self.assertNotEqual(first["sentinel_sid"], other["sentinel_sid"])
        health_identity = account_health._request_identity(account)
        self.assertEqual(first["user_agent"], health_identity["user_agent"])
        self.assertEqual(first["locale"], health_identity["locale"])
        self.assertEqual(first["timezone"], health_identity["timezone"])


    def test_protocol_login_record_persists_complete_nested_fingerprint(self):
        registrar = object.__new__(protocol.PlatformRegistrar)
        registrar.proxy = "fixture-proxy"
        registrar.device_id = "stable-device"
        registrar.fingerprint = protocol._complete_browser_fingerprint(
            {
                "impersonate": "firefox144",
                "timezone": "Asia/Manila",
                "timezone_offset_min": "-480",
                "accept_language": "en-PH,en;q=0.9,fil;q=0.8",
                "country": "PH",
                "profile_id": "profile-one",
                "sentinel_sid": "sentinel-one",
                "device_pixel_ratio": "1.25",
            }
        )

        record = registrar.build_login_record(
            "login@example.invalid",
            {"provider": "icloud_api"},
            {"access_token": "fixture-at"},
        )

        self.assertEqual(record["fingerprint"], registrar.fingerprint)
        self.assertEqual(record["fingerprint_country"], "PH")
        self.assertEqual(record["locale"], "en-PH")
        self.assertEqual(record["protocol_device_pixel_ratio"], "1.25")


if __name__ == "__main__":
    unittest.main()
