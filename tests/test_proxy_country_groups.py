"""Country-group routing and public proxy summary regressions."""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

import app  # noqa: E402
from common.country_identity import country_code_from_proxy, country_identity  # noqa: E402
from proxy_util import resolve_proxy_pool  # noqa: E402


class ProxyCountryGroupTests(unittest.TestCase):
    def test_country_pool_reads_only_the_selected_imported_group(self):
        with tempfile.TemporaryDirectory() as directory:
            pool = Path(directory) / "proxies.txt"
            pool.write_text(
                "http://user-res-PH-Lsid-11111111-TTL-900:pw@proxy.invalid:80\n"
                "http://user-res-IN-Lsid-22222222-TTL-900:pw@proxy.invalid:80\n"
                "http://user-res-JP-Lsid-33333333-TTL-900:pw@proxy.invalid:80\n",
                encoding="utf-8",
            )
            with patch("common.registration_proxy_pool.proxies_for_country", return_value=[]):
                selected = resolve_proxy_pool({
                    "enabled": True, "mode": "country_pool",
                    "selected_country": "IN", "pool_file": str(pool),
                    "url": "http://wrong-country.invalid:80",
                })
        self.assertEqual(len(selected), 1)
        self.assertEqual(country_code_from_proxy(selected[0]), "IN")

    def test_empty_group_never_uses_a_proxy_from_another_country(self):
        with tempfile.TemporaryDirectory() as directory:
            pool = Path(directory) / "proxies.txt"
            pool.write_text(
                "http://user-res-PH-Lsid-11111111-TTL-900:pw@proxy.invalid:80\n",
                encoding="utf-8",
            )
            with patch("common.registration_proxy_pool.proxies_for_country", return_value=[]):
                selected = resolve_proxy_pool({
                    "enabled": True, "mode": "country_pool",
                    "selected_country": "VN", "pool_file": str(pool),
                    "url": "http://wrong-country.invalid:80",
                })
        self.assertEqual(selected, [])

    def test_settings_reject_empty_enabled_group_before_save(self):
        engine = {
            "country_code_from_proxy": country_code_from_proxy,
            "proxies_for_country": lambda _country: [],
        }
        with patch.object(app, "engine_or_none", return_value=engine):
            with self.assertRaises(HTTPException) as caught:
                app.validate_proxy_group_selection({
                    "enabled": True, "mode": "country_pool", "country": "VN",
                    "lines": ["http://user-res-PH-Lsid-1:pw@proxy.invalid:80"],
                })
            app.validate_proxy_group_selection({
                "enabled": True, "mode": "country_pool", "country": "PH",
                "lines": ["http://user-res-PH-Lsid-1:pw@proxy.invalid:80"],
            })
        self.assertEqual(caught.exception.status_code, 400)

    def test_proxy_api_returns_counts_without_credential_rows(self):
        secret = "http://user-res-PH-Lsid-1:secret-password@proxy.invalid:80"
        store = {"enabled": True, "mode": "country_pool", "country": "PH", "lines": [secret]}
        with (
            patch.object(app, "load_proxy_store", return_value=store),
            patch.object(app, "engine_or_none", return_value={"country_code_from_proxy": country_code_from_proxy}),
        ):
            payload = json.loads(app.api_proxies().body)
        self.assertEqual(payload["countries"], {"PH": 1})
        self.assertNotIn("items", payload)
        self.assertNotIn("secret-password", json.dumps(payload))

    def test_india_group_has_matching_fingerprint_locale_and_timezone(self):
        identity = country_identity("IN")
        self.assertEqual(identity.locale, "en-IN")
        self.assertEqual(identity.timezone, "Asia/Kolkata")
        self.assertEqual(identity.timezone_offsets, (-330,))

    def test_indonesia_group_has_matching_fingerprint_locale_and_timezone(self):
        identity = country_identity("ID")
        self.assertEqual(identity.locale, "id-ID")
        self.assertEqual(identity.timezone, "Asia/Jakarta")
        self.assertEqual(identity.timezone_offsets, (-420,))


if __name__ == "__main__":
    unittest.main()
