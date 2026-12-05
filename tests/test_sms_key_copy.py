from __future__ import annotations

import json
import unittest
from unittest.mock import patch

import app


class SmsKeyCopyTests(unittest.TestCase):
    def test_saved_key_is_only_returned_by_explicit_copy_post(self):
        config = {"api_key": "fake-copy-test-key"}
        with patch.object(app, "load_hero_sms_config", return_value=config):
            public = app.api_hero_sms_config()
            self.assertNotIn(config["api_key"], public.body.decode())
            copied = app.api_hero_sms_copy_key()
        routes = [route for route in app.app.routes if getattr(route, "path", "") == "/api/sms/config/copy-key"]
        self.assertEqual(len(routes), 1)
        self.assertEqual(routes[0].methods, {"POST"})
        self.assertEqual(copied.status_code, 200)
        self.assertEqual(json.loads(copied.body), {"api_key": config["api_key"]})
        self.assertEqual(copied.headers["cache-control"], "no-store")
        self.assertEqual(copied.headers["pragma"], "no-cache")

    def test_empty_key_is_a_readable_failure(self):
        with patch.object(app, "load_hero_sms_config", return_value={}):
            with self.assertRaises(app.HTTPException) as caught:
                app.api_hero_sms_copy_key()
        self.assertEqual(caught.exception.status_code, 404)
        self.assertIn("尚未保存", caught.exception.detail)


if __name__ == "__main__":
    unittest.main()
