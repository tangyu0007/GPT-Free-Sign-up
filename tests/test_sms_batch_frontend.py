from __future__ import annotations

import unittest
from pathlib import Path


class SmsBatchFrontendTests(unittest.TestCase):
    def test_retired_sms_ui_is_not_exposed(self):
        root = Path(__file__).resolve().parents[1]
        html = (root / "web/index.html").read_text(encoding="utf-8")
        self.assertNotIn('data-tab="sms-config"', html)
        self.assertNotIn('id="tab-sms-config"', html)
        self.assertNotIn('/assets/sms-config.js', html)
        self.assertFalse((root / "web/sms-config.js").exists())

    def test_plus_library_displays_real_5h_7d_quota_and_refresh_times(self):
        root = Path(__file__).resolve().parents[1]
        html = (root / "web/index.html").read_text(encoding="utf-8")
        script = (root / "web/plus-library.js").read_text(encoding="utf-8")
        self.assertIn("<th>5H</th><th>7D</th><th>刷新时间</th>", html)
        self.assertIn("item.codex_5h_remaining_percent", script)
        self.assertIn("item.codex_7d_remaining_percent", script)
        self.assertIn("item?.codex_5h_reset_at", script)
        self.assertIn("item?.codex_7d_reset_at", script)
        self.assertIn('colspan="11"', html)
        self.assertIn('item.plan_check_error', script)
        self.assertIn('套餐检测失败:${plan}', script)
        self.assertIn('失败明细：${failedDetails}', script)

    def test_plus_library_uses_manual_sms_marker_sold_action_and_selected_exports(self):
        root = Path(__file__).resolve().parents[1]
        html = (root / "web/index.html").read_text(encoding="utf-8")
        plus_script = (root / "web/plus-library.js").read_text(encoding="utf-8")

        self.assertIn('id="plus-library-plan-check"', html)
        self.assertLess(
            html.index('id="plus-library-plan-check"'),
            html.index('id="plus-library-refresh"'),
        )
        self.assertIn('data-plus-action="sms-status"', plus_script)
        self.assertIn('data-plus-action="sold"', plus_script)
        self.assertLess(
            plus_script.index('data-plus-action="sms-status"'),
            plus_script.index('data-plus-action="copy"'),
        )
        self.assertIn('id="plus-library-export-at"', html)
        self.assertIn('id="plus-library-export-security"', html)
        self.assertIn('/api/one-stop/library/export', plus_script)
        self.assertNotIn('hero-sms-batch-input', plus_script)
        self.assertNotIn("localStorage", plus_script)
        self.assertNotIn("sessionStorage", plus_script)

    def test_sold_library_displays_quota_refresh_and_row_actions(self):
        root = Path(__file__).resolve().parents[1]
        html = (root / "web/index.html").read_text(encoding="utf-8")
        script = (root / "web/sold-library.js").read_text(encoding="utf-8")

        self.assertIn("<th>5H</th><th>7D</th><th>刷新时间</th><th>操作</th>", html)
        self.assertIn('data-sold-action="sms-status"', script)
        self.assertIn('data-sold-action="copy"', script)
        self.assertIn('data-sold-action="check"', script)
        self.assertIn('data-sold-action="delete"', script)
        self.assertIn("codex_5h_remaining_percent", script)
        self.assertIn("codex_7d_remaining_percent", script)
        self.assertIn("codex_usage_checked_at", script)


if __name__ == "__main__":
    unittest.main()
