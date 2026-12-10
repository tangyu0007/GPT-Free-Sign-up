"""The account panel queries explicitly and scopes health work to the result."""
from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app


class _Jobs:
    def __init__(self, active=None):
        self.value = active
        self.started = None

    def active(self):
        return self.value

    def start(self, candidates, *, concurrency):
        self.started = (candidates, concurrency)
        return {"job_id": "health-job", "status": "queued", "total": len(candidates)}

    def start_from_loader(self, loader, *, concurrency):
        candidates = list(loader())
        self.started = (candidates, concurrency)
        return {"job_id": "combined-job", "status": "preparing", "total": 0}


class AccountPanelControlTests(unittest.TestCase):
    def test_adaptive_concurrency_panel_loads_and_saves_all_settings(self):
        html = (ROOT / "web/index.html").read_text(encoding="utf-8")
        for field_id in (
            "adaptive-min-concurrency",
            "adaptive-max-concurrency",
            "adaptive-smart-min-concurrency",
            "adaptive-smart-max-concurrency",
            "adaptive-growth-step",
            "adaptive-sample-interval",
            "adaptive-growth-interval",
            "adaptive-feedback-window",
            "adaptive-cpu-limit",
            "adaptive-memory-limit",
        ):
            self.assertIn(f'id="{field_id}"', html)
        self.assertIn('/api/config/adaptive-concurrency', html)
        self.assertIn('method: "PUT", body: settings', html)
        self.assertIn('最低并发不能大于最高并发', html)
        self.assertIn('已恢复推荐值；点击“保存自适应并发”后生效。', html)
        self.assertIn('下一次测优惠或智能测试任务生效', html)
        self.assertIn('调速细节（两种检测共用）', html)
        self.assertIn('分别控制批量测优惠和智能测试', html)
        self.assertIn('智能测试最低并发不能大于最高并发', html)
        self.assertIn('429、代理流量熔断和极端内存保护仍可把并发降到下限以下', html)
        self.assertIn('const ADAPTIVE_CONCURRENCY_RECOMMENDED', html)

    def test_controls_are_manual_and_in_the_requested_order(self):
        html = (ROOT / "web/index.html").read_text(encoding="utf-8")
        recovery_js = (ROOT / "web/account-recovery.js").read_text(encoding="utf-8")
        self.assertIn('id="btn-query" type="button">搜索</button>', html)
        self.assertIn('<textarea id="q-accounts" rows="3"', html)
        self.assertNotIn('<input id="q-accounts"', html)
        self.assertIn('支持多行邮箱或账号----密码----2FA，最多 500 个；只按邮箱搜索', html)
        self.assertIn('批量粘贴邮箱或账号----密码----2FA，每行一个', html)
        self.assertNotIn("副线程会独立补密码、邮箱验证、会话和 TOTP", html)
        self.assertLess(html.index('id="btn-query"'), html.index('id="account-export-feedback"'))
        self.assertLess(html.index('id="account-export-feedback"'), html.index('class="account-filter-bar"'))
        pipeline = (ROOT / "web/pipeline.js").read_text(encoding="utf-8")
        theme = (ROOT / "web/theme.css").read_text(encoding="utf-8")
        self.assertIn('accounts: ["FREE库", "FREE ACCOUNT LIBRARY",', pipeline)
        self.assertNotIn("集中查看账号、注册进度与安全状态", pipeline)
        self.assertNotIn('className = "account-success-flight"', pipeline)
        self.assertIn('animatedSuccesses', pipeline)
        self.assertIn('updateAccountCount(next)', pipeline)
        self.assertIn('updateTaskEvents(next)', pipeline)
        self.assertIn('badge.textContent = "+1"', pipeline)
        self.assertIn('animateAccountIncrement()', pipeline)
        self.assertIn('if (accountCountTarget <= accountCountDisplayed) return;', pipeline)
        self.assertNotIn('card.classList.add("account-library-arrival")', pipeline)
        self.assertNotIn('counter.classList.add("account-count-pop")', pipeline)
        self.assertIn('account-arrival-badge', theme)
        self.assertNotIn('account-library-arrival', theme)
        self.assertNotIn('account-count-pop', theme)
        self.assertIn('id="account-date-filter" aria-label="按上海时间注册日期筛选"', html)
        self.assertNotIn('id="account-date-filter" type="date"', html)
        self.assertIn('/api/accounts/available-dates?', html)
        self.assertIn('refreshAccountAvailableDates()', html)
        self.assertIn('id="account-date-count"', html)
        offer_filter = html.split('id="account-offer-filter"', 1)[1].split('</select>', 1)[0]
        for value, label in (("eligible", "PLUS 0 元"), ("discount", "PLUS 半价"),
                             ("team_zero", "TEAM 0 元"), ("no_offer", "无优惠"), ("unchecked", "未检测")):
            self.assertIn(f'<option value="{value}">{label}</option>', offer_filter)
        for removed_offer in ("Plus 生效中", "无零元/半价优惠", "待复测", "账号停用", "无 AT"):
            self.assertNotIn(f'>{removed_offer}</option>', offer_filter)
        self.assertNotIn('id="account-team-filter"', html)
        self.assertNotIn('id="btn-account-team-check"', html)
        self.assertIn('id="btn-account-offer-check" type="button" disabled>测优惠</button>', html)
        self.assertIn('<option value="at_invalid">AT 失效</option>', html)
        self.assertIn('<option value="reauth_required">需重登</option>', html)
        self.assertIn('registered_date: accountRegisteredDate', html)
        self.assertNotIn('<th>方式</th>', html)
        self.assertNotIn(">查看凭据</button>", html)
        self.assertIn('data-account-row-action="combined"', html)
        self.assertIn('data-row-label="智能测试">智能测试</button>', html)
        self.assertIn('data-account-row-action="offer"', html)
        self.assertIn('data-row-label="测优惠">测优惠</button>', html)
        self.assertNotIn('data-account-row-action="health"', html)
        self.assertIn('data-account-row-action="plan"', html)
        self.assertIn('data-row-label="测套餐">测套餐</button>', html)
        self.assertIn('"/api/accounts/combined-check/one"', html)
        self.assertIn('"/api/accounts/trial-eligibility/one"', html)
        self.assertIn('"/api/accounts/plan-check/one"', html)
        self.assertIn('<th>账+密+2FA</th><th>密码</th>', html)
        self.assertIn('data-credential-field="security_line"', html)
        self.assertIn("r.has_password && r.has_totp ? '复制' : '缺失'", html)
        self.assertIn('security_line: "账+密+2FA"', html)
        self.assertIn('data-credential-field="totp_code"', html)
        self.assertIn("${r.has_totp ? '获取' : '缺失'}", html)
        self.assertIn('data-credential-field="password"', html)
        self.assertIn('data-credential-field="access_token"', html)
        self.assertIn('/api/accounts/credential-field', html)
        query = html.index('id="btn-account-filter-query"')
        export = html.index('id="btn-account-export"')
        token = html.index('id="btn-account-token-check"')
        offer = html.index('id="btn-account-offer-check"')
        health = html.index('id="btn-account-health-check"')
        combined = html.index('id="btn-account-combined-check"')
        plan = html.index('id="btn-account-plan-check"')
        delete = html.index('id="btn-account-delete-filtered"')
        self.assertIn('id="account-export-dialog"', html)
        self.assertIn('id="account-export-group-size"', html)
        self.assertIn('<option value="auth_json">Sub2API JSON</option>', html)
        self.assertIn('auth_json: {label: "Sub2API JSON", fileLabel: "账号配置", extension: "json"', html)
        self.assertIn('<option value="full_session">完整会话 JSON（AT + SC + 设备资料）</option>', html)
        self.assertIn('full_session: {label: "完整会话", fileLabel: "完整会话", extension: "json"', html)
        self.assertIn('params.set("group_size", String(groupSize))', html)
        self.assertIn('1-${firstEnd} ${state.fileLabel}.${state.extension}', html)
        self.assertIn('每组直接下载一个文件，不打包 ZIP', html)
        self.assertIn('当前筛选共 ${accountFilteredTotal.toLocaleString("zh-CN")} 个账号，可导出', html)
        self.assertIn('缺少 OAuth Token 的账号', html)
        self.assertIn('group_index', html)
        self.assertIn('正在下载第 ${groupIndex.toLocaleString("zh-CN")}', html)
        self.assertLess(query, export)
        self.assertLess(export, token)
        self.assertLess(token, offer)
        self.assertLess(offer, health)
        self.assertLess(health, combined)
        self.assertLess(combined, plan)
        self.assertLess(plan, delete)
        self.assertIn('id="btn-account-token-check" type="button" hidden disabled', html)
        self.assertIn('id="btn-account-offer-check" type="button" disabled', html)
        self.assertIn('id="btn-account-health-check" type="button" hidden disabled', html)
        self.assertIn('>智能测试</button>', html)
        self.assertIn('>检测套餐</button>', html)
        self.assertNotIn('params.set("concurrency", "40")', html)
        self.assertNotIn('params.set("concurrency", "10")', html)
        self.assertIn('accountCombinedProgress.track(data.job)', html)
        self.assertIn('id="f-mailbox-reserve-target"', html)
        self.assertIn('>补邮箱阈值</span>', html)
        self.assertNotIn('id="registration-mailbox-thread-status"', html)
        self.assertNotIn('智能补邮箱', html)
        self.assertIn('renderAccountTaskProgress("token", data.job, tokenJobText(data.job))', html)
        self.assertIn('"/api/accounts/token-check/progress"', html)
        self.assertIn('能静默续期的过期 AT 已修复', html)
        self.assertIn('"/api/accounts/combined-check/progress?summary=true"', html)
        self.assertIn('第1步校验 AT，AT 通过即确认账号存活', html)
        self.assertIn('智能测试不会检测优惠', html)
        progress_js = (ROOT / "web" / "account-check-progress.js").read_text(encoding="utf-8")
        self.assertIn('今日正常跳过 ${job.today_skipped || 0}', progress_js)
        self.assertIn('当天已正常检测且凭据未变化的账号会直接跳过', html)
        self.assertIn('["preparing", "queued", "running", "stopping"]', progress_js)
        self.assertIn('$("account-task-progress-detail").textContent = detail', html)
        self.assertIn('删除均处理当前筛选的全部结果', html)
        self.assertIn('"/api/accounts/delete-filtered"', html)
        self.assertIn('expected_count: accountFilteredTotal', html)
        self.assertIn('不只是当前页', html)
        self.assertIn('function updateAccountFilterCounts(data)', html)
        self.assertIn('function updateAccountDateCount(text = "")', html)
        self.assertIn('updateAccountDateCount("待查询")', html)
        self.assertIn('updateAccountDateCount(`${Number(data.total || 0).toLocaleString("zh-CN")} 个`)', html)
        self.assertIn('setAccountFilterCounts("account-registration-filter"', html)
        self.assertIn('setAccountFilterCounts("account-health-filter"', html)
        self.assertIn('setAccountFilterCounts("account-age-filter"', html)
        self.assertIn('setAccountFilterCounts("account-offer-filter"', html)
        self.assertIn('"/api/accounts/trial-eligibility/progress?summary=true"', html)
        self.assertIn('待复测 ${job.unknown}', progress_js)
        self.assertIn('account_info_timeout: "账号信息查询超时"', progress_js)
        self.assertIn('coupon_timeout: "优惠查询超时"', progress_js)
        self.assertIn('subscription_timeout: "订阅查询超时"', progress_js)
        self.assertIn('代理／上游异常 ${Number(job.adaptive_failure_percent).toFixed(1)}%', progress_js)
        self.assertNotIn('addEventListener("change", queueAccountFilterLoad)', html)
        self.assertNotIn('$("q-accounts").addEventListener("keydown"', html)
        self.assertNotIn('setInterval(() => {\n    if (currentTab === "accounts"', recovery_js)
        self.assertNotIn(') loadAccounts();\n  }, 8000)', recovery_js)
        self.assertEqual(html.count("queueAccountFilterLoad"), 3)
        self.assertIn('queueAccountFilterLoad("search")', html)
        self.assertIn('queueAccountFilterLoad("filters")', html)
        self.assertIn('if (mode === "search")', html)
        self.assertIn('return new URLSearchParams({q: window.parseLibrarySearch($("q-accounts").value).query || ""});', html)
        self.assertIn('q: "",', html)
        self.assertIn('accountAppliedParams = buildAccountParams(accountAppliedMode);', html)
        self.assertIn('new URLSearchParams(accountAppliedParams || buildAccountParams(accountAppliedMode))', html)
        self.assertIn('if (field === "totp_code" && btn.dataset.totpCode)', html)
        self.assertIn('btn.textContent = value;', html)
        self.assertNotIn('<th>Team试用</th>', html)
        self.assertIn(
            'if (currentTab === "accounts") { refreshAccountAvailableDates(); syncActiveAccountTokenJob(); syncActiveAccountOfferJob(); syncActiveAccountHealthJob(); syncActiveAccountCombinedJob(); syncActiveAccountPlanJob(); }',
            html,
        )
        self.assertIn('else panelStorage.appendChild(wallPanels.heading);', pipeline)
        self.assertNotIn('else $("page-heading-home").appendChild(wallPanels.heading);', pipeline)
        self.assertIn('<th>邮箱</th><th>入库来源</th><th>账号状态</th>', html)
        self.assertNotIn('<th>入库来源</th><th>套餐</th>', html)
        self.assertIn('检查超过 30 秒，按钮已恢复', html)
        self.assertIn('const ACCOUNT_QUERY_TIMEOUT_MS = 15000;', html)
        self.assertNotIn('refreshAccountUpiJob', html)
        self.assertNotIn('renderAccountTaskProgress("upi", job,', html)
        self.assertNotIn('account-upi-panel', html)
        self.assertIn('queryTimedOut = true;', html)
        self.assertIn('controller.abort();', html)
        self.assertIn('id="account-query-feedback"', html)
        self.assertIn('feedback.textContent = `${queryLabel}中：正在读取账号索引…`', html)
        self.assertIn('`${queryLabel}超时，按钮已恢复；不会在后台继续重复查询。`', html)
        self.assertIn('if (sequence !== accountRequestSequence) return;', html)
        self.assertNotIn('data-tab="trash"', html)
        self.assertNotIn('id="tab-trash"', html)
        self.assertNotIn('/api/mailboxes/recycle-bin', html)
        self.assertNotIn('全部移入回收站', html)
        route_paths = {getattr(route, "path", "") for route in app.app.routes}
        self.assertNotIn("/api/mailboxes/recycle-bin", route_paths)
        self.assertNotIn("/api/mailboxes/recycle-bin/restore", route_paths)
        self.assertNotIn("/api/mailboxes/recycle-bin/restore-all", route_paths)

    def test_registration_log_view_is_bounded_and_rendered_incrementally(self):
        html = (ROOT / "web/index.html").read_text(encoding="utf-8")
        self.assertIn("const LOG_DOM_LIMIT = 800;", html)
        self.assertIn("document.createDocumentFragment()", html)
        self.assertIn("while (box.childElementCount > LOG_DOM_LIMIT)", html)
        self.assertIn(
            "if (registrationLogViewActive) await Promise.all([refreshLogs(), refreshTaskEvents()]);",
            html,
        )
        self.assertIn("async function refreshTaskEvents()", html)
        self.assertIn("邮箱售后复查：供应商限流，冷却后仅复查原卡密", html)
        self.assertIn(
            'item.source === "background" || isMailboxAfterSaleRateLimit', html
        )
        self.assertNotIn("await refreshLogs();\n    await refreshTasks();", html)

    def test_background_recovery_status_is_a_two_way_toggle(self):
        html = (ROOT / "web/index.html").read_text(encoding="utf-8")
        theme = (ROOT / "web/theme.css").read_text(encoding="utf-8")
        self.assertIn('<button class="pill" id="pill-background-thread" type="button"', html)
        self.assertNotIn('id="resume-background-recovery"', html)
        self.assertIn('const nextEnabled = !enabled;', html)
        self.assertIn('body: { enabled: nextEnabled }', html)
        self.assertIn('停止派发新补全任务', html)
        self.assertIn('button#pill-background-thread', theme)

    def test_health_api_passes_every_current_filter_to_candidate_loader(self):
        received = {}

        def load(**kwargs):
            received.update(kwargs)
            return [{"key": "email:a@example.com", "email": "a@example.com"}]

        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_health_candidates": load,
        }
        health = _Jobs()
        offer = _Jobs()
        with patch.object(app, "engine_or_none", return_value=engine), \
                patch.object(app, "account_health_detection_jobs", return_value=health), \
                patch.object(app, "offer_detection_jobs", return_value=offer):
            response = app.api_accounts_health_check(
                q="alpha", status="alive", registration_status="complete",
                registered_age="older_than_3d", registered_date="2026-11-22",
                offer_status="eligible",
                group="g1", concurrency=7,
            )

        payload = json.loads(response.body)
        self.assertEqual(payload["job"]["total"], 1)
        self.assertEqual(received["q"], "alpha")
        self.assertEqual(received["offer_status"], "eligible")
        self.assertEqual(received["registered_age"], "older_than_3d")
        self.assertEqual(received["registered_date"], "2026-11-22")
        self.assertTrue(received["exclude_plus"])
        self.assertEqual(health.started[1], 200)

    def test_combined_api_passes_every_current_filter_to_candidate_loader(self):
        received = {}

        def load(**kwargs):
            received.update(kwargs)
            return [{"key": "email:a@example.com", "email": "a@example.com"}]

        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_health_candidates": load,
        }
        combined = _Jobs()
        with patch.object(app, "engine_or_none", return_value=engine), \
                patch.object(app, "offer_detection_jobs", return_value=_Jobs()), \
                patch.object(app, "account_health_detection_jobs", return_value=_Jobs()), \
                patch.object(app, "account_combined_detection_jobs", return_value=combined):
            response = app.api_accounts_combined_check(
                q="alpha", status="alive", registration_status="complete",
                registered_age="older_than_3d", registered_date="2026-11-23",
                offer_status="pending", group="g1", concurrency=9,
            )

        payload = json.loads(response.body)
        self.assertEqual(payload["job"]["status"], "preparing")
        self.assertEqual(payload["job"]["total"], 0)
        self.assertEqual(received["q"], "alpha")
        self.assertEqual(received["registered_date"], "2026-11-23")
        self.assertEqual(received["offer_status"], "pending")
        self.assertTrue(received["exclude_plus"])
        self.assertEqual(combined.started[1], 200)

    def test_all_detection_modes_use_fifty_during_registration(self):
        record = {
            "key": "email:a@example.com",
            "email": "a@example.com",
            "access_token": "at-a",
        }
        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_offer_candidates": lambda **_: [record],
            "load_account_health_candidates": lambda **_: [record],
        }
        offer = _Jobs()
        health = _Jobs()
        combined = _Jobs()
        plan = _Jobs()
        token = _Jobs()
        with patch.object(app, "engine_or_none", return_value=engine), \
                patch.object(app, "offer_detection_jobs", return_value=offer), \
                patch.object(app, "account_health_detection_jobs", return_value=health), \
                patch.object(app, "account_combined_detection_jobs", return_value=combined), \
                patch.object(app, "account_plan_detection_jobs", return_value=plan), \
                patch.object(app, "account_token_detection_jobs", return_value=token), \
                patch.object(app, "_job_is_active", return_value=False), \
                patch.object(app, "active_combined_detection_job", return_value=None), \
                patch.object(app, "active_plan_detection_job", return_value=None), \
                patch.object(app.JOB, "running", True):
            common = dict(
                q="", status="", registration_status="complete",
                registered_age="", registered_date="", offer_status="",
                group="", concurrency=100,
            )
            app.api_accounts_trial_eligibility(**common)
            app.api_accounts_health_check(**common)
            app.api_accounts_combined_check(**common)
            app.api_accounts_plan_check(**common)
            app.api_accounts_token_check(**common)

        self.assertEqual(offer.started[1], 50)
        self.assertEqual(health.started[1], 50)
        self.assertEqual(combined.started[1], 50)
        self.assertEqual(plan.started[1], 50)
        self.assertEqual(token.started[1], 50)

    def test_all_detection_modes_use_two_hundred_while_registration_is_idle(self):
        record = {
            "key": "email:a@example.com",
            "email": "a@example.com",
            "access_token": "at-a",
        }
        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_offer_candidates": lambda **_: [record],
            "load_account_health_candidates": lambda **_: [record],
        }
        offer = _Jobs()
        health = _Jobs()
        combined = _Jobs()
        plan = _Jobs()
        token = _Jobs()
        with patch.object(app, "engine_or_none", return_value=engine), \
                patch.object(app, "offer_detection_jobs", return_value=offer), \
                patch.object(app, "account_health_detection_jobs", return_value=health), \
                patch.object(app, "account_combined_detection_jobs", return_value=combined), \
                patch.object(app, "account_plan_detection_jobs", return_value=plan), \
                patch.object(app, "account_token_detection_jobs", return_value=token), \
                patch.object(app, "_job_is_active", return_value=False), \
                patch.object(app, "active_combined_detection_job", return_value=None), \
                patch.object(app, "active_plan_detection_job", return_value=None), \
                patch.object(app.JOB, "running", False):
            common = dict(
                q="", status="", registration_status="complete",
                registered_age="", registered_date="", offer_status="",
                group="", concurrency=10,
            )
            app.api_accounts_trial_eligibility(**common)
            app.api_accounts_health_check(**common)
            app.api_accounts_combined_check(**common)
            app.api_accounts_plan_check(**common)
            app.api_accounts_token_check(**common)

        self.assertEqual(offer.started[1], 200)
        self.assertEqual(health.started[1], 200)
        self.assertEqual(combined.started[1], 200)
        self.assertEqual(plan.started[1], 200)
        self.assertEqual(token.started[1], 200)

    def test_plus_library_bulk_plan_check_uses_all_candidates_and_dynamic_concurrency(self):
        candidates = [
            {"key": "email:one@example.com", "email": "one@example.com"},
            {"key": "email:two@example.com", "email": "two@example.com"},
        ]
        for registration_running, expected_concurrency in ((False, 200), (True, 50)):
            with self.subTest(registration_running=registration_running):
                plan = _Jobs()
                with patch.object(app, "engine_or_none", return_value={}), \
                        patch.object(app.PLUS_LIBRARY, "plus_library_candidates", return_value=candidates) as loader, \
                        patch.object(app, "account_plan_detection_jobs", return_value=plan), \
                        patch.object(app, "_job_is_active", return_value=False), \
                        patch.object(app.JOB, "running", registration_running):
                    response = app.api_plus_library_plan_check()

                payload = json.loads(response.body)
                self.assertTrue(payload["ok"])
                self.assertEqual(payload["job"]["status"], "preparing")
                self.assertEqual(plan.started, (candidates, expected_concurrency))
                loader.assert_called_once_with()
                self.assertEqual(response.headers["cache-control"], "no-store")

    def test_plus_library_bulk_plan_check_reuses_detection_exclusion(self):
        blocker = _Jobs(active={"job_id": "other", "status": "running"})
        for active_name in (
            "OFFER_DETECTION",
            "ACCOUNT_HEALTH_DETECTION",
            "ACCOUNT_COMBINED_DETECTION",
            "ACCOUNT_TOKEN_DETECTION",
        ):
            with self.subTest(active_name=active_name), \
                    patch.object(app, "engine_or_none", return_value={}), \
                    patch.object(app, "OFFER_DETECTION", None), \
                    patch.object(app, "ACCOUNT_HEALTH_DETECTION", None), \
                    patch.object(app, "ACCOUNT_COMBINED_DETECTION", None), \
                    patch.object(app, "ACCOUNT_TOKEN_DETECTION", None), \
                    patch.object(app, active_name, blocker), \
                    patch.object(app, "account_plan_detection_jobs") as plan_jobs:
                with self.assertRaises(app.HTTPException) as caught:
                    app.api_plus_library_plan_check()
                self.assertEqual(caught.exception.status_code, 409)
                plan_jobs.assert_not_called()

    def test_retired_one_stop_scheduler_is_not_exposed(self):
        self.assertFalse(hasattr(app, "ONE_STOP"))
        self.assertFalse(hasattr(app, "_prepare_daily_one_stop_offers"))

    def test_single_row_actions_use_the_exact_account_key(self):
        key = "email:exact@example.com"
        record = {"email": "exact@example.com", "access_token": "at"}
        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_records_by_keys": lambda keys, *, path: {
                key: record,
            } if keys == [key] and path == "accounts.sqlite3" else {},
        }
        offer = _Jobs()
        health = _Jobs()
        with patch.object(app, "engine_or_none", return_value=engine), \
                patch.object(app, "offer_detection_jobs", return_value=offer), \
                patch.object(app, "account_health_detection_jobs", return_value=health):
            offer_response = app.api_account_trial_eligibility_one(
                app.AccountRowActionQuery(key=key),
            )
            health_response = app.api_account_health_check_one(
                app.AccountRowActionQuery(key=key),
            )

        self.assertTrue(json.loads(offer_response.body)["ok"])
        self.assertEqual(offer.started, ([{"key": key, **record}], 1))
        self.assertTrue(json.loads(health_response.body)["ok"])
        self.assertEqual(health.started, ([{"key": key, "email": "exact@example.com"}], 1))

    def test_credential_button_api_returns_only_the_requested_field(self):
        key = "email:a@example.com"
        record = {
            "email": "a@example.com",
            "password": "private-password",
            "totp_secret": "JBSWY3DPEHPK3PXP",
            "session": {"accessToken": "nested-access-token"},
        }
        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_records_by_keys": lambda keys, *, path: {
                key: record,
            } if key in keys else {},
        }
        expected = {
            "password": "private-password",
            "totp_secret": "JBSWY3DPEHPK3PXP",
            "access_token": "nested-access-token",
            "security_line": "a@example.com----private-password----JBSWY3DPEHPK3PXP",
        }
        with patch.object(app, "engine_or_none", return_value=engine):
            for field, value in expected.items():
                with self.subTest(field=field):
                    response = app.api_account_credential_field(
                        app.AccountCredentialFieldQuery(key=key, field=field),
                    )
                    payload = json.loads(response.body)
                    self.assertEqual(payload, {"ok": True, "field": field, "value": value})
                    self.assertEqual(response.headers["cache-control"], "no-store")

            with patch("common.totp.totp_code", return_value="123456"), \
                    patch.object(app.time, "time", return_value=1001):
                response = app.api_account_credential_field(
                    app.AccountCredentialFieldQuery(key=key, field="totp_code"),
                )
            payload = json.loads(response.body)
            self.assertEqual(payload, {
                "ok": True,
                "field": "totp_code",
                "value": "123456",
                "code": "123456",
                "expires_at": 1020,
                "remaining": 19,
            })
            self.assertNotIn(record["totp_secret"], response.body.decode())

    def test_account_list_carries_only_masked_button_identifiers(self):
        public = {
            "delete_key": "email:a@example.com",
            "email": "a@example.com",
            "registration_state": "complete",
            "registration_state_label": "已完成",
            "health_status": "alive",
            "has_password": True,
            "password_masked": "pr••••rd",
            "has_totp": True,
            "totp_secret_masked": "JB••••XP",
            "has_access_token": True,
        }
        engine = {
            "GROUPS_FILE": "groups.json",
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "list_groups": lambda *_: [],
            "query_account_public_page": lambda **_: {
                "items": [public],
                "total": 1,
                "health_counts": {"all": 1},
                "registration_counts": {"complete": 1, "pending": 0, "recycled": 0},
                "age_counts": {"older_than_3d": 1},
            },
        }
        with patch.object(app, "engine_or_none", return_value=engine):
            payload = json.loads(app.api_accounts(page=1, page_size=1).body)
        row = payload["items"][0]
        self.assertEqual(row["delete_key"], public["delete_key"])
        self.assertEqual(row["password_masked"], public["password_masked"])
        self.assertEqual(row["totp_secret_masked"], public["totp_secret_masked"])
        self.assertNotIn("password", row)
        self.assertNotIn("totp_secret", row)
        self.assertNotIn("access_token", row)

    def test_account_search_validation_is_reported_as_a_bad_request(self):
        def invalid_search(**_kwargs):
            raise ValueError("批量搜索一次最多 500 个邮箱")

        engine = {
            "GROUPS_FILE": "groups.json",
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "list_groups": lambda *_: [],
            "query_account_public_page": invalid_search,
        }
        with patch.object(app, "engine_or_none", return_value=engine):
            with self.assertRaises(app.HTTPException) as caught:
                app.api_accounts(q="oversized", page=1, page_size=1)
        self.assertEqual(caught.exception.status_code, 400)
        self.assertIn("最多 500", str(caught.exception.detail))

    def test_current_page_delete_is_bounded_to_explicit_keys(self):
        calls = []

        def delete(keys, *, include_records, path):
            calls.append((list(keys), include_records, path))
            return len(keys), []

        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "delete_account_records": delete,
        }
        body = app.AccountPageDeleteRequest(keys=[
            "email:a@example.com", "email:a@example.com", "email:b@example.com",
        ])
        with patch.object(app, "engine_or_none", return_value=engine):
            payload = json.loads(app.api_accounts_delete_page(body).body)
        self.assertEqual(payload["requested"], 2)
        self.assertEqual(payload["deleted"], 2)
        self.assertEqual(calls, [(
            ["email:a@example.com", "email:b@example.com"], False, "accounts.sqlite3",
        )])

    def test_filtered_delete_rebuilds_the_exact_filter_and_deletes_every_match(self):
        calls = []

        def candidates(**kwargs):
            calls.append(("filter", kwargs))
            return [
                {"key": "email:a@example.com", "email": "a@example.com"},
                {"key": "email:b@example.com", "email": "b@example.com"},
                {"key": "email:c@example.com", "email": "c@example.com"},
            ]

        def delete(keys, *, include_records, path):
            calls.append(("delete", list(keys), include_records, path))
            return len(keys), []

        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_health_candidates": candidates,
            "delete_account_records": delete,
        }
        body = app.AccountFilteredDeleteRequest(
            q="",
            status="invalid",
            registration_status="complete",
            registered_age="older_than_3d",
            registered_date="2026-11-20",
            offer_status="ineligible",
            expected_count=3,
        )
        with patch.object(app, "engine_or_none", return_value=engine):
            payload = json.loads(app.api_accounts_delete_filtered(body).body)
        self.assertEqual(payload["requested"], 3)
        self.assertEqual(payload["deleted"], 3)
        self.assertEqual(calls[0][0], "filter")
        self.assertEqual(calls[0][1]["status"], "invalid")
        self.assertEqual(calls[0][1]["registration_status"], "complete")
        self.assertEqual(calls[0][1]["registered_age"], "older_than_3d")
        self.assertEqual(calls[0][1]["registered_date"], "2026-11-20")
        self.assertEqual(calls[0][1]["offer_status"], "ineligible")
        self.assertTrue(calls[0][1]["exclude_plus"])
        self.assertEqual(calls[1], (
            "delete",
            ["email:a@example.com", "email:b@example.com", "email:c@example.com"],
            False,
            "accounts.sqlite3",
        ))

    def test_filtered_delete_refuses_a_stale_confirmed_count(self):
        deleted = []
        engine = {
            "ACCOUNTS_FILE": "accounts.sqlite3",
            "load_account_health_candidates": lambda **_kwargs: [
                {"key": "email:a@example.com"}, {"key": "email:b@example.com"},
            ],
            "delete_account_records": lambda *args, **kwargs: deleted.append((args, kwargs)),
        }
        body = app.AccountFilteredDeleteRequest(status="invalid", expected_count=3)
        with patch.object(app, "engine_or_none", return_value=engine):
            with self.assertRaises(app.HTTPException) as caught:
                app.api_accounts_delete_filtered(body)
        self.assertEqual(caught.exception.status_code, 409)
        self.assertIn("已从 3 个变为 2 个", str(caught.exception.detail))
        self.assertEqual(deleted, [])


if __name__ == "__main__":
    unittest.main()
