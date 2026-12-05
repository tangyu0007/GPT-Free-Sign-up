"""Structured log results survive ANSI cleanup and background recovery."""
from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app
from common import account_store
from idle_recovery import IdleRecovery


class LogLevelTests(unittest.TestCase):
    def test_explicit_allowlisted_result_wins_and_invalid_levels_are_not_public(self):
        self.assertEqual(app.classify_log_level("\x1b[31m注册失败\x1b[0m", " SUCCESS "), "success")
        self.assertEqual(app.classify_log_level("普通日志", "invalid-css-class"), "info")
        self.assertEqual(app.classify_log_level("注册完成", "info"), "info")

    def test_success_and_failure_messages_use_terminal_meaning_not_success_substrings(self):
        for text in ["未成功", "尚未注册成功", "没有登录成功", "副线程补全失败 · 验证码校验完成后请求失败"]:
            with self.subTest(text=text):
                self.assertEqual(app.classify_log_level("\x1b[32m" + text + "\x1b[0m"), "error")
        for text in ["注册成功率统计中", "开始创建邮箱", "等待本轮新验证码", "是否注册成功以会话为准"]:
            with self.subTest(text=text):
                self.assertEqual(app.classify_log_level(text), "info")
        for text in ["任务1 注册完成，本次耗时20秒", "副线程补全成功 · fixture", "验证码校验完成", "原账号验证和安全字段补全完成，已保存"]:
            with self.subTest(text=text):
                self.assertEqual(app.classify_log_level(text), "success")

    def test_mixed_batch_summary_is_warning_even_if_ansi_or_success_word_is_green(self):
        self.assertEqual(app.classify_log_level("\x1b[32m本批次结果：成功 0 个，失败 1 个\x1b[0m"), "warning")
        self.assertEqual(app.classify_log_level("注册阶段结束：成功 12 个，自动处理 2 个，失败 0 个"), "warning")
        self.assertEqual(app.classify_log_level("本批次结果：成功 12 个，失败 0 个"), "info")

    def test_plain_ansi_result_colors_are_recognized_then_removed(self):
        job = app.JobState()
        for text, level in [("\x1b[1;32m操作完成\x1b[0m", "success"), ("\x1b[91m操作结束\x1b[0m", "error"), ("\x1b[33m操作暂挂\x1b[0m", "warning")]:
            job.append_log(text)
            self.assertEqual(job.logs[-1]["level"], level)
            self.assertNotIn("\x1b", job.logs[-1]["text"])

    def test_stdout_relay_handles_fragmented_ansi_multiple_lines_and_reset(self):
        job = app.JobState()
        original = io.StringIO()
        with patch.object(app, "JOB", job):
            stream = app.LogStream(original)
            stream.write("\x1b[3")
            stream.write("2m第一行\n第二行\x1b[0m\n普通日志\n\x1b[31m")
            stream.write("注册失败\x1b[0m\n")
            stream.write("\x1b[33m已暂停\x1b[0m")
            stream.flush()
        self.assertEqual([row["text"] for row in job.logs], ["第一行", "第二行", "普通日志", "注册失败", "已暂停"])
        self.assertEqual([row["level"] for row in job.logs], ["success", "success", "info", "error", "warning"])
        self.assertTrue(all("\x1b" not in row["text"] for row in job.logs))
        self.assertIn("\x1b[32m", original.getvalue())  # Terminal still receives its original colors.

    def test_direct_logs_and_legacy_log_api_include_safe_structured_levels(self):
        job = app.JobState()
        job.append_log("\x1b[32m注册成功\x1b[0m", 3)
        job.logs.append({"seq": 2, "at": "00:00:00", "task": None, "text": "\x1b[31m注册失败\x1b[0m"})
        job.log_seq = 2
        with patch.object(app, "JOB", job):
            response = app.logs_after(0)
        self.assertEqual(response["items"][0]["task"], 3)
        self.assertEqual([row["level"] for row in response["items"]], ["success", "error"])
        self.assertNotIn("\u001b", json.dumps(response))

    def test_bounded_log_api_returns_only_the_newest_rows(self):
        job = app.JobState()
        for index in range(5):
            job.append_log(f"日志 {index}")
        with patch.object(app, "JOB", job):
            response = app.logs_after(0, limit=2)
        self.assertEqual([row["seq"] for row in response["items"]], [4, 5])
        self.assertEqual(response["seq"], 5)

    def test_log_sources_are_allowlisted_and_legacy_background_lines_are_recognized(self):
        job = app.JobState()
        job.append_log("主线程开始", source="main")
        job.append_log("副线程补全开始", source=" BACKGROUND ")
        job.append_log("普通日志", source="unsafe-css-class")
        job.logs.append({"seq": 4, "at": "00:00:00", "task": None,
                         "text": "闲时补全旧日志", "source": "injected"})
        job.log_seq = 4
        job.append_log("[邮箱线程] 可用库存不足，正在直连 CDK 补充")
        with patch.object(app, "JOB", job):
            response = app.logs_after(0)
        self.assertEqual(
            [row["source"] for row in response["items"]],
            ["main", "background", "main", "background", "background"],
        )

    def test_main_task_logs_snapshot_the_assigned_route_at_log_time(self):
        job = app.JobState()
        with patch.object(app, "JOB", job):
            event = app.build_task_event()
            event(7, "running", proxy="none", step="直连任务启动")
            job.append_log("18:00:00 [任务7] 等待验证码", source="main")
            event(7, "running", proxy="proxy.example:9000", step="切换线路")
            job.append_log("18:01:00 [任务7] 继续补全", source="main")
        self.assertEqual([row["task"] for row in job.logs], [7, 7])
        self.assertEqual([row["route_type"] for row in job.logs], ["direct", "proxy"])

    def test_background_log_route_requires_explicit_worker_evidence(self):
        job = app.JobState()
        job.tasks[1] = {"route_type": "proxy"}
        job.append_log("副线程补全开始", task=1, source="background")
        job.append_log("副线程补全继续", task=2, source="background", route_type="direct")
        job.append_log("异常邮箱批量清理", task=3, source="background", route_type="local")
        self.assertEqual([row["route_type"] for row in job.logs], ["", "direct", "local"])

    def test_restore_normalizes_legacy_log_colors_without_dropping_job_history(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            (path / "last_registration_job.json").write_text(json.dumps({"job": {"running": False, "started_at": "fixture-batch", "log_seq": 1}, "tasks": [], "logs": [{"seq": 1, "at": "00:00:00", "text": "\x1b[32m注册完成\x1b[0m"}]}), encoding="utf-8")
            job = app.JobState()
            with patch.object(app, "DATA_DIR", path), patch.object(app, "JOB", job):
                app.restore_last_job()
        self.assertEqual(job.started_at, "fixture-batch")
        self.assertEqual(job.logs[0]["level"], "success")
        self.assertEqual(job.logs[0]["text"], "注册完成")


class IdleResultLogTests(unittest.TestCase):
    def run_cycle(self, runner):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        path = Path(temporary.name) / "accounts.json"
        account_store.upsert_account_record({"email": "fixture@icloud.com", "registration_state": "security_pending", "access_token": "private-fixture-token"}, path)
        job = app.JobState()
        manager = IdleRecovery(
            accounts_path=path,
            settings_path=path.with_name("idle.json"),
            load_config=lambda: {},
            registration_busy=lambda: False,
            log=job.append_log,
            runner=runner,
            clock=lambda: 1000,
            account_recycle_runner=lambda *_args, **_kwargs: {"recycled": True},
        )
        manager.cycle()
        return list(job.logs)

    def test_idle_success_has_explicit_success_result(self):
        def success(_cfg, email, path, **kwargs):
            return {"email": email, "registration_state": "complete"}
        logs = self.run_cycle(success)
        self.assertEqual(logs[-1]["level"], "success")
        self.assertIn("副线程补全成功", logs[-1]["text"])
        self.assertTrue(all(row["source"] == "background" for row in logs))

    def test_idle_failure_keeps_error_level_despite_prior_success_word(self):
        def failure(_cfg, email, path, **kwargs):
            kwargs["task_event"](1, "failed", error="验证码校验完成后请求失败", step="已保存进度")
            return None
        logs = self.run_cycle(failure)
        error = next(row for row in logs if "校验完成后" in row["text"])
        self.assertEqual(error["level"], "error")
        self.assertEqual(logs[-1]["level"], "warning")
        self.assertTrue(all(row["level"] != "success" for row in logs))

    def test_idle_event_marks_route_on_its_own_background_task(self):
        def completed(_cfg, email, path, **kwargs):
            kwargs["task_event"](1, "running", proxy="none", step="直连补全中")
            return {"email": email, "registration_state": "complete"}
        logs = self.run_cycle(completed)
        marked = next(row for row in logs if "直连补全中" in row["text"])
        self.assertEqual(marked["source"], "background")
        self.assertEqual(marked["route_type"], "direct")
        self.assertEqual(marked["task"], 1)

    def test_idle_block_is_warning_and_single_argument_log_callbacks_still_work(self):
        def blocked(_cfg, email, path, **kwargs):
            record = account_store.load_accounts(path)[0]
            record["registration_identity_required"] = True
            record["identity_recovery_attempts"] = 2
            record["security_completion_error"] = "registration_identity_verification_required"
            record["last_recovery_block_reason"] = "identity_verification_required"
            account_store.upsert_account_record(record, path)
            return None
        logs = self.run_cycle(blocked)
        self.assertEqual(logs[-1]["level"], "warning")
        self.assertIn("官方身份验证未通过", logs[-1]["text"])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "accounts.json"
            account_store.upsert_account_record({"email": "fixture@icloud.com", "registration_state": "security_pending"}, path)
            lines = []
            manager = IdleRecovery(accounts_path=path, settings_path=path.with_name("idle.json"), load_config=lambda: {}, registration_busy=lambda: False, log=lines.append, runner=lambda *_args, **_kwargs: None)
            manager.cycle()
            self.assertTrue(any("1/3 未完成" in line for line in lines))


if __name__ == "__main__":
    unittest.main()
