"""Safe pickup schema diagnostics and per-task delivery, without network I/O."""
from __future__ import annotations

import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import mail
from register import protocol

ALIAS = "fixture+diagnostic@icloud.com"
CODE = "873219"
PRIVATE = "fixture-private-value-never-log"


class PickupDiagnosticsTests(unittest.TestCase):
    def provider(self):
        provider = object.__new__(mail.ICloudApiProvider)
        provider.conf = {"wait_timeout": 1, "wait_interval": 0.2}
        provider.pickup_parser = SimpleNamespace(regex="", paths=[])
        provider.request_pickup = MagicMock(return_value={"messages": [{
            "to": [ALIAS], "code": CODE, "text": PRIVATE,
        }]})
        return provider

    def mailbox(self, shape=None):
        raw = {"messages": [{"headers": {"To": ALIAS}, "code": CODE, "body": PRIVATE}]}
        return {"address": ALIAS, "_pickup_response_shape": shape or mail._pickup_recipient_shape(raw)}

    def test_schema_recognises_fixed_header_names_and_nested_mail_body_types(self):
        raw = {"mail": {"latest": {
            "headers": {"tO": ALIAS, "DELIVERED-TO": {"value": PRIVATE}, "X-Secret": PRIVATE},
            "body": {"text": PRIVATE, "html": "<p>" + CODE + "</p>", PRIVATE: PRIVATE},
            "code": CODE, "token": PRIVATE,
        }}}
        shape = mail._pickup_recipient_shape(raw)
        self.assertIn("root.mail.latest.headers.To:str", shape)
        self.assertIn("root.mail.latest.headers.Delivered-To:dict", shape)
        self.assertIn("root.mail.latest.body.text:str", shape)
        self.assertIn("root.mail.latest.body.html:str", shape)
        for secret in (ALIAS, PRIVATE, CODE, "X-Secret", "token", "<p>"):
            self.assertNotIn(secret, shape)

    def test_header_list_never_logs_arbitrary_name_or_value(self):
        raw = {"headers": [
            {"name": PRIVATE, "value": PRIVATE},
            {"Name": "tO", "Value": ALIAS},
            {"name": "delivered-to", "value": {"address": PRIVATE}},
        ]}
        shape = mail._pickup_recipient_shape(raw)
        self.assertIn("root.headers[].To.value:str", shape)
        self.assertIn("root.headers[].Delivered-To.value:dict", shape)
        self.assertNotIn(PRIVATE, shape)
        self.assertNotIn(ALIAS, shape)
        self.assertNotIn(".name", shape)

    def test_schema_has_bounded_size_depth_and_traversal_even_for_cycles(self):
        cyclic = {"to": PRIVATE}
        cyclic["latest"] = cyclic
        shape = mail._pickup_recipient_shape({"messages": [cyclic] * 5000})
        self.assertLessEqual(len(shape), 1600)
        self.assertLessEqual(len(shape.split(",")), 20)
        self.assertNotIn(PRIVATE, shape)
        self.assertNotIn("latest." * 9, shape)

    def test_sink_gets_diagnostics_when_standard_logger_is_disabled(self):
        messages = []
        token = mail.PICKUP_DIAGNOSTIC_SINK.set(messages.append)
        try:
            with patch.object(mail.logger, "disabled", True), patch.object(mail.logger, "warning") as warning:
                self.assertEqual(self.provider()._wait_for_pickup_code(self.mailbox()), CODE)
                warning.assert_not_called()
        finally:
            mail.PICKUP_DIAGNOSTIC_SINK.reset(token)
        self.assertEqual(len(messages), 1)
        self.assertIn("[iCloud] 取码诊断", messages[0])
        self.assertIn("轮询=1", messages[0])
        self.assertIn("匹配记录=1", messages[0])
        self.assertIn("headers.To:str", messages[0])
        for secret in (ALIAS, PRIVATE, CODE):
            self.assertNotIn(secret, messages[0])

    def test_no_sink_uses_warning_instead_of_silent_info(self):
        token = mail.PICKUP_DIAGNOSTIC_SINK.set(None)
        try:
            with patch.object(mail.logger, "warning") as warning:
                self.assertEqual(self.provider()._wait_for_pickup_code(self.mailbox()), CODE)
        finally:
            mail.PICKUP_DIAGNOSTIC_SINK.reset(token)
        warning.assert_called_once()
        self.assertEqual(warning.call_args.args[0], "%s")
        self.assertIn("[iCloud] 取码诊断", warning.call_args.args[1])
        self.assertNotIn(CODE, warning.call_args.args[1])

    def test_sink_failure_cannot_change_a_successful_code_result(self):
        def failed_sink(_message):
            raise RuntimeError(PRIVATE)
        token = mail.PICKUP_DIAGNOSTIC_SINK.set(failed_sink)
        try:
            with patch.object(mail.logger, "warning") as warning:
                self.assertEqual(self.provider()._wait_for_pickup_code(self.mailbox()), CODE)
        finally:
            mail.PICKUP_DIAGNOSTIC_SINK.reset(token)
        warning.assert_called_once()
        self.assertNotIn(PRIVATE, warning.call_args.args[1])

    def test_two_concurrent_tasks_keep_their_diagnostic_sinks_separate(self):
        barrier = threading.Barrier(2)
        def run(header):
            messages = []
            shape = mail._pickup_recipient_shape({"headers": {header: PRIVATE}})
            token = mail.PICKUP_DIAGNOSTIC_SINK.set(messages.append)
            try:
                barrier.wait(timeout=3)
                code = self.provider()._wait_for_pickup_code(self.mailbox(shape))
            finally:
                mail.PICKUP_DIAGNOSTIC_SINK.reset(token)
            return code, messages, mail.PICKUP_DIAGNOSTIC_SINK.get()
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(run, header) for header in ("To", "Delivered-To")]
            first, second = [future.result(timeout=5) for future in futures]
        for result in (first, second):
            self.assertEqual(result[0], CODE)
            self.assertEqual(len(result[1]), 1)
            self.assertIsNone(result[2])
            self.assertNotIn(PRIVATE, result[1][0])
        self.assertIn("root.headers.To:str", first[1][0])
        self.assertNotIn("Delivered-To", first[1][0])
        self.assertIn("root.headers.Delivered-To:str", second[1][0])
        self.assertNotIn("root.headers.To:", second[1][0])

    def test_registration_installs_task_sink_and_restores_outer_context_on_failure(self):
        observed = []
        outer = lambda _text: None
        token = mail.PICKUP_DIAGNOSTIC_SINK.set(outer)
        registrar = MagicMock()
        trace = MagicMock()
        trace.path = ROOT / "engine/data/registration_logs/diagnostic-fixture.jsonl"
        def fail_registration(*_args, **_kwargs):
            sink = mail.PICKUP_DIAGNOSTIC_SINK.get()
            observed.append(sink)
            sink("[iCloud] 取码诊断 · 轮询=1 · 字段=none")
            raise RuntimeError("fixture bounded failure")
        registrar.register.side_effect = fail_registration
        try:
            with patch.object(protocol, "PlatformRegistrar", return_value=registrar), patch.object(protocol, "RegistrationTrace", return_value=trace), patch.object(protocol, "log") as log, patch.object(protocol, "stats", {"done": 0, "fail": 0}):
                self.assertIsNone(protocol.register_one(12, mail_config={}))
                self.assertTrue(any(call.args[0].startswith("[任务12] [iCloud] 取码诊断") for call in log.call_args_list))
            self.assertEqual(len(observed), 1)
            self.assertIsNot(observed[0], outer)
            self.assertIs(mail.PICKUP_DIAGNOSTIC_SINK.get(), outer)
        finally:
            mail.PICKUP_DIAGNOSTIC_SINK.reset(token)

    def test_repair_installs_task_sink_and_restores_outer_context_on_failure(self):
        observed = []
        outer = lambda _text: None
        token = mail.PICKUP_DIAGNOSTIC_SINK.set(outer)
        def fail_mailbox(*_args, **_kwargs):
            sink = mail.PICKUP_DIAGNOSTIC_SINK.get()
            observed.append(sink)
            sink("[iCloud] 取码诊断 · 轮询=1 · 字段=none")
            raise RuntimeError("fixture bounded failure")
        try:
            with patch.object(protocol, "create_mailbox", side_effect=fail_mailbox), patch.object(protocol, "log") as log:
                with self.assertRaisesRegex(RuntimeError, "fixture bounded failure"):
                    protocol.repair_security_one(23, account={"email": ALIAS, "registration_state": "security_pending"}, mail_config={})
                self.assertTrue(any(call.args[0].startswith("[任务23] [iCloud] 取码诊断") for call in log.call_args_list))
            self.assertEqual(len(observed), 1)
            self.assertIsNot(observed[0], outer)
            self.assertIs(mail.PICKUP_DIAGNOSTIC_SINK.get(), outer)
        finally:
            mail.PICKUP_DIAGNOSTIC_SINK.reset(token)


if __name__ == "__main__":
    unittest.main()
