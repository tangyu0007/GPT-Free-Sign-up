"""Offline checks for opt-in Rust workers and the retained Python batch owner."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "engine"))
from common import rust_registration_bridge as bridge
from common.registration_concurrency import DISPATCH_CONTROLLER, DynamicRegistrationController


def result(status="success", email="fixture@example.com", code=""):
    return {"ok": status == "success", "status": status, "email": email, "error_code": code,
            "retryable": False, "traffic_bytes": 123, "elapsed_seconds": 1.5, "route_type": "proxy"}


class FakeProcess:
    def __init__(self, *, code=0, polls=0):
        self.returncode = code
        self.polls = polls
        self.waits = 0
        self.signals = []
        self.pid = 12345

    def poll(self):
        if self.polls:
            self.polls -= 1
            return None
        return self.returncode

    def wait(self, timeout=None):
        self.waits += 1
        if self.polls and timeout is not None:
            raise bridge.subprocess.TimeoutExpired("fixture", timeout)
        return self.returncode

    def send_signal(self, value):
        self.signals.append(value)


class BridgeFixture:
    def __enter__(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name).resolve()
        self.binary = self.root / "native" / ("registrar.exe" if os.name == "nt" else "registrar")
        self.binary.parent.mkdir()
        self.binary.write_bytes(b"fixture")
        (self.root / "config.yaml").write_text("registration: {}\n", encoding="utf-8")
        self.environment = patch.dict(os.environ, {
            "RUST_REGISTRATION_NATIVE_ENABLE": "1", "RUST_REGISTRATION_NATIVE_BINARY": str(self.binary),
            "RUST_REGISTRATION_NATIVE_DSN": "dbname=my_registration_accounts user=fixture password=private-dsn",
        }, clear=True)
        self.environment.start()
        return self

    def __exit__(self, *args):
        self.environment.stop()
        self.temporary.cleanup()


class RustRegistrationCommandTests(unittest.TestCase):
    def test_disabled_is_the_default_and_binary_presence_does_not_enable(self):
        with BridgeFixture() as fixture, patch.dict(os.environ, {"RUST_REGISTRATION_NATIVE_ENABLE": ""}), patch.object(bridge.subprocess, "Popen") as start:
            self.assertFalse(bridge.enabled())
            with self.assertRaises(bridge.RustRegistrationError) as caught:
                bridge.run_one(fixture.root, group_id="group-a")
            self.assertEqual(caught.exception.code, "rust_registration_disabled")
            start.assert_not_called()

    def test_root_binary_and_dsn_are_required_without_implicit_discovery(self):
        with BridgeFixture() as fixture:
            for key in ("RUST_REGISTRATION_NATIVE_BINARY", "RUST_REGISTRATION_NATIVE_DSN"):
                with self.subTest(key=key), patch.dict(os.environ, {key: ""}), patch.object(bridge.subprocess, "Popen") as start:
                    with self.assertRaises(bridge.RustRegistrationError):
                        bridge.run_one(fixture.root, group_id="group-a")
                    start.assert_not_called()

    def test_command_contains_no_mailbox_credentials_or_dsn(self):
        captured = {}
        def start(command, **kwargs):
            captured.update(command=command, **kwargs)
            kwargs["stdout"].write(json.dumps(result()).encode())
            return FakeProcess()
        with BridgeFixture() as fixture, patch.dict(os.environ, {"RUST_REGISTRATION_CANDIDATE_DSN":"private-candidate"}), patch.object(bridge.subprocess, "Popen", side_effect=start):
            actual = bridge.run_one(fixture.root, group_id="group-a", email="Fixture@Example.com", task_index=4)
            self.assertEqual(captured["command"], [str(fixture.binary), "--registration-native-run"])
            self.assertEqual(captured["cwd"], str(fixture.root))
        self.assertEqual(actual["status"], "success")
        self.assertEqual(captured["env"]["RUST_REGISTRATION_NATIVE_TASK_INDEX"], "4")
        self.assertEqual(captured["env"]["RUST_REGISTRATION_NATIVE_EMAIL"], "fixture@example.com")
        self.assertNotIn("RUST_REGISTRATION_CANDIDATE_DSN", captured["env"])
        self.assertEqual(captured["stderr"], bridge.subprocess.DEVNULL)
        self.assertNotIn("private-dsn", " ".join(captured["command"]))

    def test_raw_child_output_and_stderr_are_never_exposed(self):
        def start(_command, **kwargs):
            kwargs["stdout"].write(b"password=private-secret-and-token")
            return FakeProcess(code=1)
        with BridgeFixture() as fixture, patch.object(bridge.subprocess, "Popen", side_effect=start):
            with self.assertRaises(bridge.RustRegistrationError) as caught:
                bridge.run_one(fixture.root, group_id="group-a")
        self.assertEqual(caught.exception.code, "rust_registration_result_invalid")
        self.assertNotIn("private-secret", str(caught.exception))

    def test_runtime_comparison_context_contains_only_supported_fields(self):
        captured={}
        def start(_command,**kwargs):
            captured.update(kwargs["env"])
            kwargs["stdout"].write(json.dumps(result()).encode())
            return FakeProcess()
        with BridgeFixture() as fixture, patch.object(bridge.subprocess,"Popen",side_effect=start):
            bridge.run_one(fixture.root,group_id="group-a",registration_options={
                "protocol_enable_totp_after_register":True,"protocol_account_timeout":123,
                "private_api_key":"must-not-cross-boundary","threads":100,
            })
        expected=json.loads(captured["RUST_REGISTRATION_NATIVE_RUNTIME_JSON"])
        self.assertEqual(expected,{"registration":{"protocol_enable_totp_after_register":True,"protocol_account_timeout":123}})

    def test_result_whitelist_drops_private_unknown_fields(self):
        payload = {**result(), "password":"private", "access_token":"private", "pickup_url":"private", "route_type":"http://private-proxy"}
        actual = bridge._public_result(json.dumps(payload).encode(), requested_email="", returncode=0)
        self.assertNotIn("password", actual)
        self.assertNotIn("access_token", actual)
        self.assertNotIn("pickup_url", actual)
        self.assertEqual(actual["route_type"], "proxy")

    def test_public_result_rejects_changed_identity_and_inconsistent_success(self):
        for payload, code in ((result(),1), ({**result(),"ok":False},0), ({**result(),"traffic_bytes":True},0), ({**result(),"elapsed_seconds":float("nan")},0)):
            with self.subTest(payload=payload), self.assertRaises(bridge.RustRegistrationError):
                bridge._public_result(json.dumps(payload).encode(), requested_email="", returncode=code)
        with self.assertRaises(bridge.RustRegistrationError):
            bridge._public_result(json.dumps(result()).encode(), requested_email="other@example.com", returncode=0)

    def test_stop_before_launch_returns_cancelled_without_starting(self):
        with BridgeFixture() as fixture, patch.object(bridge.subprocess, "Popen") as start:
            actual = bridge.run_one(fixture.root, group_id="group-a", stop_check=lambda:True)
        self.assertEqual(actual["status"], "cancelled")
        start.assert_not_called()

    def test_cancellation_signals_once_and_keeps_waiting_for_checkpoint_result(self):
        child = FakeProcess(code=1, polls=3)
        calls = 0
        def stopped():
            nonlocal calls
            calls += 1
            return calls > 1
        def start(_command, **kwargs):
            kwargs["stdout"].write(json.dumps(result("pending", code="registration_security_pending")).encode())
            return child
        with BridgeFixture() as fixture, patch.object(bridge.subprocess, "Popen", side_effect=start), patch.object(bridge.os, "killpg", create=True) as killpg:
            actual = bridge.run_one(fixture.root, group_id="group-a", stop_check=stopped)
        self.assertEqual(actual["status"], "pending")
        self.assertGreaterEqual(child.waits, 3)
        self.assertEqual(len(child.signals) + killpg.call_count, 1)


async def wait_until(predicate, timeout=3):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("offline worker did not reach expected state")
        await asyncio.sleep(0.01)


class RustRegistrationBatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_unsupported_options_are_rejected_before_native_work(self):
        options = ({"provider_type":"outlook_token"},{"keep_on_fail":True},{"group_plan":["group-a"]})
        with BridgeFixture() as fixture, patch.object(bridge, "run_one") as run:
            for option in options:
                with self.subTest(option=option), self.assertRaises(bridge.RustRegistrationError):
                    await bridge.run_register_native({}, root=fixture.root, group_id="group-a", **option)
            run.assert_not_called()

    async def test_auto_mode_never_silently_drops_other_active_mail_providers(self):
        config={"mail":{"providers":[{"type":"outlook_token","enable":True,"mailboxes":"fixture----private"}]}}
        with BridgeFixture() as fixture, patch.object(bridge,"run_one") as run:
            with self.assertRaises(bridge.RustRegistrationError):
                await bridge.run_register_native(config,root=fixture.root,group_id="group-a")
            run.assert_not_called()

    async def test_batch_runs_one_native_command_per_task_and_emits_public_metrics(self):
        events = []
        def native(_root, **kwargs):
            return result(email=f"fixture{kwargs['task_index']}@example.com")
        with BridgeFixture() as fixture, patch.object(bridge,"run_one",side_effect=native) as run:
            actual = await bridge.run_register_native({},root=fixture.root,total=3,concurrency=3,
                group_id="group-a", task_index_offset=5, task_event=lambda *args,**kwargs:events.append((args,kwargs)))
        self.assertEqual(len(actual),3)
        self.assertEqual(run.call_count,3)
        self.assertEqual(sorted(call.kwargs["task_index"] for call in run.call_args_list),[6,7,8])
        terminal = [entry for entry in events if entry[0][1]=="success"]
        self.assertEqual(len(terminal),3)
        self.assertEqual(terminal[0][1]["registration_metrics"]["total_bytes"],123)
        self.assertTrue(run.call_args.kwargs["registration_options"]["protocol_sentinel_native_enabled"])

    async def test_fixed_email_keeps_one_exact_account_even_with_larger_total(self):
        with BridgeFixture() as fixture, patch.object(bridge,"run_one",return_value=result()) as run:
            actual = await bridge.run_register_native({},root=fixture.root,total=4,concurrency=4,
                fixed_email="fixture@example.com",group_id="group-a")
        self.assertEqual(len(actual),1)
        self.assertEqual(run.call_count,1)
        self.assertEqual(run.call_args.kwargs["email"],"fixture@example.com")

    async def test_live_controller_increase_and_decrease_change_future_admission(self):
        started = set()
        release = {index:threading.Event() for index in range(1,4)}
        def native(_root,**kwargs):
            index=kwargs["task_index"]
            started.add(index)
            release[index].wait(5)
            return result(email=f"fixture{index}@example.com")
        controller = DynamicRegistrationController(1)
        token = DISPATCH_CONTROLLER.set(controller)
        try:
            with BridgeFixture() as fixture, patch.dict(os.environ,{"RUST_REGISTRATION_NATIVE_MAX_CONCURRENCY":"3"}), patch.object(bridge,"run_one",side_effect=native):
                batch=asyncio.create_task(bridge.run_register_native({},root=fixture.root,total=3,concurrency=3,group_id="group-a"))
                await wait_until(lambda:len(started)==1)
                controller.set_requested(2)
                await wait_until(lambda:len(started)==2)
                controller.set_requested(1)
                first=min(started); second=max(started)
                release[first].set()
                await wait_until(lambda:controller.snapshot()["active"]==1)
                await asyncio.sleep(.15)
                self.assertEqual(len(started),2)
                release[second].set()
                await wait_until(lambda:len(started)==3)
                release[3].set()
                self.assertEqual(len(await batch),3)
        finally:
            for event in release.values():event.set()
            DISPATCH_CONTROLLER.reset(token)

    async def test_default_native_limit_is_one_across_separate_panel_batches(self):
        started=set(); release={index:threading.Event() for index in (1,2)}
        def native(_root,**kwargs):
            index=kwargs["task_index"]
            started.add(index)
            release[index].wait(5)
            return result(email=f"fixture{index}@example.com")
        try:
            with BridgeFixture() as fixture, patch.object(bridge,"run_one",side_effect=native):
                first=asyncio.create_task(bridge.run_register_native({},root=fixture.root,group_id="group-a"))
                second=asyncio.create_task(bridge.run_register_native({},root=fixture.root,group_id="group-a",task_index_offset=1))
                await wait_until(lambda:len(started)==1)
                await asyncio.sleep(.15)
                self.assertEqual(len(started),1)
                release[next(iter(started))].set()
                await wait_until(lambda:len(started)==2)
                for event in release.values():event.set()
                self.assertEqual(len(await first)+len(await second),2)
                self.assertEqual(bridge._ACTIVE_NATIVE,{})
        finally:
            for event in release.values():event.set()

    async def test_pause_and_stop_before_dispatch_do_not_start_native_work(self):
        state={"paused":True,"stop":False}
        with BridgeFixture() as fixture, patch.object(bridge,"run_one") as run:
            batch=asyncio.create_task(bridge.run_register_native({},root=fixture.root,group_id="group-a",
                pause_check=lambda:state["paused"],stop_check=lambda:state["stop"]))
            await asyncio.sleep(.15)
            run.assert_not_called()
            state["stop"]=True
            self.assertEqual(await batch,[])
            run.assert_not_called()

    async def test_batch_cancellation_retains_dispatch_slot_until_native_cleanup(self):
        started=threading.Event(); stop_seen=threading.Event(); release=threading.Event()
        events=[]
        def native(_root,**kwargs):
            started.set()
            while not kwargs["stop_check"]():
                stop_seen.wait(.01)
            stop_seen.set()
            release.wait(5)
            return result("pending",code="registration_security_pending")
        controller=DynamicRegistrationController(1)
        token=DISPATCH_CONTROLLER.set(controller)
        try:
            with BridgeFixture() as fixture, patch.object(bridge,"run_one",side_effect=native):
                batch=asyncio.create_task(bridge.run_register_native({},root=fixture.root,group_id="group-a",
                    task_event=lambda *args,**kwargs:events.append(args)))
                await wait_until(started.is_set)
                batch.cancel()
                await wait_until(stop_seen.is_set)
                self.assertFalse(batch.done())
                self.assertEqual(controller.snapshot()["active"],1)
                release.set()
                with self.assertRaises(asyncio.CancelledError):await batch
                self.assertEqual(controller.snapshot()["active"],0)
                self.assertTrue(any(event[1]=="pending" for event in events))
        finally:
            release.set()
            DISPATCH_CONTROLLER.reset(token)

    async def test_backpressure_retries_only_errors_that_precede_registration(self):
        wake=asyncio.Event(); wake.set()
        with BridgeFixture() as fixture, patch.object(bridge,"run_one",side_effect=[
            result("failed",email="",code="rust_registration_mailbox_busy"),result()
        ]) as run:
            actual=await bridge.run_register_native({},root=fixture.root,group_id="group-a",
                mailbox_wait_check=lambda:True,mailbox_wakeup=wake)
            self.assertEqual(len(actual),1)
            self.assertEqual(run.call_count,2)
        with BridgeFixture() as fixture, patch.object(bridge,"run_one",return_value=result("failed",code="email_otp_timeout")) as run:
            actual=await bridge.run_register_native({},root=fixture.root,group_id="group-a",mailbox_wait_check=lambda:True)
            self.assertEqual(actual,[])
            self.assertEqual(run.call_count,1)

    async def test_supplier_outage_stops_queued_workers_and_keeps_prior_success_events(self):
        started=[]; saved=set(); events=[]
        def native(_root,**kwargs):
            index=kwargs["task_index"]
            started.append(index)
            if index==1:
                saved.add(index)
                return result(email="done@example.com")
            return result("failed",email="failed@example.com",code="pickup_service_unavailable")
        with BridgeFixture() as fixture, patch.object(bridge,"run_one",side_effect=native):
            with self.assertRaises(bridge.RustRegistrationError) as caught:
                await bridge.run_register_native({},root=fixture.root,total=4,concurrency=4,group_id="group-a",
                    mailbox_wait_check=lambda:True,task_event=lambda *args,**kwargs:events.append((args,kwargs)))
        self.assertEqual(started,[1,2])
        self.assertEqual(saved,{1})
        self.assertEqual(caught.exception.code,"rust_registration_supplier_unavailable")
        self.assertFalse(str(caught.exception).startswith("pickup_service_unavailable:"))
        self.assertIn("已有账号与检查点已保留",str(caught.exception))
        terminals=[entry[0][1] for entry in events if entry[0][1] in {"success","failed","cancelled","pending"}]
        self.assertEqual(terminals.count("success"),1)
        self.assertEqual(terminals.count("failed"),1)
        self.assertEqual(terminals.count("cancelled"),2)
        self.assertEqual(bridge._ACTIVE_NATIVE,{})

    async def test_supplier_outage_waits_for_an_active_child_checkpoint_before_fatal(self):
        started=set(); stop_seen=threading.Event(); release=threading.Event(); saved=set(); events=[]
        def native(_root,**kwargs):
            index=kwargs["task_index"]
            started.add(index)
            if index==1:
                deadline=time.monotonic()+3
                while 2 not in started and time.monotonic()<deadline:
                    stop_seen.wait(.01)
                return result("failed",email="failed@example.com",code="pickup_service_unavailable")
            while not kwargs["stop_check"]():
                stop_seen.wait(.01)
            stop_seen.set()
            release.wait(5)
            saved.add(index)
            return result("pending",email="pending@example.com",code="registration_security_pending")
        controller=DynamicRegistrationController(2)
        token=DISPATCH_CONTROLLER.set(controller)
        try:
            with BridgeFixture() as fixture, patch.dict(os.environ,{"RUST_REGISTRATION_NATIVE_MAX_CONCURRENCY":"2"}), patch.object(bridge,"run_one",side_effect=native):
                batch=asyncio.create_task(bridge.run_register_native({},root=fixture.root,total=3,concurrency=3,group_id="group-a",
                    task_event=lambda *args,**kwargs:events.append((args,kwargs))))
                await wait_until(stop_seen.is_set)
                self.assertFalse(batch.done())
                self.assertTrue(controller.closed)
                self.assertEqual(controller.snapshot()["active"],1)
                self.assertEqual(started,{1,2})
                release.set()
                with self.assertRaises(bridge.RustRegistrationError) as caught:await batch
                self.assertEqual(caught.exception.code,"rust_registration_supplier_unavailable")
                self.assertEqual(saved,{2})
                self.assertTrue(any(event[0][1]=="pending" for event in events))
                self.assertEqual(controller.snapshot()["active"],0)
                self.assertEqual(bridge._ACTIVE_NATIVE,{})
        finally:
            release.set()
            DISPATCH_CONTROLLER.reset(token)

    async def test_supplier_outage_closes_admission_for_another_queued_batch_of_same_job(self):
        started=threading.Event(); release=threading.Event(); calls=[]
        def native(_root,**kwargs):
            calls.append(kwargs["task_index"])
            started.set()
            release.wait(5)
            return result("failed",email="failed@example.com",code="pickup_service_unavailable")
        controller=DynamicRegistrationController(2)
        token=DISPATCH_CONTROLLER.set(controller)
        try:
            with BridgeFixture() as fixture, patch.object(bridge,"run_one",side_effect=native):
                first=asyncio.create_task(bridge.run_register_native({},root=fixture.root,group_id="group-a"))
                await wait_until(started.is_set)
                second=asyncio.create_task(bridge.run_register_native({},root=fixture.root,group_id="group-a",task_index_offset=1))
                await asyncio.sleep(.1)
                release.set()
                with self.assertRaises(bridge.RustRegistrationError):await first
                self.assertEqual(await second,[])
                self.assertEqual(calls,[1])
                self.assertEqual(controller.snapshot()["active"],0)
        finally:
            release.set()
            DISPATCH_CONTROLLER.reset(token)


if __name__=="__main__":
    unittest.main()
