"""Offline compatibility checks for the native CDK command and shared locks."""

from pathlib import Path
import io
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "engine"))
from common import rust_cdk_bridge as bridge
from common.mailbox_cdk_supply import MailboxCDKSupply


class RustCdkBridgeTests(unittest.TestCase):
    def test_discovery_stays_inside_the_selected_root_and_prefers_installed_binary(self):
        suffix = ".exe" if os.name == "nt" else ""
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            root = Path(directory).resolve()
            release = root / "rust-panel/target/release" / ("registration-rust-panel" + suffix)
            release.parent.mkdir(parents=True)
            release.write_bytes(b"fixture")
            self.assertEqual(bridge.configured_binary(root), str(release))
            self.assertEqual(bridge.configured_binary(root / "another-project"), "")
            self.assertEqual(bridge.configured_binary(), "")
            installed = root / "native" / ("registration-rust-cdk" + suffix)
            installed.parent.mkdir()
            installed.write_bytes(b"fixture")
            self.assertEqual(bridge.configured_binary(root), str(installed))
            importer_calls = []
            supply = MailboxCDKSupply(root / "data/cards.json", lambda *_: importer_calls.append(True))
            response = {"ok": True, "cards": 1, "received": 1, "added": 1}
            with patch.object(bridge, "run_supply", return_value=response) as native:
                result = supply.supply_one("group-a")
            self.assertEqual(result["added"], 1)
            native.assert_called_once_with(supply.path, 1, stop_check=None)
            self.assertEqual(importer_calls, [])

    def test_explicit_binary_and_empty_rollback_setting_override_discovery(self):
        suffix = ".exe" if os.name == "nt" else ""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            binary = root / "native" / ("registration-rust-cdk" + suffix)
            binary.parent.mkdir()
            binary.write_bytes(b"fixture")
            for value in (sys.executable, "does-not-exist", "", "  "):
                with self.subTest(setting=value), patch.dict(os.environ, {"RUST_CDK_SUPPLY_BINARY": value}):
                    self.assertEqual(bridge.configured_binary(root), value.strip())

    def test_discovery_rejects_directories_and_symlinks(self):
        suffix = ".exe" if os.name == "nt" else ""
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {}, clear=True):
            root = Path(directory).resolve()
            binary = root / "native" / ("registration-rust-cdk" + suffix)
            binary.mkdir(parents=True)
            self.assertEqual(bridge.configured_binary(root), "")
            binary.rmdir()
            target = root / "other-program"
            target.write_bytes(b"fixture")
            try:
                binary.symlink_to(target)
            except OSError:
                self.skipTest("Creating a symlink requires host permission")
            self.assertEqual(bridge.configured_binary(root), "")

    def test_native_command_receives_only_root_and_bounded_limit(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "data" / "mailbox_cdk_supply.json"
            captured = {}

            def start(command, **kwargs):
                captured.update(command=command, **kwargs)
                kwargs["stdout"].write(json.dumps({"ok": True, "cards": 1, "received": 1, "added": 1}).encode())
                return FakeProcess()

            with patch.dict(os.environ, {"RUST_CDK_SUPPLY_BINARY": sys.executable}), patch.object(bridge.subprocess, "Popen", side_effect=start):
                result = bridge.run_supply(path, 3)
            self.assertEqual(result["added"], 1)
            self.assertEqual(captured["command"], [sys.executable, "--mailbox-cdk-supply"])
            self.assertEqual(captured["env"]["RUST_CDK_SUPPLY_ROOT"], str(Path(directory).resolve()))
            self.assertEqual(captured["env"]["RUST_CDK_SUPPLY_LIMIT"], "3")

    def test_bad_output_never_echoes_child_credentials(self):
        def start(_command, **kwargs):
            kwargs["stdout"].write(b"private-code-and-token")
            return FakeProcess()
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"RUST_CDK_SUPPLY_BINARY": sys.executable}), patch.object(bridge.subprocess, "Popen", side_effect=start):
            with self.assertRaises(bridge.RustCdkError) as caught:
                bridge.run_supply(Path(directory) / "data" / "cards.json")
        self.assertNotIn("private-code", str(caught.exception))
        self.assertEqual(caught.exception.code, "rust_cdk_result_invalid")

    def test_stop_before_launch_does_not_start_a_process(self):
        with patch.dict(os.environ, {"RUST_CDK_SUPPLY_BINARY": sys.executable}), patch.object(bridge.subprocess, "Popen") as start:
            with self.assertRaises(bridge.RustCdkError) as caught:
                bridge.run_supply(Path("data/cards.json"), stop_check=lambda: True)
        self.assertEqual(caught.exception.code, "cdk_cancelled")
        start.assert_not_called()

    def test_old_supply_delegates_and_does_not_call_the_python_importer(self):
        with tempfile.TemporaryDirectory() as directory:
            importer_calls = []
            supply = MailboxCDKSupply(Path(directory) / "data" / "cards.json", lambda *_: importer_calls.append(True))
            response = {"ok": True, "cards": 1, "received": 1, "added": 1}
            with patch.dict(os.environ, {"RUST_CDK_SUPPLY_BINARY": sys.executable}), patch.object(bridge, "run_supply", return_value=response) as native:
                result = supply.supply_one("group-a")
                self.assertEqual(result["group_id"], "group-a")
                native.assert_called_once_with(supply.path, 1, stop_check=None)
            self.assertFalse(supply.running)
            self.assertEqual(importer_calls, [])

    def test_shared_file_lock_is_reentrant_for_legacy_nested_operations(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "store.json"
            with bridge.exclusive_json_lock(path):
                with bridge.exclusive_json_lock(path):
                    self.assertTrue(path.with_name(path.name + ".lock").is_file())

    def test_invalid_child_counters_are_rejected_without_echoing_unknown_fields(self):
        invalid_counts = (-1, 1_000_001, True, 1.5, "1")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "data" / "cards.json"
            for name in ("cards", "received", "added", "retry_after"):
                for count in invalid_counts:
                    with self.subTest(field=name, value=count):
                        payload = {"ok": True, "cards": 1, "received": 1, "added": 1,
                                   name: count, "supplier_body": "private-token-and-card"}

                        def start(_command, **kwargs):
                            kwargs["stdout"].write(json.dumps(payload).encode())
                            return FakeProcess()

                        with patch.dict(os.environ, {"RUST_CDK_SUPPLY_BINARY": sys.executable}), patch.object(bridge.subprocess, "Popen", side_effect=start):
                            with self.assertRaises(bridge.RustCdkError) as caught:
                                bridge.run_supply(path)
                        self.assertEqual(caught.exception.code, "rust_cdk_result_invalid")
                        self.assertNotIn("private-token-and-card", str(caught.exception))

    def test_success_projects_only_public_counts_and_discards_child_secret_fields(self):
        payload = {"ok": True, "cards": 1, "received": 4, "added": 3, "retry_after": 0,
                   "error_code": "", "password": "private-password", "code": "PRIVATE_CARD_123",
                   "pickup_url": "https://pickup.example.com/private-token",
                   "nested": {"supplier_body": "private-supplier-body"}}

        def start(_command, **kwargs):
            kwargs["stdout"].write(json.dumps(payload).encode())
            return FakeProcess()

        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"RUST_CDK_SUPPLY_BINARY": sys.executable}), patch.object(bridge.subprocess, "Popen", side_effect=start):
            result = bridge.run_supply(Path(directory) / "data" / "cards.json")
        self.assertEqual(result, {"ok": True, "cards": 1, "received": 4, "added": 3, "retry_after": 0})
        public = json.dumps(result)
        self.assertNotIn("private", public)
        self.assertNotIn("PRIVATE_CARD", public)


class FakeProcess:
    returncode = 0
    pid = 123456

    def poll(self):
        return 0

    def wait(self, timeout=None):
        return 0


if __name__ == "__main__":
    unittest.main()
