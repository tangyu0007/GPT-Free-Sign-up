"""Compatibility entry point for the Rust CDK service and shared file locks."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import json
import os
import re
import signal
import subprocess
import tempfile
import threading
import time


class RustCdkError(RuntimeError):
    def __init__(self, code="rust_cdk_failed", retry_after=0):
        messages = {
            "cdk_manual_required": "取号网站要求人机验证，请到网站完成兑换后导入邮箱",
            "cdk_manual_review": "原卡密发货需要人工核对，已保留检查点",
            "cdk_rate_limited": "取号服务限流，稍后继续原卡密请求",
            "cdk_delivery_deferred": "供应商暂时缺货，原卡密已保留",
            "cdk_invalid": "CDK 无效，已停止使用这张卡密",
            "cdk_supply_empty": "没有待用 CDK",
            "cdk_supply_disabled": "CDK 自动供给未启用",
            "cdk_cancelled": "CDK 领取已停止，已受理的发货检查点已保存",
            "cdk_stopped": "CDK 领取已停止，尚未提交新的兑换",
        }
        super().__init__(messages.get(code, "Rust CDK 领取未完成，原卡密和发货检查点已保留"))
        self.code = code
        self.retry_after = retry_after


_FILE_LOCK = threading.RLock()
_HELD = threading.local()


@contextmanager
def exclusive_json_lock(path):
    """Match Rust's `<document>.lock` and allow nested legacy calls."""
    path = Path(path).resolve()
    key = str(path)
    with _FILE_LOCK:
        held = getattr(_HELD, "paths", None)
        if held is None:
            held = _HELD.paths = set()
        if key in held:
            yield
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = path.with_name(path.name + ".lock")
        with lock_path.open("a+b") as handle:
            if os.name == "nt":
                import msvcrt
                if not lock_path.stat().st_size:
                    handle.write(b"0")
                    handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                os.chmod(lock_path, 0o600)
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            held.add(key)
            try:
                yield
            finally:
                held.remove(key)
                if os.name == "nt":
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def configured_binary(root=None):
    """Prefer an explicit setting, then discover a binary only in this root.

    An explicitly empty value disables discovery for rollback. An invalid
    explicit path is left for run_supply to reject instead of silently
    switching back to the legacy implementation.
    """
    if "RUST_CDK_SUPPLY_BINARY" in os.environ:
        return os.environ["RUST_CDK_SUPPLY_BINARY"].strip()
    if root is None:
        return ""
    root = Path(root).resolve()
    suffix = ".exe" if os.name == "nt" else ""
    for relative in (
        Path("native") / ("registration-rust-cdk" + suffix),
        Path("rust-panel/target/release") / ("registration-rust-panel" + suffix),
    ):
        candidate = root / relative
        try:
            if candidate.is_file() and not candidate.is_symlink() and candidate.resolve() == candidate:
                return str(candidate)
        except OSError:
            continue
    return ""


def atomic_json_write(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        owner = path.stat()
    except FileNotFoundError:
        owner = None
    descriptor, temporary = tempfile.mkstemp(prefix="." + path.name + ".", dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(value, handle, ensure_ascii=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o600)
        if owner is not None and os.name != "nt":
            os.chown(temporary, owner.st_uid, owner.st_gid)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def run_supply(path, limit=1, *, stop_check=None):
    root = Path(path).resolve().parent.parent
    binary = configured_binary(root)
    if not binary or not Path(binary).is_file() or Path(binary).is_symlink() or not 1 <= int(limit) <= 20:
        raise RustCdkError("rust_cdk_configuration_invalid")
    if callable(stop_check) and stop_check():
        raise RustCdkError("cdk_cancelled")
    environment = os.environ.copy()
    environment["RUST_CDK_SUPPLY_ROOT"] = str(root)
    environment["RUST_CDK_SUPPLY_LIMIT"] = str(int(limit))
    creation = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW} if os.name == "nt" else {"start_new_session": True}
    with tempfile.TemporaryFile() as output:
        try:
            child = subprocess.Popen([binary, "--mailbox-cdk-supply"], cwd=environment["RUST_CDK_SUPPLY_ROOT"], env=environment,
                                     stdout=output, stderr=subprocess.DEVNULL, **creation)
        except OSError:
            raise RustCdkError("rust_cdk_start_failed") from None
        deadline = time.monotonic() + int(limit) * 300 + 30
        stop_sent = False
        oversized = False
        while child.poll() is None:
            oversized = oversized or output.tell() > 1024 * 1024
            stop = oversized or time.monotonic() >= deadline or (callable(stop_check) and stop_check())
            if stop and not stop_sent:
                try:
                    child.send_signal(signal.CTRL_BREAK_EVENT) if os.name == "nt" else os.killpg(child.pid, signal.SIGINT)
                except OSError:
                    pass
                stop_sent = True
                # Keep waiting for Rust to archive any accepted redemption.
                # A parent-side hard kill could otherwise lose a paid delivery.
            try:
                child.wait(timeout=0.1)
            except subprocess.TimeoutExpired:
                pass
        child.wait()
        output.seek(0)
        raw = output.read(1024 * 1024 + 1)
        if oversized or len(raw) > 1024 * 1024:
            raise RustCdkError("rust_cdk_interrupted")
    try:
        line = raw.decode("utf-8").strip().splitlines()[-1]
        value = json.loads(line)
        if not isinstance(value, dict) or type(value.get("ok")) is not bool:
            raise ValueError()
        result = {"ok": value["ok"]}
        for name in ("cards", "received", "added", "retry_after"):
            count = value.get(name, 0)
            if type(count) is not int or not 0 <= count <= 1_000_000:
                raise ValueError()
            result[name] = count
        code = value.get("error_code", "")
        if not isinstance(code, str) or not re.fullmatch(r"[a-z0-9_]{0,100}", code):
            raise ValueError()
    except (UnicodeError, ValueError, IndexError):
        raise RustCdkError("rust_cdk_result_invalid") from None
    if not result["ok"] or child.returncode:
        raise RustCdkError(code or "rust_cdk_failed", result["retry_after"])
    return result
