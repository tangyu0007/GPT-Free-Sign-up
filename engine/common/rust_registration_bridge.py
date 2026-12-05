"""Opt-in Rust single-account workers under the existing Python batch owner.

Only the Rust command allocates/finalizes mailboxes and writes account data.
This module preserves Python admission controls and exposes public counters,
never child stderr, account credentials, private pickup links, or raw bodies.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import threading
import time


MAX_OUTPUT_BYTES = 64 * 1024
_STATUSES = {"success", "pending", "failed", "cancelled"}
_RUNTIME_KEYS = {
    "protocol_tls_verify", "protocol_ca_bundle", "protocol_request_timeout", "protocol_connect_timeout",
    "protocol_oauth_timeout", "protocol_otp_timeout", "protocol_otp_poll_chunk", "protocol_sentinel_timeout",
    "protocol_sentinel_worker_timeout", "protocol_sentinel_bootstrap_cache_ttl", "protocol_sentinel_sdk_cache_ttl",
    "protocol_sentinel_behavior_duration_ms", "protocol_sentinel_native_enabled", "protocol_sentinel_vm_concurrency",
    "protocol_sentinel_worker_persistent", "protocol_sentinel_worker_pool_size", "protocol_verify_me",
    "protocol_enable_totp_after_register", "protocol_defer_security_after_account_created",
    "protocol_prefer_password_first_on_email_landing",
    "protocol_account_timeout", "timeout", "economy_mode", "post_register_health_check",
}
_ADMISSION_LOCK = threading.RLock()
_ACTIVE_NATIVE: dict[str, int] = {}


class RustRegistrationError(RuntimeError):
    def __init__(self, code: str):
        self.code = code if isinstance(code, str) and re.fullmatch(r"[a-z0-9_]{1,100}", code) else "rust_registration_failed"
        message = (
            "取件暂不可用，后续注册已停止；已有账号与检查点已保留"
            if self.code == "rust_registration_supplier_unavailable"
            else "Rust 注册未完成，请检查任务状态；已提交的账号检查点保留"
        )
        super().__init__(self.code + ": " + message)


def enabled() -> bool:
    """Never discover or enable a native registrar implicitly."""
    return os.environ.get("RUST_REGISTRATION_NATIVE_ENABLE") == "1"


def _native_limit() -> int:
    try:
        value = int(os.environ.get("RUST_REGISTRATION_NATIVE_MAX_CONCURRENCY", "1"))
        if not 1 <= value <= 100:
            raise ValueError()
        return value
    except (TypeError, ValueError):
        raise RustRegistrationError("rust_registration_concurrency_invalid") from None


def _email(value: object, *, optional: bool = False) -> str:
    if not isinstance(value, str):
        raise RustRegistrationError("rust_registration_email_invalid")
    value = value.strip().lower()
    if optional and not value:
        return ""
    if (len(value) > 320 or value.count("@") != 1 or any(character.isspace() or ord(character) < 32 for character in value)):
        raise RustRegistrationError("rust_registration_email_invalid")
    local, domain = value.split("@")
    if not local or "." not in domain:
        raise RustRegistrationError("rust_registration_email_invalid")
    return value


def _configuration(root) -> tuple[Path, str, str]:
    if not enabled():
        raise RustRegistrationError("rust_registration_disabled")
    try:
        root = Path(root).resolve(strict=True)
        binary_text = os.environ.get("RUST_REGISTRATION_NATIVE_BINARY", "").strip()
        binary = Path(binary_text)
        if (not binary_text or not binary.is_absolute() or not binary.is_file() or binary.is_symlink()
                or binary.resolve() != binary or root not in binary.parents
                or not (root / "config.yaml").is_file()):
            raise ValueError()
    except (OSError, ValueError, TypeError):
        raise RustRegistrationError("rust_registration_configuration_invalid") from None
    dsn = os.environ.get("RUST_REGISTRATION_NATIVE_DSN") or os.environ.get("ACCOUNT_POSTGRES_DSN")
    if not isinstance(dsn, str) or not dsn.strip() or len(dsn) > 16_384:
        raise RustRegistrationError("rust_registration_database_configuration_missing")
    return root, str(binary), dsn


def _public_result(raw: bytes, *, requested_email: str, returncode: int) -> dict:
    try:
        value = json.loads(raw.decode("utf-8").strip().splitlines()[-1])
        if not isinstance(value, dict) or value.get("status") not in _STATUSES or type(value.get("ok")) is not bool:
            raise ValueError()
        status = value["status"]
        if value["ok"] != (status == "success") or returncode not in {0, 1} or (status == "success" and returncode != 0):
            raise ValueError()
        email = _email(value.get("email", ""), optional=True)
        if requested_email and email and email != requested_email:
            raise ValueError()
        code = value.get("error_code", "")
        if not isinstance(code, str) or not re.fullmatch(r"[a-z0-9_]{0,100}", code):
            raise ValueError()
        retryable = value.get("retryable", False)
        if type(retryable) is not bool:
            raise ValueError()
        traffic = value.get("traffic_bytes")
        if traffic is not None and (type(traffic) is not int or not 0 <= traffic <= 2**64 - 1):
            raise ValueError()
        elapsed = value.get("elapsed_seconds", 0)
        if type(elapsed) not in {int, float} or not math.isfinite(elapsed) or elapsed < 0:
            raise ValueError()
        route = value.get("route_type", "proxy")
        if not isinstance(route, str) or not re.fullmatch(r"proxy|pool:[A-Z]{2}", route):
            route = "proxy"
        if status == "success" and not email:
            raise ValueError()
        return {"ok": value["ok"], "status": status, "email": email, "error_code": code,
                "retryable": retryable, "traffic_bytes": traffic, "elapsed_seconds": round(elapsed, 3), "route_type": route}
    except (UnicodeError, ValueError, IndexError, TypeError, RustRegistrationError):
        raise RustRegistrationError("rust_registration_result_invalid") from None


def run_one(root, *, group_id: str, email: str = "", task_index: int = 1,
            stop_check=None, timeout_seconds: float = 900, registration_options: dict | None = None) -> dict:
    """Run exactly one native worker; cancellation never hard-kills a writer."""
    root, binary, dsn = _configuration(root)
    email = _email(email, optional=True)
    if (not isinstance(group_id, str) or not group_id or len(group_id.encode("utf-8")) > 128
            or group_id != group_id.strip() or any(ord(character) < 32 for character in group_id)):
        raise RustRegistrationError("rust_registration_group_invalid")
    if type(task_index) is not int or not 1 <= task_index <= 100_000_000:
        raise RustRegistrationError("rust_registration_task_invalid")
    if type(timeout_seconds) not in {int, float} or not math.isfinite(timeout_seconds) or not 1 <= timeout_seconds <= 86_400:
        raise RustRegistrationError("rust_registration_timeout_invalid")
    if callable(stop_check) and stop_check():
        return {"ok": False, "status": "cancelled", "email": email, "error_code": "registration_cancelled",
                "retryable": False, "traffic_bytes": None, "elapsed_seconds": 0, "route_type": "proxy"}
    environment = os.environ.copy()
    for key in tuple(environment):
        if key.startswith("RUST_REGISTRATION_CANDIDATE_"):
            environment.pop(key)
    environment.pop("RUST_REGISTRATION_NATIVE_RUNTIME_JSON", None)
    if registration_options is not None:
        try:
            if not isinstance(registration_options, dict):
                raise ValueError()
            document = json.dumps({"registration": {key:value for key,value in registration_options.items() if key in _RUNTIME_KEYS}},
                                  ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            if len(document.encode("utf-8")) > 16_384:
                raise ValueError()
        except (TypeError, ValueError):
            raise RustRegistrationError("rust_registration_runtime_override_invalid") from None
        environment["RUST_REGISTRATION_NATIVE_RUNTIME_JSON"] = document
    environment.update({
        "RUST_REGISTRATION_NATIVE_ENABLE": "1", "RUST_REGISTRATION_NATIVE_ROOT": str(root),
        "RUST_REGISTRATION_NATIVE_DSN": dsn, "RUST_REGISTRATION_NATIVE_GROUP": group_id,
        "RUST_REGISTRATION_NATIVE_EMAIL": email, "RUST_REGISTRATION_NATIVE_TASK_INDEX": str(task_index),
    })
    creation = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW} if os.name == "nt" else {"start_new_session": True}
    with tempfile.TemporaryFile() as output:
        try:
            child = subprocess.Popen([binary, "--registration-native-run"], cwd=str(root), env=environment,
                                     stdout=output, stderr=subprocess.DEVNULL, **creation)
        except OSError:
            raise RustRegistrationError("rust_registration_start_failed") from None
        deadline = time.monotonic() + timeout_seconds
        stop_sent = False
        oversized = False
        while child.poll() is None:
            oversized = oversized or output.tell() > MAX_OUTPUT_BYTES
            stop = oversized or time.monotonic() >= deadline or (callable(stop_check) and stop_check())
            if stop and not stop_sent:
                try:
                    child.send_signal(signal.CTRL_BREAK_EVENT) if os.name == "nt" else os.killpg(child.pid, signal.SIGINT)
                except OSError:
                    pass
                stop_sent = True
            # Keep waiting after SIGINT. Rust settles an accepted upstream
            # mutation and saves its checkpoint before returning a result.
            try:
                child.wait(timeout=0.1)
            except subprocess.TimeoutExpired:
                pass
        child.wait()
        output.seek(0)
        raw = output.read(MAX_OUTPUT_BYTES + 1)
        if oversized or len(raw) > MAX_OUTPUT_BYTES:
            raise RustRegistrationError("rust_registration_output_too_large")
    return _public_result(raw, requested_email=email, returncode=child.returncode)


@asynccontextmanager
async def _dispatch_slot(controller, stopped, root):
    from register.sessions import JobCancelled
    key = str(Path(root).resolve())
    acquired = False
    try:
        while not acquired:
            if stopped():
                raise JobCancelled("stopped before native admission")
            with _ADMISSION_LOCK:
                if _ACTIVE_NATIVE.get(key, 0) < _native_limit():
                    _ACTIVE_NATIVE[key] = _ACTIVE_NATIVE.get(key, 0) + 1
                    acquired = True
            if not acquired:
                await asyncio.sleep(0.05)
        if controller is None:
            yield
        else:
            async with controller.slot(stopped):
                yield
    finally:
        if acquired:
            with _ADMISSION_LOCK:
                remaining = max(0, _ACTIVE_NATIVE.get(key, 1) - 1)
                if remaining:
                    _ACTIVE_NATIVE[key] = remaining
                else:
                    _ACTIVE_NATIVE.pop(key, None)


async def run_register_native(config: dict, *, root, total=1, concurrency=1, keep_on_fail=False,
                              fixed_email=None, provider_type=None, stop_check=None, drain_check=None,
                              pause_check=None, cancel_event=None, task_event=None, group_id="",
                              mailbox_wait_check=None, mailbox_wakeup=None, task_index_offset=0,
                              group_plan=None) -> list[dict]:
    """Batch adapter with no Python mailbox allocation or account writes.

    The panel remains responsible for rolling refill and for waiting on stock.
    Each admitted coroutine starts one Rust process and retains its dispatch
    slot until that process has completed all durable cleanup.
    """
    _configuration(root)
    _native_limit()
    provider = str(provider_type or "auto").strip().lower()
    engine = str((config.get("registration") or {}).get("engine") or "protocol").strip().lower()
    if provider not in {"auto", "any", "all", "icloud", "icloud_api"} or engine not in {"protocol", "http", "api"}:
        raise RustRegistrationError("rust_registration_mode_unsupported")
    if keep_on_fail or group_plan is not None:
        raise RustRegistrationError("rust_registration_mode_unsupported")
    if provider in {"auto", "any", "all"}:
        for entry in (config.get("mail") or {}).get("providers") or []:
            if (isinstance(entry, dict) and entry.get("enable", True) is True
                    and entry.get("type") not in {"icloud", "icloud_api"}
                    and (entry.get("mailboxes") or entry.get("pool") or entry.get("accounts")
                         or entry.get("type") in {"domain_api", "maddy_webui", "fastmail_api"})):
                raise RustRegistrationError("rust_registration_mode_unsupported")
    if type(total) is not int or not 1 <= total <= 100 or type(concurrency) is not int or not 1 <= concurrency <= 100:
        raise RustRegistrationError("rust_registration_batch_invalid")
    if type(task_index_offset) is not int or not 0 <= task_index_offset < 100_000_000:
        raise RustRegistrationError("rust_registration_task_invalid")
    fixed_email = _email(fixed_email or "", optional=True)
    count = 1 if fixed_email else total
    semaphore = asyncio.Semaphore(concurrency)
    from common.registration_concurrency import DISPATCH_CONTROLLER
    from register.sessions import JobCancelled
    controller = DISPATCH_CONTROLLER.get()
    supplier_failure = threading.Event()
    stopped = lambda: bool(supplier_failure.is_set()
        or (controller is not None and getattr(controller, "closed", False))
        or (callable(stop_check) and stop_check()) or (cancel_event is not None and cancel_event.is_set()))
    drained = lambda: bool(callable(drain_check) and drain_check())
    paused = lambda: bool(callable(pause_check) and pause_check())
    registration = dict(config.get("registration") or {})
    # Explicit native activation selects the verified Rust proof provider for
    # this worker; the persistent Python fallback configuration stays intact.
    registration["protocol_sentinel_native_enabled"] = True
    try:
        timeout = float(registration.get("protocol_account_timeout") or registration.get("timeout") or 600) + 180
        if not math.isfinite(timeout) or not 1 <= timeout <= 86_400:
            raise ValueError()
    except (TypeError, ValueError):
        raise RustRegistrationError("rust_registration_timeout_invalid") from None

    def emit(index, status, **fields):
        if callable(task_event):
            task_event(index, status, group_id=group_id, **fields)

    def stop_for_supplier():
        supplier_failure.set()
        # Rolling dispatch can already have queued another batch under this
        # same job. Closing its shared admission gate stops those workers too;
        # active children keep their slots until native cleanup has finished.
        close = getattr(controller, "close", None)
        if callable(close):
            close()

    async def worker(index):
        cancellation = threading.Event()
        current_stop = lambda: cancellation.is_set() or stopped()
        emit(index, "queued", email=fixed_email, step="等待 Rust 注册工位")
        try:
            async with semaphore:
                while True:
                    while paused() and not (stopped() or drained()):
                        await asyncio.sleep(0.1)
                    if stopped() or drained():
                        emit(index, "cancelled", email=fixed_email, step="注册已停止，尚未领取邮箱")
                        return None
                    async with _dispatch_slot(controller, lambda: stopped() or drained(), root):
                        if stopped() or drained():
                            emit(index, "cancelled", email=fixed_email, step="注册已停止，尚未领取邮箱")
                            return None
                        emit(index, "running", email=fixed_email, step="Rust 正在执行注册并保存检查点")
                        native = asyncio.create_task(asyncio.to_thread(
                            run_one, root, group_id=group_id, email=fixed_email,
                            task_index=task_index_offset + index, stop_check=current_stop, timeout_seconds=timeout,
                            registration_options=registration,
                        ))
                        was_cancelled = False
                        try:
                            result = await asyncio.shield(native)
                        except asyncio.CancelledError:
                            cancellation.set()
                            was_cancelled = True
                            while not native.done():
                                try:
                                    await asyncio.shield(native)
                                except asyncio.CancelledError:
                                    continue
                            result = native.result()
                        if result["error_code"] == "pickup_service_unavailable":
                            # Publish the stop before releasing native admission,
                            # so a queued worker cannot consume the next inbox.
                            stop_for_supplier()
                    status = result["status"]
                    # These fixed admission errors precede mailbox allocation
                    # and protocol traffic. They alone may wait for refill;
                    # an OTP/password/account failure is never replayed here.
                    admission_wait = result["error_code"] in {
                        "rust_registration_mailbox_unavailable", "rust_registration_mailbox_busy",
                        "mailbox_pool_exhausted", "fixed_mailbox_unavailable",
                    }
                    if (not was_cancelled and not fixed_email and status == "failed" and admission_wait
                            and callable(mailbox_wait_check) and mailbox_wait_check()):
                        emit(index, "queued", email="", step="等待邮箱线程补充库存")
                        if mailbox_wakeup is None:
                            await asyncio.sleep(0.5)
                        else:
                            try:
                                await asyncio.wait_for(mailbox_wakeup.wait(), 0.5)
                            except asyncio.TimeoutError:
                                pass
                            mailbox_wakeup.clear()
                            await asyncio.sleep(0.05)
                        continue
                    steps = {"success": "账号注册已完成并保存", "pending": "账号检查点已保存，等待补全或核实",
                             "failed": "Rust 注册未完成", "cancelled": "注册已停止，检查点与邮箱状态已保存"}
                    fields = {"email": result["email"], "step": steps[status], "route_type": result["route_type"],
                              "error": result["error_code"], "retryable": result["retryable"]}
                    if result["traffic_bytes"] is not None:
                        fields["registration_metrics"] = {"complete": True, "scope": "protocol_http_body",
                            "total_bytes": result["traffic_bytes"], "elapsed_seconds": result["elapsed_seconds"]}
                    emit(index, status, **fields)
                    if was_cancelled:
                        raise asyncio.CancelledError()
                    return result if status == "success" else None
        except JobCancelled:
            emit(index, "cancelled", email=fixed_email, step="注册已停止，尚未领取邮箱")
            return None
        except RustRegistrationError as error:
            if error.code == "pickup_service_unavailable":
                stop_for_supplier()
            emit(index, "failed", email=fixed_email, step="Rust 注册未完成", error=error.code)
            return None

    tasks = [asyncio.create_task(worker(index)) for index in range(1, count + 1)]
    try:
        results = await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            if not task.done():
                task.cancel()
        # Worker cancellation sends SIGINT and waits for the child. Releasing
        # this batch early would discard a still-running account transaction.
        pending = asyncio.gather(*tasks, return_exceptions=True)
        while not pending.done():
            try:
                await asyncio.shield(pending)
            except asyncio.CancelledError:
                continue
        raise
    if supplier_failure.is_set():
        # Every child and task event is settled. This distinct prefix prevents
        # app.run_batch from replaying an already-partly-successful batch via
        # its legacy pre-registration pickup outage retry path.
        raise RustRegistrationError("rust_registration_supplier_unavailable")
    return [result for result in results if result is not None]
