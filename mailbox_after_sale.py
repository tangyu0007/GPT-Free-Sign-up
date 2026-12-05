"""Persistent, rate-limit-friendly mailbox after-sale worker."""
from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from pathlib import Path
from typing import Callable


TERMINAL_RESULT_KINDS = {
    "not_found",
    "not_replaceable",
    "not_replaced",
    "untracked",
    "unsupported",
}
RETRYABLE_ERROR_KINDS = {
    "busy",
    "deferred",
    "pending",
    "rate_limited",
    "service",
    "storage",
}


class MailboxAfterSaleWorker:
    """Persist mailbox candidates and inspect them through one supplier lane."""

    def __init__(
        self,
        path: Path,
        runner: Callable,
        *,
        log: Callable = lambda _text, _level=None: None,
        clock: Callable = time.time,
    ) -> None:
        self.path = Path(path)
        self.runner = runner
        self.log = log
        self.clock = clock
        self.lock = threading.RLock()
        self.halt = threading.Event()
        self.wake = threading.Event()
        self.persist_wake = threading.Event()
        self.thread: threading.Thread | None = None
        self.persist_thread: threading.Thread | None = None
        self.active_email = ""
        self.last_message = ""
        self.storage_error = ""
        self._value: dict | None = None
        self._items_by_email: dict[str, dict] | None = None
        self._dirty = False

    def _report_storage_error(self, error: BaseException) -> None:
        message = f"售后换新队列无法安全读写：{type(error).__name__}: {error}"[:300]
        changed = message != self.storage_error
        self.storage_error = message
        self.last_message = message
        if changed:
            self.log("[CDK换新] " + message, "error")

    def _read_unlocked(self) -> dict:
        if self._value is not None:
            return self._value
        try:
            raw = self.path.read_bytes()
        except FileNotFoundError:
            self._value = {"version": 1, "items": []}
            self._items_by_email = {}
            return self._value
        if raw.startswith(b"SQLite format 3\x00"):
            raise RuntimeError(
                "拒绝把 SQLite 数据库作为邮箱售后 JSON 队列读取；原文件未改名或覆盖"
            )
        try:
            value = json.loads(raw.decode("utf-8"))
        except (UnicodeError, ValueError) as error:
            quarantine = self.path.with_name(
                f"{self.path.name}.corrupt-{time.time_ns()}"
            )
            os.replace(self.path, quarantine)
            self._value = {"version": 1, "items": []}
            self._items_by_email = {}
            self._dirty = True
            self.last_message = (
                f"售后队列格式损坏，原文件已保留为 {quarantine.name}，"
                "请人工核对后重新入队"
            )
            self.log("[CDK换新] " + self.last_message, "error")
            return self._value
        if not isinstance(value, dict) or not isinstance(value.get("items"), list):
            quarantine = self.path.with_name(
                f"{self.path.name}.corrupt-{time.time_ns()}"
            )
            os.replace(self.path, quarantine)
            self._value = {"version": 1, "items": []}
            self._items_by_email = {}
            self._dirty = True
            self.last_message = (
                f"售后队列结构异常，原文件已保留为 {quarantine.name}，"
                "请人工核对后重新入队"
            )
            self.log("[CDK换新] " + self.last_message, "error")
            return self._value

        def number(raw_value, default, *, integer=False):
            try:
                return int(raw_value) if integer else float(raw_value)
            except (TypeError, ValueError, OverflowError):
                return default

        items = []
        seen = set()
        normalized = value.get("version") != 1
        for raw in value["items"]:
            if not isinstance(raw, dict):
                normalized = True
                continue
            email = str(raw.get("email") or "").strip().lower()
            if not email or "@" not in email or email in seen:
                normalized = True
                continue
            seen.add(email)
            item = {
                "email": email,
                "group_id": str(raw.get("group_id") or ""),
                "reason": str(raw.get("reason") or "")[:300],
                "created_at": number(raw.get("created_at"), self.clock()),
                "updated_at": number(raw.get("updated_at"), self.clock()),
                "attempts": max(0, number(raw.get("attempts"), 0, integer=True)),
                "retry_at": max(0.0, number(raw.get("retry_at"), 0.0)),
                "last_error": str(raw.get("last_error") or "")[:300],
            }
            items.append(item)
            normalized = normalized or item != raw
        self._value = {"version": 1, "items": items}
        self._items_by_email = {item["email"]: item for item in items}
        self._dirty = normalized
        return self._value

    def _write_unlocked(self, value: dict) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix="." + self.path.name, dir=str(self.path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(value, stream, ensure_ascii=False, separators=(",", ":"))
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
                os.chmod(temporary, 0o600)
            os.replace(temporary, self.path)
            self._value = value
            self._items_by_email = {
                item["email"]: item for item in value.get("items", [])
            }
            self._dirty = False
            self.storage_error = ""
        finally:
            Path(temporary).unlink(missing_ok=True)

    def enqueue(self, email: str, group_id: str = "", reason: str = "") -> bool:
        target = str(email or "").strip().lower()
        if not target or "@" not in target:
            return False
        stamp = self.clock()
        added = False
        with self.lock:
            try:
                value = self._read_unlocked()
            except (OSError, RuntimeError) as error:
                self._report_storage_error(error)
                return False
            item = (self._items_by_email or {}).get(target)
            if item is None:
                item = {
                    "email": target,
                    "group_id": str(group_id or ""),
                    "reason": str(reason or "")[:300],
                    "created_at": stamp,
                    "updated_at": stamp,
                    "attempts": 0,
                    "retry_at": 0.0,
                    "last_error": "",
                }
                value["items"].append(item)
                if self._items_by_email is None:
                    self._items_by_email = {}
                self._items_by_email[target] = item
                added = True
                self._dirty = True
            # A duplicate progress event must stay O(1).  The original reason
            # is already sufficient for the supplier's authoritative scan.
            if added and not (
                self.persist_thread and self.persist_thread.is_alive()
            ):
                try:
                    self._write_unlocked(value)
                except (OSError, RuntimeError) as error:
                    self._report_storage_error(error)
                    return False
        if added:
            self.wake.set()
            self.persist_wake.set()
        return added

    def _remove(self, email: str) -> None:
        with self.lock:
            try:
                value = self._read_unlocked()
                value["items"] = [row for row in value["items"] if row["email"] != email]
                if self._items_by_email is not None:
                    self._items_by_email.pop(email, None)
                self._dirty = True
                self._write_unlocked(value)
            except (OSError, RuntimeError) as error:
                self._report_storage_error(error)

    def _defer(self, email: str, message: str, delay: float) -> None:
        with self.lock:
            try:
                value = self._read_unlocked()
                item = (self._items_by_email or {}).get(email)
                if item is None:
                    return
                item["attempts"] = int(item.get("attempts") or 0) + 1
                item["last_error"] = str(message or "")[:300]
                item["updated_at"] = self.clock()
                item["retry_at"] = self.clock() + max(1.0, float(delay or 0))
                self._dirty = True
                self._write_unlocked(value)
            except (OSError, RuntimeError) as error:
                self._report_storage_error(error)

    def _next(self) -> tuple[dict | None, float]:
        with self.lock:
            items = [dict(row) for row in self._read_unlocked()["items"]]
        if not items:
            return None, 5.0
        now = self.clock()
        due = [row for row in items if float(row.get("retry_at") or 0) <= now]
        if due:
            due.sort(key=lambda row: (float(row.get("retry_at") or 0), float(row.get("created_at") or 0)))
            return dict(due[0]), 0.0
        retry_at = min(float(row.get("retry_at") or 0) for row in items)
        return None, max(0.1, min(30.0, retry_at - now))

    def snapshot(self) -> dict:
        with self.lock:
            try:
                items = self._read_unlocked()["items"]
            except (OSError, RuntimeError) as error:
                self._report_storage_error(error)
                items = []
            now = self.clock()
            retry_values = [float(row.get("retry_at") or 0) for row in items if float(row.get("retry_at") or 0) > now]
            return {
                "running": bool(self.thread and self.thread.is_alive()),
                "active": bool(self.active_email),
                "active_email": self.active_email,
                "pending": len(items),
                "due": sum(float(row.get("retry_at") or 0) <= now for row in items),
                "next_retry_at": min(retry_values) if retry_values else None,
                "last_message": self.last_message,
                "storage_error": self.storage_error,
            }

    def _run(self) -> None:
        while not self.halt.is_set():
            try:
                item, delay = self._next()
            except (OSError, RuntimeError) as error:
                with self.lock:
                    self._report_storage_error(error)
                self.wake.wait(timeout=30.0)
                self.wake.clear()
                continue
            if item is None:
                self.wake.wait(timeout=delay)
                self.wake.clear()
                continue
            email = item["email"]
            with self.lock:
                self.active_email = email
            try:
                result = self.runner(
                    email,
                    str(item.get("group_id") or ""),
                    stop_check=self.halt.is_set,
                )
                kind = str((result or {}).get("kind") or "") if isinstance(result, dict) else ""
                if isinstance(result, dict) and result.get("ok"):
                    self._remove(email)
                    self.last_message = f"{email} 已完成售后换新"
                    self.log("[CDK换新] " + self.last_message, "success")
                elif kind in TERMINAL_RESULT_KINDS:
                    self._remove(email)
                    message = str((result or {}).get("message") or "取号站未判定为可换新")[:300]
                    self.last_message = f"{email} 已核对：{message}"
                    self.log("[CDK换新] " + self.last_message, "warning")
                else:
                    attempts = int(item.get("attempts") or 0) + 1
                    requested = 0.0
                    if isinstance(result, dict):
                        try:
                            requested = max(0.0, float(result.get("retry_after") or 0))
                        except (TypeError, ValueError):
                            requested = 0.0
                    delay = max(
                        requested,
                        min(300.0, 10.0 * (2 ** min(5, attempts - 1))),
                    )
                    message = str((result or {}).get("message") or "换新结果尚未确认")[:300]
                    self._defer(email, message, delay)
                    self.last_message = f"{email} 暂未完成，{delay:g}秒后重试"
            except Exception as error:  # noqa: BLE001
                if self.halt.is_set() and str(getattr(error, "kind", "")) == "stopped":
                    break
                attempts = int(item.get("attempts") or 0) + 1
                try:
                    requested = max(0.0, float(getattr(error, "retry_after", 0) or 0))
                except (TypeError, ValueError):
                    requested = 0.0
                delay = max(requested, min(300.0, 10.0 * (2 ** min(5, attempts - 1))))
                kind = str(getattr(error, "kind", "pending") or "pending")
                if kind not in RETRYABLE_ERROR_KINDS:
                    delay = max(delay, 300.0)
                self._defer(email, str(error), delay)
                self.last_message = f"{email} 换新暂时受阻，{delay:g}秒后重试"
                self.log("[CDK换新] " + self.last_message, "warning")
            finally:
                with self.lock:
                    self.active_email = ""

    def _persist(self) -> None:
        """Debounce queue writes without waiting for a slow supplier call."""
        while not self.halt.is_set():
            self.persist_wake.wait(timeout=1.0)
            self.persist_wake.clear()
            if self.halt.wait(0.02):
                break
            with self.lock:
                if self._dirty:
                    try:
                        self._write_unlocked(self._read_unlocked())
                    except (OSError, RuntimeError) as error:
                        self._report_storage_error(error)
        with self.lock:
            if self._dirty:
                try:
                    self._write_unlocked(self._read_unlocked())
                except (OSError, RuntimeError) as error:
                    self._report_storage_error(error)

    def start(self) -> None:
        with self.lock:
            if self.thread and self.thread.is_alive():
                return
            self.halt.clear()
            self.persist_thread = threading.Thread(
                target=self._persist,
                name="mailbox-after-sale-persist",
                daemon=True,
            )
            self.thread = threading.Thread(
                target=self._run,
                name="mailbox-after-sale",
                daemon=True,
            )
            self.persist_thread.start()
            self.thread.start()

    def request_stop(self) -> None:
        """Wake both workers so shutdown joins share one application deadline."""
        self.halt.set()
        self.wake.set()
        self.persist_wake.set()

    def stop(self, timeout: float = 15.0) -> None:
        self.request_stop()
        deadline = time.monotonic() + max(0.0, float(timeout))
        thread = self.thread
        if thread:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        persist_thread = self.persist_thread
        if persist_thread:
            persist_thread.join(timeout=max(0.0, deadline - time.monotonic()))
        with self.lock:
            if self._dirty:
                try:
                    self._write_unlocked(self._read_unlocked())
                except (OSError, RuntimeError) as error:
                    self._report_storage_error(error)
