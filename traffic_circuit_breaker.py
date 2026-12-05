"""Durable proxy-quota circuit breaker for every network-producing workflow."""
from __future__ import annotations

import json
import os
import re
import tempfile
import threading
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable


_SOCKS_REJECTION_MARKERS = (
    "user was rejected by the socks5 server",
    "socks5 server (1 1)",
    "socks5 username/password authentication failed",
)
_ENDPOINT_RE = re.compile(
    r"(?:(?:socks5h?|https?)://)?(?:[^\s/@]+(?::[^\s/@]*)?@)?"
    r"(?P<host>[a-z0-9.-]+):(?P<port>\d{2,5})",
    re.IGNORECASE,
)


def is_proxy_quota_rejection(value: object) -> bool:
    """Match the provider's explicit authentication/quota rejection only."""
    text = str(value or "").strip().lower()
    return "curl: (97)" in text and any(marker in text for marker in _SOCKS_REJECTION_MARKERS)


def _safe_endpoint(value: object) -> str:
    """Return only host:port so proxy credentials can never enter breaker state."""
    matches = list(_ENDPOINT_RE.finditer(str(value or "")))
    if not matches:
        return "proxy-account"
    match = matches[-1]
    return f"{match.group('host').lower()}:{match.group('port')}"


class ProxyTrafficCircuitBreaker:
    """Trip after repeated explicit SOCKS rejections from the same account."""

    def __init__(
        self,
        path: Path,
        *,
        threshold: int = 5,
        window_seconds: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.path = Path(path)
        self.threshold = max(2, int(threshold))
        self.window_seconds = max(1.0, float(window_seconds))
        self.clock = clock
        self.lock = threading.RLock()
        self._events: dict[str, deque[float]] = defaultdict(deque)
        self._state = self._load()

    def _default(self) -> dict:
        return {
            "version": 1,
            "tripped": False,
            "reason": "",
            "endpoint": "",
            "source": "",
            "remaining_gb": None,
            "tripped_at": "",
            "rejection_count": 0,
        }

    def _load(self) -> dict:
        try:
            raw = self.path.read_bytes()
        except FileNotFoundError:
            return self._default()
        except OSError:
            return self._default()
        # This JSON state is deliberately isolated from every production DB.
        # Never rename, overwrite, or parse a SQLite file as JSON.
        if raw.startswith(b"SQLite format 3\x00"):
            state = self._default()
            state.update(
                tripped=True,
                reason="流量熔断状态文件路径误指向 SQLite；为保护数据已停止所有新任务",
                tripped_at=datetime.now(timezone.utc).isoformat(),
            )
            return state
        try:
            value = json.loads(raw.decode("utf-8-sig"))
        except (UnicodeError, ValueError):
            state = self._default()
            state.update(
                tripped=True,
                reason="流量熔断状态文件损坏；为避免继续耗费流量已停止所有新任务",
                tripped_at=datetime.now(timezone.utc).isoformat(),
            )
            return state
        if not isinstance(value, dict):
            return self._default()
        state = self._default()
        state.update({key: value.get(key, state[key]) for key in state})
        state["tripped"] = bool(state.get("tripped"))
        return state

    def _persist_unlocked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix="." + self.path.name, dir=str(self.path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(self._state, stream, ensure_ascii=False, separators=(",", ":"))
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            try:
                os.chmod(temporary, 0o600)
            except OSError:
                pass
            os.replace(temporary, self.path)
        finally:
            Path(temporary).unlink(missing_ok=True)

    def observe(self, value: object) -> bool:
        """Record a rejection and return true only for the first trip event."""
        if not is_proxy_quota_rejection(value):
            return False
        endpoint = _safe_endpoint(value)
        now = float(self.clock())
        with self.lock:
            if self._state.get("tripped"):
                return False
            events = self._events[endpoint]
            events.append(now)
            cutoff = now - self.window_seconds
            while events and events[0] < cutoff:
                events.popleft()
            if len(events) < self.threshold:
                return False
            return self._trip_unlocked(
                "代理线路连续被 SOCKS5 拒绝，疑似流量或余额耗尽；所有新任务已停止",
                endpoint=endpoint,
                source="socks5_rejection",
                rejection_count=len(events),
            )

    def _trip_unlocked(
        self,
        reason: str,
        *,
        endpoint: str = "",
        source: str = "",
        remaining_gb: float | None = None,
        rejection_count: int = 0,
    ) -> bool:
        if self._state.get("tripped"):
            return False
        self._state.update(
            tripped=True,
            reason=str(reason or "代理流量熔断已触发")[:400],
            endpoint=str(endpoint or "")[:160],
            source=str(source or "")[:80],
            remaining_gb=remaining_gb,
            tripped_at=datetime.now(timezone.utc).isoformat(),
            rejection_count=max(0, int(rejection_count or 0)),
        )
        self._persist_unlocked()
        return True

    def trip(
        self,
        reason: str,
        *,
        endpoint: str = "",
        source: str = "manual",
        remaining_gb: float | None = None,
    ) -> bool:
        """Trip from an authoritative external balance check."""
        with self.lock:
            return self._trip_unlocked(
                reason,
                endpoint=endpoint,
                source=source,
                remaining_gb=remaining_gb,
            )

    def reset(self) -> dict:
        with self.lock:
            self._events.clear()
            self._state = self._default()
            self._persist_unlocked()
            return self.snapshot()

    def snapshot(self) -> dict:
        with self.lock:
            return {
                **self._state,
                "threshold": self.threshold,
                "window_seconds": self.window_seconds,
            }

    def is_tripped(self) -> bool:
        with self.lock:
            return bool(self._state.get("tripped"))

    def require_available(self) -> None:
        state = self.snapshot()
        if state.get("tripped"):
            raise RuntimeError(str(state.get("reason") or "代理流量熔断已触发"))
