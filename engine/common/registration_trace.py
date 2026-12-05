from __future__ import annotations

"""Per-account registration trace files.

Each task gets one append-only JSONL file.  Traces contain timings, stage
events, sanitized fingerprint metadata and proxy summaries, never credentials.
"""

import json
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from config import ROOT
from proxy_util import proxy_brief

TRACE_DIR = ROOT / "data" / "registration_logs"
# Trace files belong to independent account tasks.  A single global lock
# serializes every disk append across all registration workers.  A bounded
# set of locks keeps writes to one file ordered without retaining one lock
# forever for every account created in a long-running process.
_TRACE_LOCKS = tuple(threading.RLock() for _ in range(256))


def _trace_lock(path: Path) -> threading.RLock:
    return _TRACE_LOCKS[hash(path.absolute()) % len(_TRACE_LOCKS)]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _safe(value: Any, limit: int = 800) -> Any:
    if isinstance(value, (str, int, float, bool)) or value is None:
        text = str(value) if isinstance(value, str) else value
        return text[:limit] if isinstance(text, str) else text
    if isinstance(value, dict):
        return {str(k): _safe(v, limit) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_safe(v, limit) for v in value[:50]]
    return str(value)[:limit]


def _redact(text: Any) -> str:
    value = str(text or "")
    value = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~-]+", r"\1***", value)
    value = re.sub(r"(?i)(password|passwd|token|secret|totp|access_token|refresh_token)\s*[:=]\s*[^\s,;]+", r"\1=***", value)
    value = re.sub(r"(?i)([?&](?:access_token|refresh_token|token|code|secret|password)=)[^&\s]+", r"\1***", value)
    value = re.sub(r"(?i)(https?://)([^:/\s@]+):([^@/\s]+)@", r"\1***:***@", value)
    return value[:1200]


def _fingerprint_snapshot(fp: dict[str, Any] | None, device_id: str = "") -> dict[str, Any]:
    fp = fp if isinstance(fp, dict) else {}
    return {
        "impersonate": fp.get("impersonate"),
        "major": fp.get("major"),
        "full_version": fp.get("full_version"),
        "platform": "Windows",
        "platform_version": fp.get("platform_version"),
        "locale": fp.get("locale"),
        "accept_language": fp.get("accept_language"),
        "screen": fp.get("screen"),
        "hardware_concurrency": fp.get("hardware_concurrency"),
        "device_memory": fp.get("device_memory"),
        "timezone": fp.get("timezone"),
        "timezone_offset_min": fp.get("timezone_offset_min"),
        "webgl_vendor": fp.get("webgl_vendor"),
        "webgl_renderer": fp.get("webgl_renderer"),
        "profile_id": fp.get("profile_id"),
        "sentinel_sid": fp.get("sentinel_sid"),
        "device_id": device_id,
        "user_agent": fp.get("user_agent"),
        "sec_ch_ua": fp.get("sec_ch_ua"),
    }


def _trace_path(value: Any) -> Path | None:
    text = str(value or "").strip()
    if not text:
        return None
    path = Path(text)
    if not path.is_absolute():
        path = ROOT / path
    try:
        resolved = path.resolve()
        trace_root = TRACE_DIR.resolve()
        if trace_root not in resolved.parents and resolved != trace_root:
            return None
        return resolved
    except Exception:
        return None


def append_trace_file(trace_file: Any, payload: dict[str, Any]) -> bool:
    """Append a sanitized event to an existing registration trace JSONL file."""
    path = _trace_path(trace_file)
    if path is None:
        return False
    event = {str(k): _safe(v) for k, v in dict(payload or {}).items()}
    if "at" not in event:
        event["at"] = _now()
    for key in ("error", "step", "message", "reason", "proxy"):
        if key in event:
            event[key] = _redact(event[key])
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with _trace_lock(path):
            with path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
        return True
    except Exception:
        return False


class RegistrationTrace:
    def __init__(self, index: int, *, proxy: str = "", provider: str = "", fixed_email: str = "") -> None:
        self.index = int(index)
        self.started_epoch = time.time()
        self.trace_id = uuid.uuid4().hex
        TRACE_DIR.mkdir(parents=True, exist_ok=True)
        self.path = TRACE_DIR / f"task-{self.index:04d}-{self.trace_id[:12]}.jsonl"
        self.email = str(fixed_email or "").strip()
        self._write({
            "type": "trace_started",
            "trace_id": self.trace_id,
            "task_index": self.index,
            "started_at": _now(),
            "provider": str(provider or ""),
            "proxy": proxy_brief(proxy) if proxy else "direct",
            "email": self.email,
        })

    def _write(self, payload: dict[str, Any]) -> None:
        payload = {k: _safe(v) for k, v in payload.items()}
        with _trace_lock(self.path):
            with self.path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")

    def identity(self, fingerprint: dict[str, Any] | None, *, device_id: str = "") -> None:
        self._write({"type": "fingerprint", "at": _now(), "fingerprint": _fingerprint_snapshot(fingerprint, device_id)})

    def device_sync(self, *, initial_device_id: str = "", final_device_id: str = "") -> None:
        initial = str(initial_device_id or "").strip()
        final = str(final_device_id or "").strip()
        self._write(
            {
                "type": "device_sync",
                "at": _now(),
                "elapsed_sec": round(max(0.0, time.time() - self.started_epoch), 3),
                "initial_device_id": initial,
                "final_device_id": final,
                "device_id_changed": bool(initial and final and initial != final),
            }
        )

    def event(self, status: str | None = None, **fields: Any) -> None:
        email = str(fields.get("email") or "").strip()
        if email:
            self.email = email
        clean = {}
        for key, value in fields.items():
            if key in {"error", "step", "message", "reason", "skip_reason", "proxy"}:
                clean[key] = _redact(value)
            elif key not in {"access_token", "refresh_token", "password", "totp_secret", "cookies", "session"}:
                clean[key] = _safe(value)
        self._write({
            "type": "event",
            "at": _now(),
            "elapsed_sec": round(max(0.0, time.time() - self.started_epoch), 3),
            "status": status or "",
            "email": self.email,
            **clean,
        })

    def log_line(self, text: Any, color: str = "") -> None:
        self._write({
            "type": "log",
            "at": _now(),
            "elapsed_sec": round(max(0.0, time.time() - self.started_epoch), 3),
            "color": str(color or ""),
            "email": self.email,
            "message": _redact(text),
        })

    def finish(self, status: str, *, email: str = "", error: Any = "", result: dict[str, Any] | None = None) -> None:
        if email:
            self.email = str(email).strip()
        summary = {
            "type": "trace_finished",
            "at": _now(),
            "elapsed_sec": round(max(0.0, time.time() - self.started_epoch), 3),
            "status": status,
            "email": self.email,
        }
        if error:
            summary["error"] = _redact(error)
        if isinstance(result, dict):
            summary["account_id"] = str(result.get("account_id") or "")[:80]
            summary["plan_type"] = str(result.get("plan_type") or "")
            summary["registration_state"] = str(result.get("registration_state") or "")
        self._write(summary)
