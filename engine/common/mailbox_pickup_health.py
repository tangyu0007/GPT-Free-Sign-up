"""Persistent, credential-bound quarantine for pickup slots, separate from accounts."""
from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any, Iterable

from config import ROOT

PICKUP_HEALTH_FILE = ROOT / "data" / "mailbox_pickup_health.json"
QUARANTINE_STATUSES = frozenset({"timeout", "unavailable"})
HEALTH_STATUSES = QUARANTINE_STATUSES | {"pending_live_test", "skipped", "received"}
REASONS = {
    "code_wait_timeout": "实际等待邮箱验证码超时，已记录并暂停使用",
    "registration_log_received": "现有注册日志明确记录收到新验证码",
    "registration_log_timeout": "最近一次实际接码超时，已移入接码超时邮箱",
    "delivery_test_received": "已收到本次真实收信测试邮件",
    "new_mail_received": "直连复查确认收到隔离后的新邮件",
    "delivery_test_not_received": "发件服务已接受邮件，本次测试未在等待时限内取到，已暂时隔离",
    "prior_code_timeout": "此前实际等待验证码超时，已移入接码超时",
    "prior_timeout_pending_live_test": "取件链接可访问；此前接码超时仍待实测确认，可手动移回可用",
    "pickup_unauthorized": "取件链接无权限或凭据已失效",
    "pickup_not_found": "取件链接不存在或已经失效",
    "pickup_invalid_url": "取件地址格式无效",
    "pickup_connection_timeout": "取件链接连续连接超时",
    "pickup_connection_failed": "取件链接连续无法连接",
    "pickup_ownership_mismatch": "取件链接的邮箱归属与配置不一致",
    "pickup_rate_limited": "取件服务限流，保留待实测",
    "pickup_service_error": "取件服务暂时异常，保留待实测",
    "pickup_response_error": "取件响应暂不能解析，保留待实测",
    "pickup_pending_live_test": "取件链接可访问；是否能收到新邮件仍待实测",
    "pickup_manual_restore": "已手动移回可用；是否能收到新邮件仍待实测",
    "pickup_unsupported": "此邮箱需要单独实测收信，暂不自动隔离",
    "pickup_busy": "邮箱正在验证，已跳过本次检查",
    "pickup_cancelled": "检查已停止，未改动邮箱状态",
    "pickup_internal_error": "本次检查未完成，未改动邮箱状态",
}
_LOCK = RLock()
_CACHE: dict[str, tuple[tuple[int, int, int], dict[str, dict[str, Any]]]] = {}


class MailboxCodeTimeoutSuspended(RuntimeError):
    """A previously recorded timeout requires an explicit restore before reuse."""


def is_mailbox_code_timeout(error: Any) -> bool:
    text = str(error or "").strip().lower()
    if any(marker in text for marker in ("stop requested", "cancellederror", "已取消", "用户停止")) or re.match(r"^(?:cancelled|canceled|已停止|任务已停止)", text):
        return False
    return bool(re.search(r"等待[^\r\n]{0,48}验证码\s*超时", text)) or any(
        marker in text for marker in ("接口未返回新验证码", "验证码获取超时", "获取验证码超时", "verification_code_timeout", "otp_timeout")
    )


def pickup_health_record_code_timeout(email: str, provider_type: str, provider_ref: str,
                                      credential: str, error: Any, *, path: Path | None = None) -> bool:
    if not is_mailbox_code_timeout(error) or not str(provider_ref or "").strip() or not str(credential or "").strip() or not pickup_health_key(email, provider_type, provider_ref):
        return False
    target = Path(path) if path is not None else PICKUP_HEALTH_FILE
    previous = pickup_health_for(email, provider_type, provider_ref, snapshot=pickup_health_snapshot(path=target), credential=credential)
    if previous.get("status") == "timeout" and previous.get("reason_code") == "code_wait_timeout":
        return False
    return bool(pickup_health_update([{
        "email": email, "provider_type": provider_type, "provider_ref": provider_ref,
        "credential_digest": hashlib.sha256(str(credential or "").strip().encode()).hexdigest(),
        "status": "timeout", "reason_code": "code_wait_timeout", "checked_at": _now(),
    }], path=target))


def pickup_health_code_timeout_suspended(email: str, provider_type: str, provider_ref: str,
                                         credential: str, *, path: Path | None = None) -> bool:
    health = pickup_health_for(email, provider_type, provider_ref,
        snapshot=pickup_health_snapshot(path=Path(path) if path is not None else PICKUP_HEALTH_FILE), credential=credential)
    return health.get("status") == "timeout" and health.get("reason_code") == "code_wait_timeout"


def pickup_health_confirm_delivery(
    email: str, provider_type: str, provider_ref: str, credential: str, received_at: str,
    *, path: Path | None = None,
) -> bool:
    """Clear only a timeout older than the verified delivery, under the state lock."""
    key = pickup_health_key(email, provider_type, provider_ref)
    stamp = _timestamp(received_at)
    checked = _now()
    secret = str(credential or "").strip()
    if not key or not secret or not stamp or _epoch(stamp) > _epoch(checked):
        return False
    digest = hashlib.sha256(secret.encode("utf-8")).hexdigest()
    with _edit(Path(path) if path is not None else PICKUP_HEALTH_FILE) as rows:
        old = rows.get(key) or {}
        if old.get("status") != "timeout" or old.get("credential_digest") != digest:
            return False
        if _epoch(stamp) <= _epoch(old["checked_at"]):
            return False
        rows[key] = _clean({
            **old, "status": "received", "reason_code": "new_mail_received",
            "checked_at": checked, "history_ignore_before": checked,
        })
    return True


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _timestamp(value: Any, default: str = "") -> str:
    if not isinstance(value, str) or not value:
        return default
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    except (ValueError, OverflowError):
        return default


def _epoch(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def _provider(value: str) -> str:
    value = str(value or "icloud_api").strip().lower()
    return {"icloud": "icloud_api", "apple": "icloud_api", "outlook": "outlook_token"}.get(value, value)


def pickup_health_key(email: str, provider_type: str = "icloud_api", provider_ref: str = "") -> str:
    address = str(email or "").strip().lower()
    if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", address):
        return ""
    return f"{_provider(provider_type)}:{str(provider_ref or '').strip()}:{address}"


def _stamp(path: Path) -> tuple[int, int, int]:
    try:
        value = path.stat()
        return value.st_ino, value.st_mtime_ns, value.st_size
    except FileNotFoundError:
        return 0, 0, 0


def _read(path: Path) -> dict[str, dict[str, Any]]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        rows = payload.get("items") if isinstance(payload, dict) else None
        if not isinstance(rows, dict):
            raise ValueError()
        result = {}
        for row in rows.values():
            if not isinstance(row, dict):
                raise ValueError()
            clean = _clean(row)
            if clean:
                result[pickup_health_key(clean["email"], clean["provider_type"], clean["provider_ref"])] = clean
        return result
    except (OSError, ValueError, TypeError):
        raise ValueError("邮箱接码检查记录无法读取，请恢复备份后重试") from None


def _cached(path: Path) -> dict[str, dict[str, Any]]:
    key = str(path.absolute())
    stamp = _stamp(path)
    cached = _CACHE.get(key)
    if cached is None or cached[0] != stamp:
        rows = _read(path)
        _CACHE[key] = stamp, rows
        return rows
    return cached[1]


def _clean(row: dict[str, Any]) -> dict[str, Any]:
    email = str(row.get("email") or "").strip().lower()
    provider = _provider(str(row.get("provider_type") or "icloud_api"))
    provider_ref = str(row.get("provider_ref") or "").strip()
    status = str(row.get("status") or "")
    if not pickup_health_key(email, provider, provider_ref) or status not in HEALTH_STATUSES:
        return {}
    reason_code = str(row.get("reason_code") or "")
    if reason_code not in REASONS:
        reason_code = {"timeout": "prior_code_timeout", "unavailable": "pickup_unauthorized",
                       "skipped": "pickup_internal_error"}.get(status, "pickup_pending_live_test")
    credential = str(row.get("credential") or row.get("api_key") or "").strip()
    digest = str(row.get("credential_digest") or "")
    if credential:
        digest = hashlib.sha256(credential.encode("utf-8")).hexdigest()
    if not re.fullmatch(r"[a-fA-F0-9]{64}", digest):
        return {}
    checked_at = _timestamp(row.get("checked_at"), _now())
    result = {"email": email, "provider_type": provider, "provider_ref": provider_ref,
              "status": status, "reason_code": reason_code, "reason": REASONS[reason_code],
              "checked_at": checked_at, "credential_digest": digest.lower()}
    for field in ("manual_restored_at", "history_ignore_before"):
        if stamp := _timestamp(row.get(field)):
            result[field] = stamp
    if reason_code == "pickup_manual_restore" and "manual_restored_at" not in result:
        result["manual_restored_at"] = checked_at
    return result


def pickup_health_snapshot(*, path: Path | None = None) -> dict[str, dict[str, Any]]:
    with _LOCK:
        return copy.deepcopy(_cached(Path(path) if path is not None else PICKUP_HEALTH_FILE))


def pickup_health_for(email: str, provider_type: str = "icloud_api", provider_ref: str = "", *,
                      snapshot: dict[str, dict[str, Any]] | None = None, credential: str = "") -> dict[str, Any]:
    key = pickup_health_key(email, provider_type, provider_ref)
    with _LOCK:
        rows = snapshot if snapshot is not None else _cached(PICKUP_HEALTH_FILE)
        row = rows.get(key) or {}
        if credential and row.get("credential_digest") != hashlib.sha256(str(credential).strip().encode("utf-8")).hexdigest():
            return {}
        return dict(row)


def pickup_health_quarantined(email: str, provider_type: str = "icloud_api", provider_ref: str = "", *,
                              snapshot: dict[str, dict[str, Any]] | None = None, credential: str = "") -> bool:
    return pickup_health_for(email, provider_type, provider_ref, snapshot=snapshot, credential=credential).get("status") in QUARANTINE_STATUSES


def _write(path: Path, rows: dict[str, dict[str, Any]]) -> None:
    try:
        prior_owner = path.stat()
    except FileNotFoundError:
        prior_owner = None
    descriptor, temporary = tempfile.mkstemp(prefix="." + path.name + ".", dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump({"version": 1, "items": rows}, handle, ensure_ascii=False, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.chmod(temporary, 0o600)
        except OSError:
            pass
        if prior_owner is not None and os.name != "nt":
            temporary_owner = os.stat(temporary)
            if (temporary_owner.st_uid, temporary_owner.st_gid) != (
                prior_owner.st_uid, prior_owner.st_gid,
            ):
                os.chown(temporary, prior_owner.st_uid, prior_owner.st_gid)
        os.replace(temporary, path)
        _CACHE.pop(str(path.absolute()), None)
    finally:
        Path(temporary).unlink(missing_ok=True)


@contextmanager
def _edit(path: Path):
    with _LOCK:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_suffix(path.suffix + ".lock").open("a+b") as lock:
            if os.name == "nt":
                import msvcrt
                lock.seek(0, os.SEEK_END)
                if lock.tell() == 0:
                    lock.write(b"\0")
                    lock.flush()
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                rows = _read(path)
                before = copy.deepcopy(rows)
                yield rows
                if rows != before:
                    _write(path, rows)
            finally:
                if os.name == "nt":
                    lock.seek(0)
                    msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def pickup_health_update(entries: Iterable[dict[str, Any]], *, path: Path | None = None) -> int:
    prepared = [clean for entry in entries if isinstance(entry, dict) and (clean := _clean(entry))]
    changed = 0
    if not prepared:
        return 0
    with _edit(Path(path) if path is not None else PICKUP_HEALTH_FILE) as rows:
        for row in prepared:
            key = pickup_health_key(row["email"], row["provider_type"], row["provider_ref"])
            old = rows.get(key) or {}
            if old.get("credential_digest") == row["credential_digest"]:
                # An actual exhausted OTP wait stays suspended until the user
                # explicitly restores it. Link probes and old trace summaries
                # cannot silently reactivate it or weaken the suspension.
                if old.get("status") == "timeout" and old.get("reason_code") == "code_wait_timeout" and row.get("reason_code") not in {"code_wait_timeout", "pickup_manual_restore"}:
                    continue
                # An endpoint-only probe cannot replace successful delivery
                # evidence. A later genuine timeout still supersedes it.
                if old.get("status") == "received" and row.get("status") == "pending_live_test" and row.get("reason_code") != "pickup_manual_restore":
                    continue
                # A later endpoint-only check must not forget the user's
                # acknowledgement or reimport old-credential failure history.
                for field in ("manual_restored_at", "history_ignore_before"):
                    previous = _timestamp(old.get(field))
                    current = _timestamp(row.get(field))
                    if previous and (not current or _epoch(previous) > _epoch(current)):
                        row[field] = previous
            if rows.get(key) != row:
                rows[key] = row
                changed += 1
    return changed


def pickup_health_restore(items: Iterable[dict[str, Any] | str], *, path: Path | None = None) -> int:
    exact = set()
    wildcard = set()
    for value in items:
        row = {"email": value} if isinstance(value, str) else value
        if not isinstance(row, dict):
            continue
        email = str(row.get("email") or "").strip().lower()
        provider = _provider(str(row.get("provider_type") or "icloud_api"))
        if pickup_health_key(email, provider):
            if "provider_ref" in row:
                exact.add((email, provider, str(row.get("provider_ref") or "").strip()))
            else:
                wildcard.add((email, provider))
    changed = 0
    if not exact and not wildcard:
        return 0
    with _edit(Path(path) if path is not None else PICKUP_HEALTH_FILE) as rows:
        for key, row in list(rows.items()):
            if (row["email"], row["provider_type"]) in wildcard or (row["email"], row["provider_type"], row["provider_ref"]) in exact:
                del rows[key]
                changed += 1
    return changed
