"""Persistent ownership of imported inboxes, separate from transient mail state."""
from __future__ import annotations

import copy
import json
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Any, Iterable

from config import ROOT
from mail.parsing import (
    base_mailbox_address,
    normalize_provider_type,
    parse_icloud_credentials,
    parse_outlook_credentials,
)

MAILBOX_GROUPS_FILE = ROOT / "data" / "mailbox_groups.json"
STATIC_PROVIDER_TYPES = frozenset({"icloud_api", "outlook_token"})
SCOPE_KEY = "_mailbox_group_scope"
_LOCK = RLock()


def _provider_type(raw: str) -> str:
    kind = normalize_provider_type(raw)
    return "outlook_token" if kind in {"outlook", "ms", "microsoft"} else kind


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def mailbox_group_key(provider_type: str, email: str) -> str:
    provider = _provider_type(provider_type)
    base = base_mailbox_address(email)
    return f"{provider}:{base}" if provider and "@" in base else ""


def _read(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        rows = payload.get("bindings") if isinstance(payload, dict) else None
        if not isinstance(rows, dict):
            raise ValueError("invalid bindings")
        result = {}
        for row in rows.values():
            if not isinstance(row, dict):
                raise ValueError("invalid binding")
            key = mailbox_group_key(str(row.get("provider_type") or ""), str(row.get("email") or ""))
            if not key or not str(row.get("group_id") or "").strip():
                raise ValueError("invalid ownership")
            result[key] = dict(row)
        return result
    except (OSError, ValueError, TypeError) as error:
        raise ValueError("邮箱分组文件无法读取，请恢复备份后重试") from error


def _write(path: Path, bindings: dict[str, dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump({"version": 1, "bindings": bindings}, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        Path(temporary).replace(path)
        try:
            path.chmod(0o600)
        except OSError:
            pass
    finally:
        Path(temporary).unlink(missing_ok=True)


@contextmanager
def _edit(path: Path):
    """Serialize writers in this process and across server worker processes."""
    with _LOCK:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.with_suffix(path.suffix + ".lock").open("a+b") as lock:
            if os.name == "nt":
                import msvcrt

                if lock.seek(0, os.SEEK_END) == 0:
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


def load_mailbox_groups(path: Path = MAILBOX_GROUPS_FILE) -> dict[str, dict[str, Any]]:
    with _LOCK:
        return copy.deepcopy(_read(Path(path)))


def _binding(provider: str, email: str, group: str, source: str, candidates=()) -> dict[str, Any]:
    now = _now()
    choices = sorted({str(value).strip() for value in candidates if str(value).strip()})
    return {
        "provider_type": _provider_type(provider),
        "email": base_mailbox_address(email),
        "group_id": group,
        "source": source,
        "group_conflict": len(choices) > 1,
        "candidate_group_ids": choices,
        "created_at": now,
        "updated_at": now,
    }


def assign_imported_mailbox_groups(
    provider_type: str,
    emails: Iterable[str],
    group_id: str,
    *,
    path: Path = MAILBOX_GROUPS_FILE,
) -> dict[str, int]:
    """Assign new inboxes only; updating credentials never silently moves a group."""
    group = str(group_id or "").strip()
    if not group:
        raise ValueError("请选择导入分组")
    provider = _provider_type(provider_type)
    addresses = {base_mailbox_address(email) for email in emails if "@" in str(email)}
    added = preserved = 0
    with _edit(Path(path)) as rows:
        for address in sorted(addresses):
            key = mailbox_group_key(provider, address)
            if not key:
                continue
            if key in rows:
                preserved += 1
            else:
                rows[key] = _binding(provider, address, group, "import")
                added += 1
        total = len(rows)
    return {"assigned": added, "preserved": preserved, "total": total}


def _configured_static(mail_config: dict[str, Any]):
    for provider in mail_config.get("providers") or []:
        if not isinstance(provider, dict):
            continue
        kind = _provider_type(str(provider.get("type") or ""))
        if kind not in STATIC_PROVIDER_TYPES:
            continue
        parser = parse_icloud_credentials if kind == "icloud_api" else parse_outlook_credentials
        text = str(provider.get("mailboxes") or provider.get("pool") or "")
        for item in parser(text):
            yield kind, base_mailbox_address(item["email"])


def reconcile_mailbox_groups(
    mail_config: dict[str, Any],
    accounts: Iterable[dict[str, Any]],
    default_group_id: str,
    *,
    path: Path = MAILBOX_GROUPS_FILE,
) -> dict[str, int]:
    """Backfill old inboxes without rewriting any account or existing ownership."""
    default = str(default_group_id or "").strip()
    if not default:
        raise ValueError("默认分组不存在")
    configured = set(_configured_static(mail_config))
    providers_by_address: dict[str, set[str]] = {}
    for provider, address in configured:
        providers_by_address.setdefault(address, set()).add(provider)
    candidates: dict[tuple[str, str], set[str]] = {}
    for account in accounts:
        if not isinstance(account, dict):
            continue
        base = base_mailbox_address(str(account.get("email") or ""))
        group = str(account.get("group_id") or "").strip()
        provider = _provider_type(str(account.get("provider_type") or ""))
        if not group:
            continue
        for kind in providers_by_address.get(base, set()):
            if not provider or provider == kind:
                candidates.setdefault((kind, base), set()).add(group)
    added = conflicts = 0
    with _edit(Path(path)) as rows:
        for provider, address in sorted(configured):
            key = mailbox_group_key(provider, address)
            if key in rows:
                continue
            choices = candidates.get((provider, address), set())
            group = next(iter(choices)) if len(choices) == 1 else default
            rows[key] = _binding(provider, address, group, "migration", choices)
            added += 1
            conflicts += int(len(choices) > 1)
        total = len(rows)
    return {"assigned": added, "conflicts": conflicts, "total": total}


def mailbox_group_fields(
    provider_type: str,
    email: str,
    *,
    bindings: dict[str, dict[str, Any]] | None = None,
    path: Path = MAILBOX_GROUPS_FILE,
) -> dict[str, Any]:
    rows = load_mailbox_groups(path) if bindings is None else bindings
    row = rows.get(mailbox_group_key(provider_type, email)) or {}
    return {
        "group_id": str(row.get("group_id") or ""),
        "group_conflict": bool(row.get("group_conflict")),
        "group_candidates": list(row.get("candidate_group_ids") or []),
    }


def reassign_mailbox_group(
    source_group_id: str,
    target_group_id: str,
    *,
    path: Path = MAILBOX_GROUPS_FILE,
) -> int:
    source = str(source_group_id or "").strip()
    target = str(target_group_id or "").strip()
    if not source or not target:
        raise ValueError("邮箱迁移分组不能为空")
    if source == target:
        return 0
    moved = 0
    with _edit(Path(path)) as rows:
        for row in rows.values():
            changed = False
            if row["group_id"] == source:
                row["group_id"] = target
                moved += 1
                changed = True
            choices = row.get("candidate_group_ids") or []
            if source in choices:
                row["candidate_group_ids"] = sorted({target if value == source else value for value in choices})
                row["group_conflict"] = len(row["candidate_group_ids"]) > 1
                changed = True
            if changed:
                row["updated_at"] = _now()
    return moved


def scope_mail_config(
    mail_config: dict[str, Any],
    group_id: str,
    *,
    bindings: dict[str, dict[str, Any]] | None = None,
    path: Path = MAILBOX_GROUPS_FILE,
) -> dict[str, Any]:
    """Create a job snapshot whose static inboxes belong to exactly one group.

    Keep provider positions unchanged because provider_ref uses list positions.
    Dynamic providers retain their existing creation/pool behavior.
    """
    group = str(group_id or "").strip()
    if not group:
        raise ValueError("请选择任务分组")
    rows = load_mailbox_groups(path) if bindings is None else bindings
    scoped = copy.deepcopy(mail_config)
    previous_scope = mail_config.get(SCOPE_KEY)
    if isinstance(previous_scope, dict) and str(previous_scope.get("group_id") or "") != group:
        raise ValueError("任务邮箱快照不能切换到其他分组，请重新读取邮箱配置")
    owners = dict(previous_scope.get("owners") or {}) if isinstance(previous_scope, dict) else {}
    for provider, address in _configured_static(mail_config):
        owners[mailbox_group_key(provider, address)] = str((rows.get(mailbox_group_key(provider, address)) or {}).get("group_id") or "")
    for provider in scoped.get("providers") or []:
        if not isinstance(provider, dict):
            continue
        kind = _provider_type(str(provider.get("type") or ""))
        if kind not in STATIC_PROVIDER_TYPES:
            continue
        parser = parse_icloud_credentials if kind == "icloud_api" else parse_outlook_credentials
        source = str(provider.get("mailboxes") or provider.get("pool") or "")
        kept = []
        for line in source.splitlines():
            parsed = parser(line)
            if parsed and owners.get(mailbox_group_key(kind, parsed[0]["email"])) == group:
                kept.append(line)
        provider["mailboxes"] = "\n".join(kept) + ("\n" if kept else "")
        if "pool" in provider:
            provider["pool"] = provider["mailboxes"]
    scoped[SCOPE_KEY] = {"group_id": group, "owners": owners}
    return scoped


def assert_mailbox_in_scope(
    mail_config: dict[str, Any], email: str, provider_type: str | None = None,
) -> set[str]:
    """Reject cross-group fixed addresses and return their static provider kinds."""
    scope = mail_config.get(SCOPE_KEY)
    if not isinstance(scope, dict) or not email:
        return set()
    group = str(scope.get("group_id") or "")
    owners = scope.get("owners") or {}
    wanted = _provider_type(str(provider_type or ""))
    matches = {kind for kind in STATIC_PROVIDER_TYPES if mailbox_group_key(kind, email) in owners}
    allowed = {kind for kind in matches if owners[mailbox_group_key(kind, email)] == group}
    if matches and not allowed:
        raise RuntimeError("mailbox_group_scope_mismatch: 指定邮箱不属于当前任务分组")
    if wanted in STATIC_PROVIDER_TYPES and not allowed:
        raise RuntimeError("mailbox_group_scope_mismatch: 指定邮箱不在当前分组邮箱池中")
    if wanted in STATIC_PROVIDER_TYPES:
        allowed.intersection_update({wanted})
        if not allowed:
            raise RuntimeError("mailbox_group_scope_mismatch: 指定邮箱不属于当前邮箱类型")
    if not matches and wanted in {"", "auto", "any", "all"}:
        dynamic = any(
            isinstance(entry, dict) and entry.get("enable", True)
            and _provider_type(str(entry.get("type") or "")) in {"domain_api", "maddy_webui", "fastmail_api"}
            for entry in mail_config.get("providers") or []
        )
        if not dynamic:
            raise RuntimeError("mailbox_group_scope_mismatch: 指定邮箱不在当前分组邮箱池中")
    return allowed
