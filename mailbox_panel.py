"""iCloud mailbox catalogue and previews for the lightweight panel."""
from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Any

_HISTORY_CACHE: tuple[float, str, dict] = (0, "", {})


def _issue_action_backups_enabled() -> bool:
    """Allow production operators to disable persistent mailbox rollback copies.

    In-memory rollback during the active mutation is retained either way; this
    flag only controls the post-success JSON snapshot directory.
    """
    return str(os.getenv("MAILBOX_ISSUE_BACKUPS_ENABLED", "1")).strip().lower() not in {
        "0", "false", "no", "off",
    }


class MailboxRetryNoLongerPending(RuntimeError):
    """A queued issue changed before the background worker reserved it."""


def registration_history(directory: Path) -> dict[str, dict[str, Any]]:
    global _HISTORY_CACHE
    stamp, location, cached = _HISTORY_CACHE
    if location == str(directory) and time.monotonic() - stamp < 5:
        return cached
    result: dict[str, dict[str, Any]] = {}
    files = sorted(directory.glob("*.jsonl"), key=lambda p: p.stat().st_mtime, reverse=True)[:1000]
    for path in files:
        try:
            if path.is_symlink() or path.stat().st_size > 1_000_000:
                continue
            rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        except (OSError, ValueError):
            continue
        terminal = next((row for row in reversed(rows) if row.get("type") == "trace_finished"), {})
        email = str(terminal.get("email") or next((row.get("email") for row in rows if row.get("email")), "")).lower()
        if not email:
            continue
        messages = [str(row.get("message") or "") for row in rows if row.get("type") == "log"]
        session = any("ChatGPT 会话验证完成" in message for message in messages)
        received = any("验证码校验完成" in message for message in messages)
        old = result.get(email, {})
        error = str(terminal.get("error") or "")
        # Allocation refusals must not hide the actual attempt immediately before them.
        meaningful = not any(text in error for text in ("slot unavailable", "pool is empty"))
        if not old or (meaningful and not old.get("meaningful")):
            result[email] = {"error": error, "updated_at": terminal.get("at") or "", "meaningful": meaningful,
                             "session_established": session or old.get("session_established", False),
                             "received": received or old.get("received", False)}
        else:
            old["session_established"] = old.get("session_established", False) or session
            old["received"] = old.get("received", False) or received
    _HISTORY_CACHE = time.monotonic(), str(directory), result
    return result


def _catalogue(cfg: dict) -> list[tuple[dict, dict, str]]:
    from mail.parsing import parse_icloud_credentials
    rows, seen = [], set()
    for index, provider in enumerate((cfg.get("mail") or {}).get("providers") or [], 1):
        if not isinstance(provider, dict) or provider.get("type") != "icloud_api":
            continue
        for credential in parse_icloud_credentials(str(provider.get("mailboxes") or provider.get("pool") or "")):
            email = credential["email"].strip().lower()
            if email not in seen:
                seen.add(email)
                rows.append((provider, dict(credential, email=email), f"icloud_api#{index}"))
    return rows


def icloud_primary_addresses(cfg: dict) -> set[str]:
    """Return configured primary addresses without exposing pickup credentials."""
    return {credential["email"] for _provider, credential, _ref in _catalogue(cfg)}


def _safe_reason(value: Any, credential: str = "") -> str:
    text = str(value or "")
    if credential:
        text = text.replace(credential, "[取件凭据已隐藏]")
    text = re.sub(r"https?://[^\s\"<>]+", "[链接已隐藏]", text)
    return re.sub(r"\x1b\[[0-9;]*m", "", text)[:600]


def mailbox_issue_kind(slot: dict) -> str:
    """Separate evidence of bad credentials from unconfirmed delivery failures."""
    if slot.get("deleted") or slot.get("registered") or str(slot.get("state") or "") == "in_use":
        return ""
    reason = (str(slot.get("reason") or "") + " " + str(slot.get("pickup_reason") or "")).lower()
    if "pickup_service_unavailable" in reason:
        # A whole pickup source may be down while its mailboxes are healthy.
        # Keep these rows out of the automatic pending-check deletion queue.
        return "supplier_unavailable"
    if str(slot.get("state") or "") == "auto_retry_reserved":
        return "verification_required" if "verification_required" in reason else "pending_check"
    if slot.get("registration_blocked") or any(marker in reason for marker in (
        "existing_account_mfa", "registration_existing_account_mfa", "username_already_exists",
        "password_reset_required", "registration_identity_verification_required",
    )):
        return "verification_required"
    if not slot.get("enabled", True) or slot.get("state") == "token_invalid" or slot.get("pickup_reason_code") in {
        "pickup_unauthorized", "pickup_not_found", "pickup_invalid_url", "pickup_ownership_mismatch",
    }:
        return "unavailable"
    if slot.get("pickup_quarantined") or slot.get("state") in {"failed", "cooldown", "used", "pickup_pending"}:
        return "pending_check"
    return ""


def confirmed_mailbox_cleanup_reason(slot: dict) -> str:
    """Return a deletion reason only for an unsaved address with terminal evidence.

    A code timeout, a reachable pickup page, and a temporary supplier failure
    do not establish that the address is unusable.  In particular, the broad
    ``pending_check`` display bucket must never double as a deletion policy.
    """
    if (slot.get("deleted") or slot.get("account_saved") or slot.get("registered")
            or str(slot.get("state") or "") == "in_use"):
        return ""
    if (slot.get("registration_blocked")
            and str(slot.get("issue_kind") or "") == "verification_required"):
        return "official_verification_required"
    if str(slot.get("pickup_reason_code") or "") == "pickup_not_found":
        return "pickup_address_not_found"
    reason = str(slot.get("reason") or "").strip().lower()
    if (str(slot.get("state") or "") == "used"
            and "validate_otp_http_403_body=" in reason
            and "you do not have an account because it has been deleted or deactivated" in reason):
        return "official_account_deleted_or_deactivated"
    if (str(slot.get("state") or "") == "used"
            and reason == "registered_account"):
        return "consumed_address_without_saved_account"
    return ""


def list_icloud_mailboxes(cfg: dict, accounts: list[dict], engine_root: Path) -> list[dict]:
    import mail
    from mail.parsing import base_mailbox_address
    from common.mailbox_pickup_health import pickup_health_for, pickup_health_snapshot
    from account_recovery import recovery_view
    state = mail._load_state()
    deleted = {email for email, entry in state.items() if isinstance(entry, dict) and entry.get("deleted")}
    health = pickup_health_snapshot()
    history = registration_history(engine_root / "data/registration_logs")
    account_map = {str(row.get("email") or "").lower(): row for row in accounts}
    known = set(state) | set(history) | set(account_map) | {str(row.get("email") or "").lower() for row in health.values()}
    by_base: dict[str, set[str]] = {}
    for address in known:
        by_base.setdefault(base_mailbox_address(address), set()).add(address)
    result = []
    for provider, credential, ref in _catalogue(cfg):
        primary = credential["email"]
        def slot(email: str) -> dict:
            entry = state.get(email) or {}
            account = account_map.get(email) or {}
            progress = history.get(email) or {}
            h = pickup_health_for(email, "icloud_api", ref, snapshot=health, credential=credential["api_key"])
            reason = str(account.get("security_completion_error") or entry.get("reason") or progress.get("error") or "")
            existing_mfa = account.get("registration_recovery_kind") == "existing_mfa" or "existing_account_mfa" in reason
            identity_required = "registration_identity_verification_required" in reason
            existing = existing_mfa or identity_required or any(marker in reason for marker in ("username_already_exists", "password_reset_required"))
            established = bool(progress.get("session_established")) or (
                "post_registration_security_pending:" in str(entry.get("reason") or "")
            )
            registered = bool(account) or established
            blocked = existing and not registered
            reg_state = str(account.get("registration_state") or ("security_pending" if established else "verification_required" if blocked else "unregistered"))
            if established and not account.get("security_completion_error") and "补密码验证码超时" in str(progress.get("error") or ""):
                reason = "注册和会话验证已完成；补密码的第二轮验证码未到，待补全密码与二步验证。"
            category = "used" if registered or blocked else str(entry.get("state") or "available")
            quarantined = h.get("status") in {"timeout", "unavailable"}
            reg_label = {"complete": "已注册", "security_pending": "待补全安全字段", "registration_incomplete": "注册未完成", "unregistered": "未注册"}.get(reg_state, reg_state)
            if established and not account:
                reg_label = "账号已建立 · 待补密码"
            recovery = recovery_view({**account, "registration_state": reg_state,
                "registration_recovery_kind": account.get("registration_recovery_kind") or ("existing_mfa" if existing_mfa else "security_pending" if established or existing else "")})
            if registered and recovery["recovery_pending"]:
                reg_label = recovery["recovery_label"]
            if blocked:
                reg_label = "服务端要求官方身份验证" if identity_required else "服务端要求 MFA 验证" if existing_mfa else "服务端要求已有账号验证"
                reason = "服务端要求在官方页面完成身份验证，当前任务不能继续；尚未取得账号会话。" if identity_required else "本次邮箱验证后服务端要求 MFA，尚未创建新账号或取得该地址的会话。" if existing_mfa and progress.get("received") else "服务端要求该地址已有账号的身份验证，本次未创建新账号。"
            if account and reg_state == "complete":
                reason = ""
            result = {"email": email, "provider_type": "icloud_api", "provider_ref": ref, "state": category,
                    "registered": registered, "registration_blocked": blocked, "registration_state": reg_state, "registration_label": reg_label,
                    "has_usage_record": bool(entry or account or progress), "reason": _safe_reason(reason, credential["api_key"]),
                    "updated_at": str(account.get("updated_at") or entry.get("updated_at") or progress.get("updated_at") or ""),
                    "pickup_quarantined": quarantined, "pickup_status": h.get("status") or ("received" if progress.get("received") else ""),
                    "pickup_reason": str(h.get("reason") or ""), "pickup_reason_code": str(h.get("reason_code") or ""), "enabled": provider.get("enable", True),
                    "account_saved": bool(account), "recovery_hint": recovery["recovery_hint"] if registered else "本次注册在服务端已有账号验证步骤受阻，尚未取得该地址的账号会话。" if blocked else "",
                    "can_continue": registered and recovery["can_continue"],
                    "can_import_credentials": registered and recovery["can_import_credentials"],
                    "needs_original_credentials": registered and recovery["needs_original_credentials"],
                    "can_restore": not registered and not blocked and category != "in_use" and (quarantined or category in {"failed", "cooldown", "token_invalid", "pickup_pending"})}
            result["issue_kind"] = mailbox_issue_kind(result)
            if result["issue_kind"] == "pending_check":
                result["registration_label"] = "待复查收件信息" if "pickup_recipient_metadata_required" in reason else "待复查收码" if quarantined else "本次未完成 · 待复查"
                result["recovery_hint"] = "本轮未取得可确认的验证码，已暂停分配；保留邮箱记录，尚不能认定邮箱失效。"
            return result
        row = slot(primary)
        aliases = set(mail.split_mailbox_addresses(primary)) if base_mailbox_address(primary) == primary else set()
        for alias in by_base.get(base_mailbox_address(primary), set()):
            owner = state.get(alias) or {}
            if alias != primary and (not owner.get("provider_ref") or owner.get("provider_ref") == ref) and owner.get("provider", "icloud_api") == "icloud_api":
                aliases.add(alias)
        row["aliases"] = [slot(address) for address in sorted(aliases) if address not in deleted]
        if primary in deleted:
            if not row["aliases"]:
                continue
            surviving = row["aliases"]
            row = {**surviving[0], "is_alias": True, "aliases": surviving[1:]}
        result.append(row)
    return result


def _resolve(cfg: dict, email: str, provider_ref: str = "") -> tuple[dict, dict, str]:
    from mail.parsing import base_mailbox_address
    target = email.strip().lower()
    for provider, credential, ref in _catalogue(cfg):
        if provider_ref and ref != provider_ref:
            continue
        if target == credential["email"] or base_mailbox_address(target) == credential["email"]:
            return provider, dict(credential, address=target), ref
    raise ValueError("邮箱不在已导入的 iCloud 邮箱池中")


def list_recycled_icloud_mailboxes(cfg: dict) -> list[dict[str, Any]]:
    """Return deleted full addresses without exposing their pickup credential."""
    import mail
    from mail.parsing import base_mailbox_address

    state = mail._load_state()
    # Resolving every tombstone by calling _resolve() rebuilt and linearly
    # scanned the complete configured mailbox catalogue.  With thousands of
    # primaries and hundreds of recycled aliases that became O(N*M) and made
    # the recycle-bin endpoint take tens of seconds.  Build the two lookup
    # maps once; the matching rules remain identical to _resolve().
    by_ref_primary: dict[tuple[str, str], tuple[dict[str, Any], str]] = {}
    by_primary: dict[str, tuple[dict[str, Any], str]] = {}
    for _provider, raw_credential, ref in _catalogue(cfg):
        credential = dict(raw_credential)
        primary_email = str(credential.get("email") or "").strip().lower()
        if not primary_email:
            continue
        by_ref_primary.setdefault((str(ref), primary_email), (credential, str(ref)))
        by_primary.setdefault(primary_email, (credential, str(ref)))

    items: list[dict[str, Any]] = []
    for raw_email, raw_entry in state.items():
        entry = raw_entry if isinstance(raw_entry, dict) else {}
        if not entry.get("deleted"):
            continue
        email = str(raw_email or "").strip().lower()
        if not email:
            continue
        provider_ref = str(entry.get("provider_ref") or "")
        credential: dict[str, Any] = {}
        resolved_ref = provider_ref
        primary_candidate = base_mailbox_address(email)
        resolved = None
        if provider_ref:
            resolved = (
                by_ref_primary.get((provider_ref, email))
                or by_ref_primary.get((provider_ref, primary_candidate))
            )
        resolved = resolved or by_primary.get(email) or by_primary.get(primary_candidate)
        if resolved:
            credential, resolved_ref = resolved
        primary = str(credential.get("email") or base_mailbox_address(email)).strip().lower()
        reason = str(entry.get("reason") or "user_deleted_mailbox")
        reason_label = (
            "副线程重试 3 次仍未成功"
            if reason in {
                "auto_retry_exhausted_after_3",
                "secondary_recovery_exhausted_after_3",
            }
            else "手动移入回收站"
            if reason == "user_deleted_mailbox"
            else "批量移入回收站"
            if reason == "user_cleared_imported_mailboxes"
            else _safe_reason(reason, str(credential.get("api_key") or ""))
        )
        items.append({
            "email": email,
            "primary_email": primary,
            "is_alias": email != primary,
            "provider_type": "icloud_api",
            "provider_ref": resolved_ref,
            "deleted_at": str(entry.get("deleted_at") or entry.get("updated_at") or ""),
            "reason": reason_label,
            "restorable": bool(credential),
        })
    items.sort(key=lambda item: (str(item.get("deleted_at") or ""), str(item.get("email") or "")), reverse=True)
    return items


def restore_recycled_icloud_mailbox(cfg: dict, email: str, provider_ref: str = "") -> dict[str, Any]:
    """Restore one tombstoned address and queue it for a fresh timed review."""
    import mail
    from common.mailbox_pickup_health import pickup_health_update
    from datetime import datetime, timezone

    _, credential, ref = _resolve(cfg, email, provider_ref)
    target = str(credential["address"]).strip().lower()
    restored = False
    with mail._mailbox_state_lock:
        with mail._with_state_file_lock():
            state = mail._load_state_unlocked()
            current = state.get(target) or {}
            if current.get("deleted"):
                # Keep a visible pending state instead of making the address
                # immediately available to foreground registration.  The
                # secondary worker will now perform attempt 1/3, then wait ten
                # minutes between effective failures before recycling it.
                restored_entry = {
                    key: value
                    for key, value in current.items()
                    if key not in {"deleted", "deleted_at"}
                }
                restored_entry.update({
                    "state": "pickup_pending",
                    "reason": "recycle_restore_scheduled_review",
                    "provider_type": "icloud_api",
                    "provider_ref": ref,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                })
                state[target] = restored_entry
                mail._save_state_unlocked(state)
                restored = True
    if restored:
        pickup_health_update([{
            "email": target,
            "provider_type": "icloud_api",
            "provider_ref": ref,
            "credential": credential["api_key"],
            "status": "pending_live_test",
            "reason_code": "pickup_manual_restore",
        }])
    return {
        "ok": True,
        "restored": 1 if restored else 0,
        "mailbox_requeued": 1 if restored else 0,
        "email": target,
        "provider_ref": ref,
        "message": "已恢复到邮箱池并加入副线程定时复查。" if restored else "该邮箱已不在回收站。",
    }


def restore_recycled_icloud_mailboxes(
    cfg: dict,
    items: list[dict[str, Any]],
) -> dict[str, Any]:
    """Restore a batch with one mailbox-state write and one health write."""
    import mail
    from common.mailbox_pickup_health import pickup_health_update
    from datetime import datetime, timezone

    resolved: list[tuple[str, str, str]] = []
    errors: list[dict[str, str]] = []
    seen: set[str] = set()
    for item in items:
        email = str(item.get("email") or "").strip().lower()
        provider_ref = str(item.get("provider_ref") or "")
        if not email:
            continue
        try:
            _, credential, ref = _resolve(cfg, email, provider_ref)
        except ValueError as error:
            errors.append({"email": email, "error": type(error).__name__})
            continue
        target = str(credential["address"]).strip().lower()
        if not target or target in seen:
            continue
        seen.add(target)
        resolved.append((target, ref, str(credential.get("api_key") or "")))

    restored: list[dict[str, str]] = []
    stamp = datetime.now(timezone.utc).isoformat()
    with mail._mailbox_state_lock:
        with mail._with_state_file_lock():
            state = mail._load_state_unlocked()
            for target, ref, credential in resolved:
                current = state.get(target) or {}
                if not current.get("deleted"):
                    continue
                restored_entry = {
                    key: value
                    for key, value in current.items()
                    if key not in {"deleted", "deleted_at"}
                }
                restored_entry.update({
                    "state": "pickup_pending",
                    "reason": "recycle_restore_scheduled_review",
                    "provider_type": "icloud_api",
                    "provider_ref": ref,
                    "updated_at": stamp,
                })
                state[target] = restored_entry
                restored.append({
                    "email": target,
                    "provider_ref": ref,
                    "credential": credential,
                })
            if restored:
                mail._save_state_unlocked(state)

    if restored:
        pickup_health_update([{
            "email": row["email"],
            "provider_type": "icloud_api",
            "provider_ref": row["provider_ref"],
            "credential": row["credential"],
            "status": "pending_live_test",
            "reason_code": "pickup_manual_restore",
        } for row in restored])
    public_items = [
        {"email": row["email"], "provider_ref": row["provider_ref"]}
        for row in restored
    ]
    return {
        "ok": not errors,
        "restored": len(public_items),
        "items": public_items,
        "skipped": max(0, len(resolved) - len(public_items)),
        "failed": len(errors),
        "errors": errors,
    }


def act_on_mailbox_issues(
    cfg: dict, accounts: list[dict], engine_root: Path, *, action: str,
    backup_root: Path, active_email: str = "",
    only_emails: set[str] | None = None,
    deletion_reason: str = "user_deleted_mailbox",
    include_all_selected: bool = False,
    exhausted_account_emails: set[str] | None = None,
) -> dict:
    """Explicit pool maintenance never releases or deletes a saved identity."""
    import copy
    import hashlib
    import os
    import tempfile
    import uuid
    from datetime import datetime, timezone
    import mail
    from common import mailbox_pickup_health as health

    if action not in {"release", "delete"}:
        raise ValueError("请选择释放或删除")
    rows = list_icloud_mailboxes(cfg, accounts, engine_root)
    slots = [slot for row in rows for slot in [row, *row.get("aliases", [])]]
    protected = {str(row.get("email") or "").strip().lower() for row in accounts}
    active = active_email.strip().lower()
    selected = {
        str(email or "").strip().lower()
        for email in (only_emails or set())
        if str(email or "").strip()
    }
    # This narrow exception is reserved for terminal recovery verdicts: three
    # effective completion failures, or the provider's explicit identity gate.
    # The account record itself is preserved; only the exact mailbox address
    # is tombstoned and remains restorable.
    recyclable_accounts = {
        str(email or "").strip().lower()
        for email in (exhausted_account_emails or set())
        if str(email or "").strip()
    }
    terminal_recycle_reasons = {
        "secondary_recovery_exhausted_after_3",
        "identity_verification_required",
        "mailbox_issue_auto_delete",
    }
    if action != "delete" or deletion_reason not in terminal_recycle_reasons:
        recyclable_accounts.clear()
    candidates: dict[str, tuple[dict, dict, str]] = {}
    skipped = 0
    seen: set[str] = set()
    for slot in slots:
        kind = mailbox_issue_kind(slot)
        address = str(slot.get("email") or "").strip().lower()
        selected_for_recycle = (
            action == "delete" and include_all_selected and address in selected
        )
        if ((kind not in {"pending_check", "unavailable", "verification_required"}
                and not selected_for_recycle) or not address or address in seen):
            continue
        if selected and address not in selected:
            continue
        seen.add(address)
        exhausted_account = address in recyclable_accounts
        if (((address in protected or slot.get("account_saved") or slot.get("registered"))
                and not exhausted_account)
                or address == active or slot.get("deleted") or slot.get("state") == "in_use"
                or (action == "release" and (kind != "pending_check" or slot.get("state") == "used"))):
            skipped += 1
            continue
        _, credential, ref = _resolve(cfg, address, str(slot.get("provider_ref") or ""))
        candidates[address] = (slot, credential, ref)

    changed = 0
    changed_emails: list[str] = []
    backup_path = ""
    if candidates:
        # Both locks remain held through backup and replacement. The health
        # edit uses the same validation/atomic writer as normal health updates,
        # without nesting the cross-process file lock a second time.
        with mail._mailbox_state_lock:
            with mail._with_state_file_lock():
                state_path = Path(mail.STATE_FILE)
                state_existed = state_path.exists()
                if state_existed:
                    try:
                        raw_state = state_path.read_bytes()
                        payload = json.loads(raw_state.decode("utf-8"))
                        if not isinstance(payload, dict):
                            raise ValueError()
                    except (UnicodeError, ValueError):
                        raise ValueError("邮箱状态记录无法读取，未修改任何地址") from None
                else:
                    raw_state = b"{}\n"
                original_state = mail._load_state_unlocked()
                new_state = copy.deepcopy(original_state)
                state_written = False
                try:
                    with health._edit(Path(health.PICKUP_HEALTH_FILE)) as health_rows:
                        changes: dict[str, tuple[dict, str]] = {}
                        for address, (slot, credential, ref) in candidates.items():
                            current = new_state.get(address) or {}
                            current_state = str(current.get("state") or "")
                            exhausted_account = address in recyclable_accounts
                            if (current.get("deleted") or current_state == "in_use"
                                    or ("post_registration_security_pending:" in str(current.get("reason") or "")
                                        and not exhausted_account)
                                    or (action == "release" and current_state not in {"", "available", "failed", "cooldown", "pickup_pending"})
                                    or (action == "delete" and current_state == "used"
                                        and slot.get("state") != "used")):
                                skipped += 1
                                continue
                            changes[address] = (credential, ref)
                        if changes:
                            stamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
                            if _issue_action_backups_enabled():
                                saved = Path(backup_root) / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + uuid.uuid4().hex[:8])
                                saved.mkdir(parents=True, mode=0o700)
                                backup_path = str(saved)

                                def backup(name: str, content: bytes) -> None:
                                    path = saved / name
                                    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                                    with os.fdopen(descriptor, "wb") as stream:
                                        stream.write(content)
                                        stream.flush()
                                        os.fsync(stream.fileno())
                                    os.chmod(path, 0o600)

                                backup("outlook_token_state.json", raw_state)
                                health_path = Path(health.PICKUP_HEALTH_FILE)
                                backup("mailbox_pickup_health.json", health_path.read_bytes() if health_path.exists() else b'{"version":1,"items":{}}\n')
                                backup("action.json", (json.dumps({"action": action, "at": stamp, "emails": sorted(changes),
                                    "reason": deletion_reason if action == "delete" else ""}, ensure_ascii=False, indent=2) + "\n").encode("utf-8"))
                            for address, (credential, ref) in changes.items():
                                if action == "delete":
                                    new_state[address] = {**new_state.get(address, {}), "state": "used",
                                        "reason": str(deletion_reason or "user_deleted_mailbox")[:120], "deleted": True,
                                        "deleted_at": stamp, "updated_at": stamp,
                                        "provider_type": "icloud_api", "provider_ref": ref}
                                else:
                                    new_state.pop(address, None)
                                    key = health.pickup_health_key(address, "icloud_api", ref)
                                    previous = health_rows.get(key) or {}
                                    digest = hashlib.sha256(str(credential["api_key"]).strip().encode("utf-8")).hexdigest()
                                    if previous.get("credential_digest") == digest and previous.get("status") in health.QUARANTINE_STATUSES:
                                        health_rows[key] = health._clean({**previous,
                                            "status": "pending_live_test", "reason_code": "pickup_manual_restore",
                                            "checked_at": stamp, "manual_restored_at": stamp,
                                            "history_ignore_before": stamp})
                            mail._save_state_unlocked(new_state)
                            state_written = True
                            changed = len(changes)
                            changed_emails = sorted(changes)
                except BaseException:
                    if state_written:
                        if state_existed:
                            descriptor, temporary = tempfile.mkstemp(prefix=".issue-action-rollback-", dir=state_path.parent)
                            try:
                                with os.fdopen(descriptor, "wb") as stream:
                                    stream.write(raw_state)
                                    stream.flush()
                                    os.fsync(stream.fileno())
                                os.chmod(temporary, 0o600)
                                os.replace(temporary, state_path)
                            finally:
                                Path(temporary).unlink(missing_ok=True)
                        else:
                            state_path.unlink(missing_ok=True)
                    raise

    label = "释放" if action == "release" else "永久删除"
    message = f"已{label} {changed} 个异常邮箱，跳过 {skipped} 个。"
    if action == "release":
        message += "仅待复查且未建立账号的地址移回可用；服务端验证受阻的地址保持暂停。"
    else:
        message += "删除后的地址不会再返回注册邮箱池。"
    return {"ok": True, "action": action, "released": changed if action == "release" else 0,
            "deleted": changed if action == "delete" else 0, "skipped": skipped,
            "changed_emails": changed_emails, "backup_path": backup_path,
            "message": message}


def recycle_exhausted_account_mailbox(
    cfg: dict,
    accounts: list[dict],
    engine_root: Path,
    *,
    email: str,
    backup_root: Path,
    provider_ref: str = "",
    deletion_reason: str = "secondary_recovery_exhausted_after_3",
) -> dict[str, Any]:
    """Permanently tombstone one exhausted mailbox before account deletion."""
    target = str(email or "").strip().lower()
    if not target:
        raise ValueError("缺少需要永久退役的邮箱")
    result = act_on_mailbox_issues(
        cfg,
        accounts,
        engine_root,
        action="delete",
        backup_root=backup_root,
        only_emails={target},
        deletion_reason=str(deletion_reason or "secondary_recovery_exhausted_after_3"),
        include_all_selected=True,
        exhausted_account_emails={target},
    )
    recycled = bool(result.get("deleted"))
    if not recycled:
        # The visible recycle-bin feature is gone.  Check the exact tombstone
        # directly instead of rebuilding and sorting the entire deleted list
        # for every terminal account.
        import mail

        with mail._mailbox_state_lock:
            with mail._with_state_file_lock():
                current = mail._load_state_unlocked().get(target) or {}
        recycled = bool(current.get("deleted"))
        if recycled:
            result = {**result, "already_recycled": True}
    if not recycled:
        # A CDK replacement can remove an old primary credential while an
        # already-created account is still waiting for security completion.
        # The account must not remain forever in ``recycle_pending`` merely
        # because that obsolete address is no longer present in the current
        # import catalogue.  For configured addresses we retain the stricter
        # normal path above; only a genuinely orphaned address gets a local,
        # non-restorable tombstone here.
        try:
            _resolve(cfg, target)
        except ValueError:
            import os
            import uuid
            from datetime import datetime, timezone
            import mail

            stamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            with mail._mailbox_state_lock:
                with mail._with_state_file_lock():
                    state_path = Path(mail.STATE_FILE)
                    raw_state = state_path.read_bytes() if state_path.exists() else b"{}\n"
                    try:
                        decoded = json.loads(raw_state.decode("utf-8"))
                    except (UnicodeError, ValueError):
                        raise ValueError("邮箱状态记录无法读取，未修改任何地址") from None
                    if not isinstance(decoded, dict):
                        raise ValueError("邮箱状态记录无法读取，未修改任何地址")
                    state = mail._load_state_unlocked()
                    current = state.get(target) if isinstance(state.get(target), dict) else {}
                    if not current.get("deleted"):
                        if _issue_action_backups_enabled():
                            saved = Path(backup_root) / (
                                datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
                                + "-" + uuid.uuid4().hex[:8]
                            )
                            saved.mkdir(parents=True, mode=0o700)

                            def backup(name: str, content: bytes) -> None:
                                path = saved / name
                                descriptor = os.open(
                                    path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                                )
                                with os.fdopen(descriptor, "wb") as stream:
                                    stream.write(content)
                                    stream.flush()
                                    os.fsync(stream.fileno())

                            backup("outlook_token_state.json", raw_state)
                            backup(
                                "action.json",
                                (
                                    json.dumps(
                                        {
                                            "action": "delete_orphaned_exhausted_mailbox",
                                            "at": stamp,
                                            "emails": [target],
                                            "reason": str(deletion_reason or "secondary_recovery_exhausted_after_3"),
                                        },
                                        ensure_ascii=False,
                                        indent=2,
                                    )
                                    + "\n"
                                ).encode("utf-8"),
                            )
                        state[target] = {
                            **current,
                            "state": "used",
                            "reason": str(deletion_reason or "secondary_recovery_exhausted_after_3"),
                            "deleted": True,
                            "deleted_at": stamp,
                            "updated_at": stamp,
                            "provider_type": "icloud_api",
                            "provider_ref": str(provider_ref or current.get("provider_ref") or ""),
                        }
                        mail._save_state_unlocked(state)
                    recycled = True
                    result = {
                        **result,
                        "deleted": max(1, int(result.get("deleted") or 0)),
                        "orphaned": True,
                    }
    return {**result, "recycled": recycled}


def recycle_imported_icloud_mailboxes(
    cfg: dict,
    accounts: list[dict],
    engine_root: Path,
    primary_emails: set[str],
    *,
    backup_root: Path,
    active_email: str = "",
) -> dict[str, Any]:
    """Move every unprotected address owned by imported primary rows to trash."""
    from mail.parsing import base_mailbox_address

    primaries = {
        str(email or "").strip().lower()
        for email in primary_emails
        if str(email or "").strip()
    }
    selected: set[str] = set()
    for row in list_icloud_mailboxes(cfg, accounts, engine_root):
        slots = [row, *row.get("aliases", [])]
        if not any(base_mailbox_address(str(slot.get("email") or "").strip().lower()) in primaries for slot in slots):
            continue
        selected.update(
            str(slot.get("email") or "").strip().lower()
            for slot in slots
            if str(slot.get("email") or "").strip()
        )
    result = act_on_mailbox_issues(
        cfg,
        accounts,
        engine_root,
        action="delete",
        backup_root=backup_root,
        active_email=active_email,
        only_emails=selected,
        deletion_reason="user_cleared_imported_mailboxes",
        include_all_selected=True,
    )
    result["message"] = (
        f"已把 {result['deleted']} 个未建号邮箱移入回收站，跳过 {result['skipped']} 个受保护地址。"
    )
    return result


def read_icloud_messages(
    cfg: dict, email: str, provider_ref: str = "", limit: int = 10, *, confirm_delivery: bool = False,
) -> dict:
    import mail
    from mail.parsing import base_mailbox_address
    provider_entry, credential, ref = _resolve(cfg, email, provider_ref)
    target = credential["address"]
    provider = mail.ICloudApiProvider(dict(provider_entry, provider_ref=ref), mail._make_config(cfg.get("mail") or {}))
    mailbox = {"address": target, "api_key": credential["api_key"]}
    try:
        pickup_url = provider.is_pickup_url(mailbox)
        if pickup_url:
            data = provider.request_pickup(mailbox, timeout=mail.PRIVATE_PICKUP_READ_TIMEOUT_SECONDS)
            messages = data.get("messages") or []
        else:
            response = provider.session.get(provider.api_base + "/api/v1/messages", params={"key": credential["api_key"], "email": target, "limit": min(30, limit)}, timeout=10)
            if response.status_code != 200:
                raise ValueError("取件服务暂时无法读取邮件")
            data = response.json()
            messages = data.get("messages") or data.get("items") or []
        items, hidden = [], False
        newest = None
        alias = target != base_mailbox_address(target)
        for message in messages[:100]:
            if not isinstance(message, dict):
                continue
            recipients = mail.pickup_recipient_addresses(message.get("to") or message.get("recipients"))
            if alias and (target not in recipients or message.get("_recipient_scope_only")):
                hidden = True
                continue
            body = str(message.get("text") or message.get("text_content") or message.get("preview") or "")
            if (
                confirm_delivery and target in recipients and not message.get("_recipient_scope_only")
                and (not pickup_url or message.get("_recipient_explicit"))
                and (message.get("id") or message.get("message_id"))
            ):
                received = mail._parse_received_at(message.get("received_at"))
                if received and (newest is None or received > newest):
                    newest = received
            items.append({"subject": str(message.get("subject") or "无主题"), "sender": str(message.get("from") or message.get("sender") or ""),
                          "received_at": str(message.get("received_at") or message.get("date") or ""), "recipients": recipients,
                          "code": str(message.get("code") or ""), "text": body[:12000]})
        note = str(mailbox.get("_pickup_wait_error") or "")
        if hidden:
            note = "已隐藏发给其他地址或未注明别名收件人的邮件，避免混入主邮箱验证码。"
        result = {"ok": True, "email": target, "items": items[:limit], "note": note, "message": "取件链接可访问"}
        if confirm_delivery:
            from common.mailbox_pickup_health import pickup_health_confirm_delivery
            confirmed = newest is not None and pickup_health_confirm_delivery(
                target, "icloud_api", ref, credential["api_key"], newest.isoformat(),
            )
            result["quarantine_cleared"] = confirmed
        return result
    except mail.ICloudApiError as error:
        raise ValueError(str(error)) from None
    except ValueError:
        raise
    except Exception:
        raise ValueError("读取取件服务失败，请稍后重试；邮箱状态未改变") from None
    finally:
        provider.close()


def probe_icloud_mailbox(cfg: dict, email: str, provider_ref: str = "") -> dict[str, Any]:
    """Probe pickup reachability without treating an account failure as mailbox damage.

    Only stable credential/ownership failures are marked permanent.  Timeouts,
    rate limits, service errors, empty inboxes and other transient conditions
    remain retryable and can never authorize an automatic recycle action.
    """
    import mail
    from common.mailbox_pickup_health import pickup_health_update

    target = str(email or "").strip().lower()
    try:
        provider_entry, credential, ref = _resolve(cfg, target, provider_ref)
    except ValueError:
        return {
            "ok": False,
            "reachable": False,
            "permanent": False,
            "missing_credential": True,
            "reason_code": "pickup_credential_missing",
            "message": "邮箱取件凭据尚未导入，已保留并等待补齐配置",
        }

    provider = mail.ICloudApiProvider(
        dict(provider_entry, provider_ref=ref),
        mail._make_config(cfg.get("mail") or {}),
    )
    mailbox = {"address": credential["address"], "api_key": credential["api_key"]}
    try:
        if provider.is_pickup_url(mailbox):
            provider.request_pickup(mailbox, timeout=mail.PRIVATE_PICKUP_READ_TIMEOUT_SECONDS)
        else:
            response = provider.session.get(
                provider.api_base + "/api/v1/messages",
                params={"key": credential["api_key"], "email": credential["address"], "limit": 1},
                timeout=10,
            )
            status = int(getattr(response, "status_code", 0) or 0)
            if status != 200:
                raise mail.ICloudApiError(f"取件服务 HTTP {status}")
            response.json()
        pickup_health_update([{
            "email": credential["address"],
            "provider_type": "icloud_api",
            "provider_ref": ref,
            "credential": credential["api_key"],
            "status": "pending_live_test",
            "reason_code": "pickup_pending_live_test",
        }])
        return {
            "ok": True,
            "reachable": True,
            "permanent": False,
            "provider_ref": ref,
            "message": "取件链接可访问，禁止按账号补全失败回收邮箱",
        }
    except Exception as error:
        detail = _safe_reason(error, credential["api_key"])
        lowered = detail.lower()
        reason_code = ""
        if re.search(r"http\s*(?:401|403)\b", lowered):
            reason_code = "pickup_unauthorized"
        elif re.search(r"http\s*(?:404|410)\b", lowered):
            reason_code = "pickup_not_found"
        elif "取件地址或请求时限格式错误" in detail or "取件地址格式" in detail:
            reason_code = "pickup_invalid_url"
        elif any(marker in detail for marker in (
            "取件服务返回的邮箱与当前账号不一致",
            "取件服务返回的邮箱归属格式不支持",
        )):
            reason_code = "pickup_ownership_mismatch"
        if reason_code:
            pickup_health_update([{
                "email": credential["address"],
                "provider_type": "icloud_api",
                "provider_ref": ref,
                "credential": credential["api_key"],
                "status": "unavailable",
                "reason_code": reason_code,
            }])
            return {
                "ok": False,
                "reachable": False,
                "permanent": True,
                "provider_ref": ref,
                "reason_code": reason_code,
                "message": "取件凭据已被明确判定不可用",
            }
        return {
            "ok": False,
            "reachable": False,
            "permanent": False,
            "provider_ref": ref,
            "reason_code": "pickup_probe_retryable",
            "message": "取件服务本次检查未完成，邮箱状态未改变",
        }
    finally:
        provider.close()


def restore_icloud_mailbox(cfg: dict, email: str, provider_ref: str = "") -> dict:
    import mail
    from common.mailbox_pickup_health import pickup_health_update
    _, credential, ref = _resolve(cfg, email, provider_ref)
    target = credential["address"]
    pickup_health_update([{"email": target, "provider_type": "icloud_api", "provider_ref": ref, "credential": credential["api_key"],
                           "status": "pending_live_test", "reason_code": "pickup_manual_restore"}])
    mail.update_mailbox_states([target], action="release", states=["failed", "cooldown", "token_invalid", "pickup_pending"])
    return {"ok": True, "message": "已移回可用；后续只接收当前验证请求的新邮件"}


def prepare_icloud_registration_retry(
    cfg: dict,
    email: str,
    provider_ref: str = "",
    issue_kind: str = "pending_check",
) -> str:
    """Reserve one issue address exclusively for the background retry worker."""
    import mail
    from common.mailbox_pickup_health import QUARANTINE_STATUSES, pickup_health_for, pickup_health_update
    from datetime import datetime, timezone

    _, credential, ref = _resolve(cfg, email, provider_ref)
    target = credential["address"]
    forced_review = issue_kind == "restored_review"
    kind = "verification_required" if issue_kind == "verification_required" else "pending_check"
    with mail._mailbox_state_lock:
        with mail._with_state_file_lock():
            store = mail._load_state_unlocked()
            previous = store.get(target) or {}
            if previous.get("deleted") or previous.get("state") == "in_use":
                raise MailboxRetryNoLongerPending("original_retry_mailbox_unavailable: 原邮箱正在使用或已删除")
            if "post_registration_security_pending:" in str(previous.get("reason") or ""):
                raise MailboxRetryNoLongerPending("original_retry_account_established: 账号已建立，等待副线程补全")
            health = pickup_health_for(target, "icloud_api", ref, credential=credential["api_key"])
            if health.get("status") in QUARANTINE_STATUSES:
                raise MailboxRetryNoLongerPending("original_retry_pickup_quarantined: 收码异常仍在隔离")
            current_kind = mailbox_issue_kind({
                "state": previous.get("state") or "available",
                "reason": previous.get("reason") or "",
                "pickup_quarantined": health.get("status") in {"timeout", "unavailable"},
                "pickup_reason": health.get("reason") or "",
                "pickup_reason_code": health.get("reason_code") or "",
            })
            if current_kind != kind and not forced_review:
                raise MailboxRetryNoLongerPending("original_retry_issue_changed: 邮箱状态已变化，已跳过旧重试计划")
            store[target] = {
                **previous,
                "state": mail.AUTO_RETRY_RESERVED_STATE,
                "reason": f"auto_retry_reserved:{'restored_review' if forced_review else kind}",
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            mail._save_state_unlocked(store)
    pickup_health_update([{
        "email": target,
        "provider_type": "icloud_api",
        "provider_ref": ref,
        "credential": credential["api_key"],
        "status": "pending_live_test",
        "reason_code": "pickup_auto_retry",
    }])
    return ref


def finish_icloud_registration_retry(
    cfg: dict,
    email: str,
    provider_ref: str = "",
    issue_kind: str = "pending_check",
    error: str = "",
) -> None:
    """Restore a failed retry to its visible issue bucket without exposing secrets."""
    import mail

    _, credential, _ = _resolve(cfg, email, provider_ref)
    target = credential["address"]
    detail = _safe_reason(error, credential["api_key"])
    if issue_kind == "verification_required":
        reason = "registration_identity_verification_required: 后台重试仍受阻"
        if detail:
            reason += f"；{detail}"
        mail._set_state(target, "used", reason[:300])
    else:
        mail._set_state(
            target,
            "pickup_pending",
            ("auto_registration_retry_pending: " + (detail or "本次后台注册未完成"))[:300],
        )


def prepare_icloud_account_recovery(
    cfg: dict,
    email: str,
    provider_ref: str = "",
    *,
    allow_timeout_retry: bool = False,
) -> None:
    """Keep a quarantined address out of account recovery."""
    import mail
    from common.mailbox_pickup_health import (
        MailboxCodeTimeoutSuspended,
        QUARANTINE_STATUSES,
        pickup_health_for,
        pickup_health_restore,
    )
    _, credential, ref = _resolve(cfg, email, provider_ref)
    target = credential["address"]
    health = pickup_health_for(target, "icloud_api", ref, credential=credential["api_key"])
    if health.get("status") in QUARANTINE_STATUSES:
        retryable_timeout = (
            allow_timeout_retry
            and health.get("status") == "timeout"
            and health.get("reason_code") == "code_wait_timeout"
        )
        if not retryable_timeout:
            raise MailboxCodeTimeoutSuspended("邮箱已隔离在「收码超时」，等待确认能够收到新邮件")
        # This is an exact-account recovery retry, not a release back into the
        # new-registration pool.  Clear only the credential-bound pickup
        # suspension; the mailbox state below remains ``used`` throughout.
        pickup_health_restore([{
            "email": target,
            "provider_type": "icloud_api",
            "provider_ref": ref,
        }])
    # This address already belongs to a saved account.  A prior interrupted
    # attempt can leave the local allocator in failed/pickup_pending/cooldown;
    # normalize it back to used so allow_used=True can resume the exact
    # identity without ever returning it to the new-registration pool.
    mail.update_mailbox_states([target], action="used")


def quarantine_icloud_recovery_timeout(cfg: dict, email: str, provider_ref: str, error: Any) -> bool:
    """Record a proven code wait against the exact slot and its current credential."""
    from common.mailbox_pickup_health import (
        is_mailbox_code_timeout, pickup_health_quarantined, pickup_health_record_code_timeout,
    )
    if not is_mailbox_code_timeout(error):
        return False
    _, credential, ref = _resolve(cfg, email, provider_ref)
    target, key = credential["address"], credential["api_key"]
    pickup_health_record_code_timeout(target, "icloud_api", ref, key, error)
    return pickup_health_quarantined(target, "icloud_api", ref, credential=key)
