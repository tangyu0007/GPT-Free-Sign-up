"""Keep interrupted accounts visible and resume only their original identity."""
from __future__ import annotations

import base64
import re
import secrets
import threading
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable

_RECONCILE_LOCK = threading.RLock()
MAX_IDENTITY_RECOVERY_ATTEMPTS = 3
MAX_SECONDARY_RECOVERY_ATTEMPTS = 3


def now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def safe_error(error: Any, record: dict) -> str:
    text = str(error or "")
    for key in ("password", "totp_secret", "access_token", "refresh_token", "session_token", "id_token"):
        value = str(record.get(key) or "")
        if value:
            text = text.replace(value, "[凭据已隐藏]")
    text = re.sub(r"https?://[^\s\"<>]+", "[链接已隐藏]", text)
    return re.sub(r"\x1b\[[0-9;]*m", "", text)[:500]


def _error_proves_identity_gate_passed(error: Any) -> bool:
    text = str(error or "").lower()
    if "identity_verification_required" in text:
        return False
    return any(marker in text for marker in (
        "registration_profile_information_required",
        "email_verification",
        "验证码",
        "otp",
        "password",
        "totp",
        "mfa_enrollment",
        "session",
        "oauth callback",
    ))


def _recovery_prerequisite_temporarily_unavailable(error: Any) -> bool:
    """Return true for local/supplier conditions that made no remote attempt."""
    text = str(error or "").strip().lower()
    return any(marker in text for marker in (
        "mailbox slot unavailable",
        "icloud pool exhausted",
        "pool is empty",
        "registration_proxy_pool_unavailable",
        "icloud api request failed",
        "pickup service retry pending",
        "取件服务失败",
        "取件服务本次检查未完成",
        "邮箱不在已导入的 icloud 邮箱池中",
        # Local state/health files are checked before any auth request.  A
        # damaged or temporarily unreadable file is an operator/infrastructure
        # incident, not a failed account-repair attempt.
        "邮箱接码检查记录无法读取",
        "邮箱状态记录无法读取",
        "邮箱分组文件无法读取",
    ))


def _recovery_transient_failure_kind(error: Any) -> str:
    """Classify infrastructure/auth-transaction failures that are not account failures.

    This mirrors the strict split used by the package credential-repair flow:
    a deleted account or a password that the server explicitly rejected is a
    real business failure; an edge challenge, throttle, server outage or stale
    auth transaction must rotate/back off without consuming one of the three
    account-completion attempts.
    """
    text = str(error or "").strip().lower()
    terminal = (
        "account_deactivated",
        "account deactivated",
        "account has been deleted",
        "deleted or deactivated",
        "invalid_username_or_password",
        "incorrect_password",
        "wrong_password",
        "password_verify_http_401",
        "mfa_verify_http_401",
        "identity_verification_required",
        "registration_profile_information_required",
    )
    if any(marker in text for marker in terminal):
        return ""
    edge_markers = (
        "cloudflare",
        "cf-ray",
        "challenge-platform",
        "captcha",
        "edge challenge",
        "waf block",
        "waf challenge",
    )
    html_403 = (
        any(marker in text for marker in ("http 403", "http_403", "status=403"))
        and any(marker in text for marker in ("text/html", "forbidden", "challenge", "<html"))
    )
    if any(marker in text for marker in edge_markers) or html_403:
        return "proxy_transport"

    transient = (
        "pickup_service_unavailable",
        # Defense in depth for older protocol results that wrapped a supplier
        # read failure in an OTP timeout message. Never spend a recovery chance
        # or delete an established account on an unreliable pickup request.
        "pickup_read_timeout",
        "pickup_connect_timeout",
        "pickup_request_timeout",
        "pickup_request_failed",
        "pickup_rate_limited",
        "pickup_recipient_metadata_required",
        "rate_limit_exceeded",
        "http 408",
        "http_408",
        "http 429",
        "http_429",
        "http 500",
        "http_500",
        "http 502",
        "http_502",
        "http 503",
        "http_503",
        "http 504",
        "http_504",
        "auth_error_page",
        "invalid_state",
        "sign-in session is no longer valid",
        "session is no longer valid",
        "session_expired",
        "expired_session",
        "password_reset_http_409",
        "password_already_set",
    )
    return "no_attempt" if any(marker in text for marker in transient) else ""


def _account_permanently_deactivated(error: Any) -> bool:
    """Recognize an explicit provider verdict that retries cannot repair."""
    text = str(error or "").strip().lower()
    return any(marker in text for marker in (
        "account_deactivated",
        "account deactivated",
        "account has been deleted",
        "deleted or deactivated",
    ))


def official_identity_verification_required(error: Any) -> bool:
    """Recognize only the provider's explicit identity-verification verdict.

    A bare HTTP 403, edge challenge, proxy failure or timeout must never enter
    this terminal path.  The stable machine marker is emitted by the protocol
    registrar after the account itself has been established.
    """
    text = str(error or "").strip().lower()
    return any(marker in text for marker in (
        "registration_identity_verification_required",
        "identity_verification_required",
    ))


def _password_login_explicitly_rejected(error: Any) -> bool:
    """Return true only when the server actually rejected the supplied password."""
    text = str(error or "").strip().lower()
    return any(marker in text for marker in (
        "invalid_username_or_password",
        "incorrect_password",
        "password_verify_http_401",
        "password verification failed",
        "invalid credentials",
    ))


def _record_requires_direct_password_reset(record: dict) -> bool:
    # ``submitted`` is written only after the password add/reset endpoint
    # returned success.  A later TOTP/session interruption must continue from
    # that confirmed password instead of letting an older 409/"already set"
    # error start another password-reset transaction.
    if (
        str(record.get("security_password_change_phase") or "").strip().lower()
        == "submitted"
        and str(record.get("password") or "").strip()
        and record.get("password_set") is True
    ):
        return False
    if record.get("password_reset_required") is True:
        return True
    text = " ".join(str(record.get(field) or "") for field in (
        "security_completion_error",
        "last_reauth_error",
    )).lower()
    return any(marker in text for marker in (
        "password_reset_http_409",
        "password_already_set",
        "existing_password_route=",
    ))


def require_original_identity(update: dict, email: str) -> None:
    from common.session_export import parse_jwt_payload
    candidates = [update.get("email")]
    session = update.get("session")
    if isinstance(session, dict) and isinstance(session.get("user"), dict):
        candidates.append(session["user"].get("email"))
    if update.get("access_token"):
        payload = parse_jwt_payload(str(update["access_token"])) or {}
        candidates.append(payload.get("email"))
        profile = payload.get("https://api.openai.com/profile")
        if isinstance(profile, dict):
            candidates.append(profile.get("email"))
    if any(str(value).strip().lower() != email.lower() for value in candidates if value):
        raise RuntimeError("恢复会话的邮箱与目标邮箱不一致，未替换原账号")


def _has_usable_profile(record: dict) -> bool:
    """Accept a validated real profile or an explicitly labelled local test profile."""
    from common.registration_profile import has_registration_profile
    if "registration_profile" not in record:
        return record.get("has_registration_profile") is True or record.get("has_confirmed_registration_profile") is True
    return has_registration_profile(record)


def _has_established_account_checkpoint(record: dict) -> bool:
    """Return whether recovery can safely continue the original identity.

    An official identity gate is never bypassed.  These checkpoints only prove
    that retrying password/session/TOTP completion belongs to an account that
    was already created, rather than starting another registration.
    """
    state = str(record.get("registration_state") or "")
    session = record.get("session") if isinstance(record.get("session"), dict) else {}
    session_evidence = any(
        record.get(key)
        for key in (
            "access_token", "session_token", "account_id", "cookies",
            "has_access_token", "has_session_token", "has_cookies",
        )
    ) or any(session.get(key) for key in ("accessToken", "access_token", "user"))
    if state in {"security_pending", "registration_incomplete"} and session_evidence:
        return True
    if record.get("remote_account_created") is True:
        return True
    # Older checkpoints sometimes persisted the controlled registrar outcome
    # before ``remote_account_created`` was added to the stored schema.  This
    # exact prefix is emitted only after the registration flow has confirmed a
    # remote account/session; treat it as compatibility evidence, never a
    # generic identity-verification error supplied by an unknown record.
    security_error = str(record.get("security_completion_error") or "").strip()
    if (
        state in {"security_pending", "registration_incomplete"}
        and security_error.startswith("post_registration_security_pending:")
    ):
        return True
    return bool(
        record.get("recovered_from_history") is True
        and record.get("registration_recovery_kind") == "security_pending"
    )


def recovery_view(record: dict) -> dict:
    state = str(record.get("registration_state") or "complete")
    disposition = str(record.get("recovery_disposition") or "").strip().lower()
    pending_state = state != "complete"
    pending = pending_state and disposition != "recycled"
    errors = " ".join(str(record.get(field) or "") for field in (
        "security_completion_error", "health_error", "last_reauth_error",
    )).lower()
    original_mfa = record.get("registration_recovery_kind") == "existing_mfa" or any(
        marker in errors for marker in ("existing_account_mfa", "mfa_secret_missing", "mfa_already_enabled_without")
    )
    has_credentials = bool(record.get("has_password") or record.get("password")) and bool(record.get("has_totp") or record.get("totp_secret"))
    needs_profile = (
        record.get("registration_profile_required") is True or "registration_profile_information_required" in errors
    ) and not _has_usable_profile(record)
    needs_identity = record.get("registration_identity_required") is True or "identity_verification_required" in errors
    try:
        identity_attempts = max(0, int(record.get("identity_recovery_attempts") or 0))
    except (TypeError, ValueError):
        identity_attempts = 0
    try:
        secondary_attempts = max(0, int(record.get("secondary_recovery_attempts") or 0))
    except (TypeError, ValueError):
        secondary_attempts = 0
    identity_auto_retry = False
    identity_retry_available = False
    block_reason = ""
    if pending_state and disposition == "recycled" and needs_identity:
        block_reason = "identity_verification_recycled"
        label = "官方身份验证未通过 · 邮箱已移入回收站"
        hint = "服务端已明确要求身份验证；系统不再重复补全，账号库里已取得的凭据仍然保留。"
    elif pending_state and disposition == "recycled":
        block_reason = "recycled_after_3"
        label = "副线程补全 3 次未完成 · 邮箱已移入回收站"
        hint = "邮箱地址已隔离到回收站；账号库里已取得的密码、Token、会话和 TOTP 仍然保留。恢复邮箱后会重新交给副线程补全。"
    elif pending_state and disposition == "recycle_pending" and needs_identity:
        block_reason = "identity_verification_recycle_pending"
        label = "官方身份验证未通过 · 正在移入回收站"
        hint = "不再发送验证请求；只执行安全回收，账号库凭据不会删除。"
    elif pending_state and disposition == "recycle_pending":
        block_reason = "recycle_pending"
        label = "副线程补全 3 次未完成 · 正在移入回收站"
        hint = "不再重复发送验证请求；副线程只会重试安全移入回收站，账号库凭据不会删除。"
    elif original_mfa and pending and not has_credentials:
        block_reason = "original_mfa_credentials_missing"
        label = f"副线程补全 {secondary_attempts}/{MAX_SECONDARY_RECOVERY_ATTEMPTS} · 缺少原安全凭据"
        hint = "原 MFA 密钥无法由程序伪造；满 3 次后会先核验取件凭据，邮箱可访问时继续保留，只有确认损坏并成功换新后才回收旧地址。"
    elif pending and needs_identity:
        block_reason = "identity_verification_required"
        label = "官方身份验证未通过 · 等待安全回收"
        hint = "服务端已明确要求身份验证；不进入补全重试，系统会直接安全移入邮箱回收站。"
    elif pending and needs_profile:
        block_reason = "profile_information_required"
        label = "副线程正在生成资料并继续补全"
        hint = "原地址停在姓名和出生日期步骤；副线程会自动生成测试资料并继续原账号。"
    elif pending:
        session = record.get("session") if isinstance(record.get("session"), dict) else {}
        has_session = bool(record.get("has_access_token") or record.get("has_session_token")
            or record.get("access_token") or record.get("session_token")
            or session.get("accessToken") or session.get("access_token"))
        if has_session:
            label = f"已加入副线程补全队列（{secondary_attempts}/{MAX_SECONDARY_RECOVERY_ATTEMPTS}）"
            hint = "副线程会和主线程独立运行，继续原账号的密码、会话和二步验证；中断时保留进度。"
        elif record.get("remote_account_created") is True:
            label = f"账号已创建 · 副线程恢复会话（{secondary_attempts}/{MAX_SECONDARY_RECOVERY_ATTEMPTS}）"
            hint = "已有服务端创建资料的检查点，副线程仅恢复原地址会话与安全字段，不重新注册。"
        else:
            label = f"副线程核实注册状态（{secondary_attempts}/{MAX_SECONDARY_RECOVERY_ATTEMPTS}）"
            hint = "现有密码或中间记录不能证明注册成功；副线程仅继续原地址登录核实，不重新注册。"
    else:
        label, hint = "已完成", ""
    eligible = pending and not block_reason
    return {"recovery_pending": pending, "recovery_label": label,
            "recovery_hint": hint, "can_continue": eligible, "automatic_eligible": eligible,
            "recovery_block_reason": block_reason,
            "identity_auto_retry": identity_auto_retry,
            "identity_retry_available": identity_retry_available,
            "identity_recovery_attempts": identity_attempts,
            "secondary_recovery_attempts": secondary_attempts,
            "recovery_disposition": disposition,
            "needs_profile": pending and needs_profile,
            "needs_original_credentials": pending and original_mfa and not has_credentials,
            "can_import_credentials": pending and disposition not in {"recycle_pending", "recycled"},
            "recovery_error": safe_error(record.get("security_completion_error"), record)}


_TEST_FIRST_NAMES = "Alex Avery Blake Casey Cameron Charlie Dakota Drew Dylan Elliot Emerson Finley Hayden Jamie Jordan Kendall Logan Morgan Parker Peyton Quinn Reese Riley Robin Rowan Sam Sawyer Skyler Taylor Tyler Adrian Bailey Blair Ellis Evan Frankie Harper Jesse Julian Lane Leslie Micah Noel Remy River Sage Spencer Sydney".split()
_TEST_LAST_NAMES = "Adams Allen Baker Barnes Bell Bennett Brooks Brown Carter Clark Collins Cooper Davis Edwards Evans Fisher Foster Garcia Gray Green Hall Harris Hayes Hill Howard Hughes Jackson James Kelly King Lee Lewis Miller Mitchell Moore Morgan Morris Nelson Parker Perry Reed Richardson Roberts Robinson Scott Smith Turner Walker".split()


def generate_registration_test_profile() -> dict[str, Any]:
    """Generate the same explicitly-labelled local test profile used by the panel."""
    from common.registration_profile import normalize_registration_profile

    today = date.today()
    age = 18 + secrets.randbelow(43)
    month = 1 + secrets.randbelow(12)
    day = 1 + secrets.randbelow(28)
    birthday_pending = (month, day) > (today.month, today.day)
    birthdate = date(today.year - age - int(birthday_pending), month, day).isoformat()
    return normalize_registration_profile({
        "name": f"{secrets.choice(_TEST_FIRST_NAMES)} {secrets.choice(_TEST_LAST_NAMES)}",
        "birthdate": birthdate,
        "source": "generated_test",
        "test_confirmed": True,
        "confirmed": False,
    })


def ensure_registration_test_profile(email: str, path: Path) -> tuple[dict, bool]:
    """Persist a generated test profile only when the pending account still needs one."""
    from common.account_store import upsert_account_record

    record = find_account(email, path)
    if not record:
        raise ValueError("没有找到待补资料账号")
    if recovery_view(record)["recovery_block_reason"] != "profile_information_required":
        return record, False
    record.update(
        registration_profile=generate_registration_test_profile(),
        registration_profile_required=True,
        recovery_next_attempt_at=0,
        updated_at=now(),
    )
    upsert_account_record(record, path)
    return record, True


def reconcile_accounts(cfg: dict, engine_root: Path, accounts_path: Path, group_id: str = "") -> int:
    """Recover *records*, never claim credentials or successful registration."""
    from common import account_store
    from mailbox_panel import icloud_primary_addresses, list_icloud_mailboxes
    with _RECONCILE_LOCK:
        known = account_store.account_email_set(accounts_path)
        # Reconciliation only needs identity and recovery flags.  The compact
        # view avoids expanding thousands of panel rows during startup.
        records = account_store.load_mailbox_account_recovery_views(
            icloud_primary_addresses(cfg), accounts_path,
        )
        rows = list_icloud_mailboxes(cfg, records, engine_root)
        added = 0
        for row in rows:
            for slot in [row, *row.get("aliases", [])]:
                email = slot["email"]
                if email in known or not slot["registered"] or slot.get("needs_original_credentials"):
                    continue
                kind = "existing_mfa" if slot.get("needs_original_credentials") else "security_pending"
                stamp = now()
                account_store.upsert_account_record({
                    "email": email, "provider_type": "icloud_api", "provider_ref": slot["provider_ref"],
                    "group_id": group_id, "registration_method": "protocol", "source_type": "web",
                    "registration_state": "registration_incomplete", "health_status": "registration_incomplete",
                    "registration_recovery_kind": kind, "security_completion_error": slot.get("reason") or "",
                    "mfa_enabled": kind == "existing_mfa", "password_set": False,
                    "registered_at": slot.get("updated_at") or stamp, "updated_at": stamp,
                    "recovered_from_history": True,
                }, accounts_path)
                known.add(email)
                added += 1
        return added


def find_account(email: str, path: Path) -> dict:
    from common.account_store import find_account_record
    return find_account_record(email, path)


def save_original_credentials(email: str, password: str, totp_secret: str, path: Path) -> None:
    """Saving user-supplied credentials does not count as verification."""
    from common.account_store import upsert_account_record
    record = find_account(email, path)
    if not record:
        raise ValueError("账号库没有这个邮箱的待处理记录")
    if not recovery_view(record)["recovery_pending"]:
        raise ValueError("该账号已完成，请勿覆盖已有凭据")
    secret = re.sub(r"\s+", "", totp_secret).upper().rstrip("=")
    try:
        decoded = base64.b32decode(secret + "=" * (-len(secret) % 8))
    except (ValueError, TypeError):
        raise ValueError("请输入原账号的 Base32 TOTP 密钥，不能填写六位动态验证码") from None
    if len(decoded) < 10 or not password.strip():
        raise ValueError("请填写原密码和完整 TOTP 密钥，不能填写六位动态验证码")
    record.update(password=password, totp_secret=secret, credentials_unverified=True, updated_at=now())
    upsert_account_record(record, path)


def recover_account(cfg: dict, email: str, accounts_path: Path, *, stop_check: Callable[[], bool],
                    pause_check: Callable[[], bool], task_event: Callable) -> dict | None:
    """One bounded recovery, using the existing verified login/repair paths."""
    from common.account_activity import account_operation
    from common.account_store import upsert_account_record
    from common.mailbox_pickup_health import MailboxCodeTimeoutSuspended, is_mailbox_code_timeout
    from common.registration_traffic import TRAFFIC_SINK, RegistrationMetrics
    from proxy_util import is_proxy_transport_error, next_proxy, proxy_brief
    from register.protocol import (
        PasswordResetRequired,
        _validate_protocol_account_result,
        login_with_password_totp_one,
        repair_security_one,
    )
    from register.protocol_runtime import ProtocolRuntimeSettings
    from register.scheduling import process_proxy_slot
    from register.sessions import JobCancelled

    # Do not retain an account snapshot while queued for a proxy or for another
    # operation on the same email.  The authoritative record is loaded only
    # after both gates have been acquired.
    record: dict = {}
    validation_error: ValueError | None = None

    metrics = RegistrationMetrics(feature="account_recovery")
    token = TRAFFIC_SINK.set(metrics)

    def stopped() -> bool:
        while pause_check() and not stop_check():
            time.sleep(0.2)
        return stop_check()

    def event(index: int, status: str | None = None, **fields) -> None:
        # The worker's final event precedes local validation/persistence.
        fields = {key: value for key, value in fields.items() if key in {"email", "proxy", "step", "error"}}
        for key in ("step", "error"):
            if key in fields:
                fields[key] = safe_error(fields[key], record)
        task_event(index, "running" if status in {"success", "failed"} else status, **fields)

    def defer_pickup(error: Any, *, network_attempted: bool) -> dict:
        reason = safe_error(error, record)
        if network_attempted:
            task_event(
                1,
                "failed",
                email=email,
                error=reason,
                step="验证码已发送但收码超时，本次计入补全机会",
                registration_metrics=metrics.snapshot(),
            )
        else:
            task_event(
                1,
                "queued",
                email=email,
                step="邮箱已隔离在「收码超时」，等待本账号的下一次限时复查",
                registration_metrics=metrics.snapshot(),
            )
        return {
            "recovery_outcome": (
                "mailbox_code_timeout" if network_attempted else "mailbox_quarantined"
            ),
            "network_attempted": network_attempted,
            "error": reason,
        }

    task_event(1, "running", email=email, step="继续补全原账号，不重新注册邮箱")
    try:
        proxy_cfg = cfg.get("proxy") or {}
        proxy = next_proxy(proxy_cfg)
        if proxy_cfg.get("enabled") and not proxy:
            raise ValueError("当前代理已启用但没有可用线路，请先检查代理设置")
        task_event(1, "running", email=email, proxy=proxy_brief(proxy))
        with process_proxy_slot(
            proxy,
            stop_check=stopped,
            on_wait=lambda: task_event(
                1,
                "queued",
                email=email,
                step="等待当前代理空闲；主注册与后台任务不会同时占用同一节点",
            ),
        ):
            with account_operation(
                email,
                stop_check=stopped,
                on_wait=lambda: task_event(
                    1,
                    "queued",
                    email=email,
                    step="等待该邮箱的另一项操作完成，避免重复补全或覆盖账号资料",
                ),
            ):
                record = find_account(email, accounts_path)
                if not record:
                    validation_error = ValueError("没有找到待处理账号")
                    raise validation_error
                view = recovery_view(record)
                if not view["recovery_pending"]:
                    task_event(1, "success", email=email, step="该账号已由另一项任务补全，已读取最新结果")
                    return record
                if not view["can_continue"]:
                    validation_error = ValueError(view["recovery_hint"] or "该记录当前不能自动继续")
                    raise validation_error

                registration_cfg = (
                    cfg.get("registration")
                    if isinstance(cfg.get("registration"), dict)
                    else {}
                )
                recovery_mail_config = dict(
                    cfg.get("mail") if isinstance(cfg.get("mail"), dict) else {}
                )
                recovery_mail_config["wait_timeout"] = max(
                    10,
                    int(
                        registration_cfg.get("protocol_login_otp_timeout")
                        or registration_cfg.get("protocol_otp_timeout")
                        or recovery_mail_config.get("wait_timeout")
                        or 90
                    ),
                )
                recovery_mail_config["wait_chunk"] = max(
                    30,
                    min(
                        45,
                        int(
                            registration_cfg.get("protocol_otp_poll_chunk")
                            or 45
                        ),
                    ),
                )
                runtime = ProtocolRuntimeSettings.from_config(registration_cfg)
                runtime = runtime.with_deadline(time.monotonic() + runtime.account_timeout)
                kwargs = dict(proxy=proxy, proxy_config=proxy_cfg, mail_config=recovery_mail_config,
                              provider_type="icloud_api", stop_check=stopped, task_event=event,
                              protocol_runtime=runtime)

                def persist(update: dict) -> None:
                    require_original_identity(update, email)
                    record.update(update)
                    progress_fields = {
                        "access_token", "session_token", "account_id", "session",
                        "cookies", "password", "password_set", "totp_secret",
                        "mfa_enabled", "mfa_factor_id",
                    }
                    if any(update.get(key) for key in progress_fields):
                        record["registration_identity_required"] = False
                        record["identity_recovery_attempts"] = 0
                        record["recovery_proxy_failures"] = 0
                        record["recovery_disposition"] = ""
                        record["recovery_failure_kind"] = ""
                        record["recovery_recycled_at"] = ""
                        record["last_recovery_block_reason"] = ""
                        if "identity_verification_required" in str(record.get("security_completion_error") or "").lower():
                            record["security_completion_error"] = ""
                    record.update(registration_state="security_pending", updated_at=now())
                    upsert_account_record(dict(record), accounts_path)

                try:
                    # Some interrupted runs already persisted every required
                    # token and security field, then stopped before flipping
                    # registration_state to complete.  Validate those fields
                    # locally and close the row without spending a proxy or OTP
                    # transaction.
                    try:
                        _validate_protocol_account_result(record)
                    except RuntimeError:
                        pass
                    else:
                        require_original_identity(record, email)
                        record.update(
                            registration_state="complete",
                            health_status="unknown",
                            health_error="",
                            security_completion_error="",
                            credentials_unverified=False,
                            updated_at=now(),
                            security_completed_at=now(),
                            registration_profile_required=False,
                            registration_identity_required=False,
                            identity_recovery_attempts=0,
                            secondary_recovery_attempts=0,
                            recovery_proxy_failures=0,
                            recovery_disposition="",
                            recovery_failure_kind="",
                            recovery_recycled_at="",
                            last_recovery_block_reason="",
                            last_reauth_error="",
                            security_password_candidate="",
                            security_password_change_pending=False,
                            security_password_change_phase="",
                        )
                        upsert_account_record(record, accounts_path)
                        task_event(
                            1,
                            "success",
                            email=email,
                            step="已保存的账号字段完整，本地校验后直接完成",
                            registration_metrics=metrics.snapshot(),
                        )
                        return record
                    from mailbox_panel import prepare_icloud_account_recovery
                    timeout_attempts = max(
                        0,
                        int(record.get("secondary_recovery_attempts") or 0),
                    )
                    prepare_icloud_account_recovery(
                        cfg,
                        email,
                        str(record.get("provider_ref") or ""),
                        allow_timeout_retry=(
                            str(record.get("recovery_failure_kind") or "")
                            == "mailbox_code_timeout"
                            and 0 < timeout_attempts < MAX_SECONDARY_RECOVERY_ATTEMPTS
                        ),
                    )

                    # A password POST is deliberately sent only once. If its
                    # response was lost, first verify the durable candidate in
                    # a fresh login transaction instead of generating another
                    # password or replaying the POST.
                    candidate = str(
                        record.get("security_password_candidate") or ""
                    ).strip()
                    candidate_phase = str(
                        record.get("security_password_change_phase") or ""
                    ).strip().lower()
                    saved_password_error = str(
                        record.get("security_completion_error") or ""
                    ).lower()
                    if (
                        record.get("security_password_change_pending") is True
                        and candidate
                        and candidate_phase == "prepared"
                        and "password_already_used" in saved_password_error
                        and any(code in saved_password_error for code in (
                            "password_reset_http_400", "password_add_http_400",
                        ))
                    ):
                        # The previous password POST received a definite 400.
                        # A candidate-login probe can itself require a fresh
                        # email OTP and never reach the repair path, so discard
                        # this rejected candidate before that extra login.
                        persist({
                            "security_password_previous": str(
                                record.get("security_password_previous") or candidate
                            ),
                            "security_password_candidate": "",
                            "security_password_change_pending": False,
                            "security_password_change_phase": "rejected_reused",
                            "password_reset_required": True,
                        })
                        candidate = ""
                        candidate_phase = "rejected_reused"
                        task_event(
                            1, "running", email=email,
                            step="上次密码被明确拒绝重复使用，改用新密码继续补全",
                        )
                    if (
                        record.get("security_password_change_pending") is True
                        and candidate
                        and candidate_phase == "prepared"
                    ):
                        task_event(
                            1,
                            "running",
                            email=email,
                            step="核对上次密码提交结果；确认前不会重复改密",
                        )
                        candidate_errors: list[str] = []
                        candidate_result = login_with_password_totp_one(
                            1,
                            email=email,
                            password=candidate,
                            totp_secret=str(record.get("totp_secret") or ""),
                            error_sink=candidate_errors.append,
                            fingerprint=(
                                record.get("fingerprint")
                                if isinstance(record.get("fingerprint"), dict)
                                else None
                            ),
                            device_id=str(
                                record.get("protocol_initial_device_id")
                                or record.get("device_id")
                                or ""
                            ),
                            **kwargs,
                        )
                        if candidate_result:
                            method = str(
                                candidate_result.get("credential_login_method") or ""
                            ).strip().lower()
                            if method.startswith("password"):
                                persist({
                                    **candidate_result,
                                    "password": candidate,
                                    "password_set": True,
                                    "password_reset_required": False,
                                    "security_password_change_pending": False,
                                    "security_password_change_phase": "verified",
                                    "security_password_candidate": "",
                                    "security_password_previous": "",
                                    "password_verified_at": now(),
                                    "security_completion_error": "",
                                })
                                task_event(
                                    1,
                                    "running",
                                    email=email,
                                    step="上次提交的新密码已确认生效，继续补全 TOTP",
                                )
                            else:
                                # Email-only login proves the account identity,
                                # not the candidate password. Preserve the fresh
                                # session and wait out the mail-send cooldown;
                                # the next pass reuses the same candidate.
                                persist({
                                    **candidate_result,
                                    "security_password_change_phase": "retry_add",
                                    "password_reset_required": False,
                                    "security_completion_error": "candidate_password_not_verified",
                                })
                                task_event(
                                    1,
                                    "failed",
                                    email=email,
                                    step="已恢复原账号会话；等待发码间隔后补设密码，本次不计失败",
                                )
                                return {
                                    "recovery_outcome": "no_attempt",
                                    "recovery_retry_kind": "no_attempt",
                                    "retry_after": 125,
                                    "error": "candidate_password_not_verified",
                                }
                        else:
                            candidate_error = candidate_errors[-1] if candidate_errors else "候选密码核对未完成"
                            if _password_login_explicitly_rejected(candidate_error):
                                persist({
                                    "password_reset_required": True,
                                    "security_password_change_pending": False,
                                    "security_password_change_phase": "rejected",
                                    "security_password_candidate": "",
                                })
                                task_event(
                                    1,
                                    "running",
                                    email=email,
                                    step="服务端已明确拒绝上次候选密码，切换独立密码重置事务",
                                )
                            elif is_proxy_transport_error(RuntimeError(candidate_error)):
                                return {
                                    "recovery_outcome": "proxy_transport",
                                    "recovery_retry_kind": "proxy_transport",
                                    "error": safe_error(candidate_error, record),
                                }
                            elif any(marker in candidate_error.lower() for marker in (
                                "missing_mfa_secret",
                                "identity_verification_required",
                                "profile_information_required",
                            )):
                                raise RuntimeError(candidate_error)
                            else:
                                task_event(
                                    1,
                                    "failed",
                                    email=email,
                                    error=safe_error(candidate_error, record),
                                    step="上次改密结果仍无法确认；保留新旧凭据并延后复核，本次不计失败",
                                )
                                return {
                                    "recovery_outcome": "no_attempt",
                                    "recovery_retry_kind": "no_attempt",
                                    "retry_after": 600,
                                    "error": safe_error(candidate_error, record),
                                }

                    original_password = str(record.get("password") or "").strip()

                    def password_checkpoint(candidate_password: str, phase: str) -> None:
                        update = {
                            "security_password_candidate": candidate_password,
                            "security_password_previous": str(
                                record.get("security_password_previous")
                                or original_password
                            ),
                            "security_password_change_pending": True,
                            "security_password_change_phase": phase,
                            # The prior error belongs to the prior candidate.
                            # A crash after this checkpoint must reconcile the
                            # new candidate instead of discarding it as reused.
                            "security_completion_error": "",
                        }
                        if phase == "submitted":
                            update.update(
                                password=candidate_password,
                                password_set=True,
                                password_reset_required=False,
                                password_verified_at="",
                                security_completion_error="",
                                last_reauth_error="",
                            )
                        persist(update)

                    if (record.get("password") and record.get("totp_secret")
                            and record.get("mfa_enabled") is True
                            and not record.get("mfa_enrollment_pending")):
                        failures = []
                        result = login_with_password_totp_one(
                            1,
                            email=email,
                            password=record["password"],
                            totp_secret=record["totp_secret"],
                            probe_health=True,
                            error_sink=failures.append,
                            **kwargs,
                        )
                        if not result:
                            raise RuntimeError(failures[-1] if failures else "原账号登录未成功，请检查原凭据")
                        _validate_protocol_account_result(result, require_security_fields=False)
                        persist({**result, "password_set": True, "mfa_enabled": True})
                    else:
                        direct_password_reset = _record_requires_direct_password_reset(record)
                        try:
                            result = repair_security_one(
                                1,
                                account=dict(record),
                                partial_sink=persist,
                                probe_health=True,
                                password_checkpoint=password_checkpoint,
                                verify_reset_login=False,
                                direct_password_reset=direct_password_reset,
                                password_add_only=(
                                    not direct_password_reset
                                    and (
                                        not str(record.get("password") or "").strip()
                                        or record.get("password_set") is not True
                                    )
                                ),
                                **kwargs,
                            )
                        except PasswordResetRequired as error:
                            reason = safe_error(error, record)
                            persist({
                                "password_reset_required": True,
                                "security_completion_error": reason,
                            })
                            task_event(
                                1,
                                "failed",
                                email=email,
                                error=reason,
                                step="已确认账号存在旧密码；下轮使用独立重置事务，本次不计失败",
                            )
                            return {
                                "recovery_outcome": "no_attempt",
                                "recovery_retry_kind": "no_attempt",
                                "retry_after": 125,
                                "error": reason,
                            }
                        persist(result)
                    _validate_protocol_account_result(record)
                    require_original_identity(record, email)
                    if stopped():
                        raise JobCancelled("已停止，已完成的补全步骤已保存")
                    record.update(registration_state="complete",
                                  health_status=str(result.get("health_status") or "unknown"),
                                  health_error=str(result.get("health_error") or ""),
                                  health_probe_error=str(result.get("health_probe_error") or ""),
                                  health_checked_at=str(result.get("health_checked_at") or ""),
                                  security_completion_error="", credentials_unverified=False, updated_at=now(),
                                  security_completed_at=now(), last_recovery_metrics=metrics.snapshot(),
                                  registration_profile_required=False, registration_identity_required=False,
                                  identity_recovery_attempts=0, secondary_recovery_attempts=0,
                                  recovery_proxy_failures=0, recovery_disposition="",
                                  recovery_failure_kind="", recovery_recycled_at="",
                                  last_recovery_block_reason="",
                                   last_reauth_error="",
                                   security_password_candidate="",
                                  security_password_previous="",
                                   security_password_change_pending=False,
                                   security_password_change_phase="")
                    upsert_account_record(record, accounts_path)
                    task_event(1, "success", email=email, step="原账号验证和安全字段补全完成，已保存到账号库",
                               registration_metrics=metrics.snapshot())
                    return record
                except MailboxCodeTimeoutSuspended as error:
                    return defer_pickup(error, network_attempted=False)
                except JobCancelled as error:
                    reason = safe_error(error, record)
                    task_event(1, "cancelled", email=email, error=reason,
                               step="补全已停止，已完成的步骤仍保留",
                               registration_metrics=metrics.snapshot())
                    return None
                except Exception as error:
                    reason = safe_error(error, record)
                    error_text = str(error).lower()
                    if _account_permanently_deactivated(error):
                        record.update(
                            health_status="invalid",
                            health_error="account_deactivated",
                            security_completion_error=reason,
                            last_recovery_block_reason="account_deactivated",
                            updated_at=now(),
                            last_recovery_metrics=metrics.snapshot(),
                        )
                        upsert_account_record(record, accounts_path)
                        task_event(
                            1,
                            "failed",
                            email=email,
                            error=reason,
                            step="账号已确认删除或停用，不再重复占用补全工位",
                            registration_metrics=metrics.snapshot(),
                        )
                        return {
                            "recovery_outcome": "terminal_account",
                            "error": reason,
                        }
                    if official_identity_verification_required(error):
                        record.update(
                            registration_identity_required=True,
                            security_completion_error=reason,
                            last_recovery_block_reason="identity_verification_required",
                            recovery_failure_kind="identity_verification_required",
                            recovery_disposition="recycle_pending",
                            recovery_next_attempt_at=0,
                            updated_at=now(),
                            last_recovery_metrics=metrics.snapshot(),
                        )
                        upsert_account_record(record, accounts_path)
                        task_event(
                            1,
                            "failed",
                            email=email,
                            error=reason,
                            step="官方明确要求身份验证，已停止补全并转入安全回收流程",
                            registration_metrics=metrics.snapshot(),
                        )
                        return {
                            "recovery_outcome": "terminal_identity",
                            "error": reason,
                        }
                    transient_kind = _recovery_transient_failure_kind(error)
                    if is_proxy_transport_error(error) or transient_kind == "proxy_transport":
                        task_event(
                            1,
                            "failed",
                            email=email,
                            error=reason,
                            step="当前代理连接或边缘节点失败，副线程将立即轮换下一节点",
                            registration_metrics=metrics.snapshot(),
                        )
                        return {
                            "recovery_outcome": "proxy_transport",
                            "recovery_retry_kind": "proxy_transport",
                            "error": reason,
                        }
                    if transient_kind == "no_attempt":
                        task_event(
                            1,
                            "failed",
                            email=email,
                            error=reason,
                            step="认证事务或服务端暂时不可用，延后重试且不占补全次数",
                            registration_metrics=metrics.snapshot(),
                        )
                        return {
                            "recovery_outcome": "no_attempt",
                            "recovery_retry_kind": "no_attempt",
                            "retry_after": 180,
                            "error": reason,
                        }
                    if _recovery_prerequisite_temporarily_unavailable(error):
                        task_event(
                            1,
                            "failed",
                            email=email,
                            error=reason,
                            step="邮箱取件槽位暂时不可用，稍后重试且不占补全次数",
                            registration_metrics=metrics.snapshot(),
                        )
                        return {
                            "recovery_outcome": "no_attempt",
                            "recovery_retry_kind": "no_attempt",
                            "error": reason,
                        }
                    if is_mailbox_code_timeout(error):
                        from mailbox_panel import quarantine_icloud_recovery_timeout
                        try:
                            isolated = quarantine_icloud_recovery_timeout(
                                cfg, email, str(record.get("provider_ref") or ""), error,
                            )
                        except (OSError, ValueError):
                            task_event(1, "queued", email=email, step="收码超时，暂无法保存隔离状态，保留账号")
                            return {"recovery_outcome": "no_attempt", "error": reason}
                        if isolated:
                            return defer_pickup(error, network_attempted=True)
                    if (
                        "password_already_used" in error_text
                        and any(code in error_text for code in (
                            "password_reset_http_400", "password_add_http_400",
                        ))
                        and record.get("security_password_change_pending") is True
                        and str(record.get("security_password_change_phase") or "").strip().lower() == "prepared"
                        and str(record.get("security_password_candidate") or "").strip()
                    ):
                        # The provider explicitly rejected this candidate; it
                        # was not an ambiguous/lost password POST. Retrying it
                        # every ten minutes can never finish the account.
                        rejected = str(record["security_password_candidate"])
                        record.update(
                            security_password_previous=str(
                                record.get("security_password_previous") or rejected
                            ),
                            security_password_candidate="",
                            security_password_change_pending=False,
                            security_password_change_phase="rejected_reused",
                            password_reset_required=True,
                            security_completion_error=reason,
                            updated_at=now(),
                            last_recovery_metrics=metrics.snapshot(),
                        )
                        upsert_account_record(record, accounts_path)
                        task_event(
                            1, "failed", email=email, error=reason,
                            step="服务端拒绝重复密码；已保留旧候选，下次改用新密码补全",
                            registration_metrics=metrics.snapshot(),
                        )
                        return {
                            "recovery_outcome": "effective_failure",
                            "error": reason,
                        }
                    if (
                        record.get("security_password_change_pending") is True
                        and str(
                            record.get("security_password_change_phase") or ""
                        ).strip().lower() == "prepared"
                    ):
                        record.update(
                            security_completion_error=reason,
                            updated_at=now(),
                            last_recovery_metrics=metrics.snapshot(),
                        )
                        upsert_account_record(record, accounts_path)
                        task_event(
                            1,
                            "failed",
                            email=email,
                            error=reason,
                            step="密码提交结果待核对；已保留候选凭据并延后复查，本次不计失败",
                            registration_metrics=metrics.snapshot(),
                        )
                        return {
                            "recovery_outcome": "no_attempt",
                            "recovery_retry_kind": "no_attempt",
                            "retry_after": 600,
                            "error": reason,
                        }
                    recovery_block_reason = ""
                    if any(marker in str(error).lower() for marker in
                           ("existing_account_mfa", "mfa_secret_missing", "mfa_already_enabled_without")):
                        record.update(registration_recovery_kind="existing_mfa", mfa_enabled=True)
                    if "registration_profile_information_required" in error_text:
                        record["registration_profile_required"] = True
                        record["registration_identity_required"] = False
                        record["identity_recovery_attempts"] = 0
                        recovery_block_reason = "profile_information_required"
                    elif "identity_verification_required" in error_text:
                        record["registration_identity_required"] = True
                        recovery_block_reason = "identity_verification_required"
                    elif _error_proves_identity_gate_passed(error):
                        record["registration_identity_required"] = False
                        record["identity_recovery_attempts"] = 0
                    record.update(security_completion_error=reason, updated_at=now(),
                                  last_recovery_block_reason=recovery_block_reason,
                                  last_recovery_metrics=metrics.snapshot())
                    # Failure never releases this identity into the new-registration pool.
                    upsert_account_record(record, accounts_path)
                    updated_view = recovery_view(record)
                    task_event(1, "failed", email=email, error=reason,
                               step=(updated_view["recovery_label"] if not updated_view["can_continue"]
                                     else "已保存补全进度，稍后继续核实原地址"),
                               registration_metrics=metrics.snapshot())
                    return None
    except Exception as error:
        if error is validation_error:
            raise
        reason = safe_error(error, record)
        no_proxy = "当前代理已启用但没有可用线路" in str(error)
        if is_proxy_transport_error(error) or no_proxy:
            task_event(
                1,
                "failed",
                email=email,
                error=reason,
                step=(
                    "代理池当前没有可用线路，副线程稍后重试"
                    if no_proxy
                    else "当前代理连接失败，副线程将立即轮换下一节点"
                ),
                registration_metrics=metrics.snapshot(),
            )
            return {
                "recovery_outcome": "no_attempt" if no_proxy else "proxy_transport",
                "recovery_retry_kind": "no_attempt" if no_proxy else "proxy_transport",
                "error": reason,
            }
        task_event(1, "cancelled" if isinstance(error, JobCancelled) else "failed", email=email,
                   error=reason,
                   step=("补全已停止，未改写排队前的账号资料" if isinstance(error, JobCancelled)
                         else "本轮补全未开始，请检查代理设置后重试"),
                   registration_metrics=metrics.snapshot())
        return None
    finally:
        TRAFFIC_SINK.reset(token)
