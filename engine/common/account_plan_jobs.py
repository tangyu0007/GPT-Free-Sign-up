# -*- coding: utf-8 -*-
"""Cancellable plan detection for the account panel.

The plan probe reads the official ``accounts/check`` endpoint.  A successful
response therefore proves that the current (or freshly renewed) login session
is usable and must clear an older token-invalid health result.  Transport and
other inconclusive failures still leave the previous health state untouched.
"""
from __future__ import annotations

import copy
import threading
import time
import uuid
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from typing import Any

from common.account_health import (
    InvalidAccessTokenError,
    refresh_chatgpt_session_tokens,
    refresh_oauth_tokens,
)
from common.account_store import load_account_records_by_keys, upsert_account_records
from common.memory_release import release_process_memory
from common.trial_eligibility import check_trial_eligibility
from proxy_util import is_proxy_transport_error, rotate_proxy_node


PLAN_CHECK_DEFAULT_CONCURRENCY = 200
PLAN_CHECK_MAX_CONCURRENCY = 200
PLAN_CHECK_TIMEOUT_SECONDS = 15.0
PLAN_ACTIVE_STATUSES = {"preparing", "queued", "running", "stopping"}
PAID_PLANS = {"plus", "pro", "team", "business", "enterprise"}
PLAN_REAUTH_CONCURRENCY = 20
PLAN_LOAD_BATCH_SIZE = 500
PLAN_WRITE_BATCH_SIZE = 25
_PLAN_REAUTH_GATE = threading.BoundedSemaphore(value=PLAN_REAUTH_CONCURRENCY)


class AccountRenewalContext:
    """Resolve mailbox providers once, only if a detector needs credential login."""

    def __init__(self, config_loader=None):
        self.config_loader = config_loader
        self._lock = threading.Lock()
        self._loaded = False
        self._config: dict[str, Any] | None = None
        self._mailbox_providers: dict[str, str] | None = None

    def resolve(self) -> tuple[dict[str, Any], dict[str, str]]:
        with self._lock:
            if not self._loaded:
                from config_loader import load_config
                from register.protocol import _protocol_mailbox_provider_map

                try:
                    loaded = self.config_loader() if callable(self.config_loader) else load_config()
                except Exception:
                    loaded = load_config()
                self._config = loaded if isinstance(loaded, dict) else {}
                mail = self._config.get("mail")
                self._mailbox_providers = _protocol_mailbox_provider_map(
                    mail if isinstance(mail, dict) else {},
                )
                self._loaded = True
            return self._config or {}, self._mailbox_providers or {}


def _acquire_reauth_slot(*, stop_check=None) -> None:
    """Wait for a credential-login slot without making Stop unresponsive."""
    while True:
        if callable(stop_check) and stop_check():
            raise RuntimeError("套餐检测已停止")
        if _PLAN_REAUTH_GATE.acquire(timeout=0.25):
            if callable(stop_check) and stop_check():
                _PLAN_REAUTH_GATE.release()
                raise RuntimeError("套餐检测已停止")
            return


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _credential_relogin(
    record: dict[str, Any],
    proxy: str,
    *,
    stop_check=None,
    app_config: dict[str, Any] | None = None,
    mailbox_providers: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Mint a new session from the account's saved password and TOTP."""
    email = str(record.get("email") or "").strip()
    password = str(record.get("password") or "").strip()
    totp_secret = str(record.get("totp_secret") or "").strip()
    if not email or not password or not totp_secret:
        raise InvalidAccessTokenError("账号缺少密码或 2FA，无法重新登录")

    # Import lazily so normal plan checks stay lightweight and the common
    # package does not create an import cycle during application startup.
    from config_loader import load_config
    from register.protocol import (
        _account_fingerprint,
        _protocol_mailbox_provider_map,
        login_with_password_totp_one,
    )
    from register.protocol_runtime import ProtocolRuntimeSettings

    fingerprint = _account_fingerprint(record, proxy)
    device_id = str(record.get("device_id") or "").strip()
    app_config = app_config if isinstance(app_config, dict) else load_config()
    mail_config = dict(
        app_config.get("mail")
        if isinstance(app_config.get("mail"), dict)
        else {}
    )
    proxy_config = dict(
        app_config.get("proxy")
        if isinstance(app_config.get("proxy"), dict)
        else {}
    )
    registration_config = dict(
        app_config.get("registration")
        if isinstance(app_config.get("registration"), dict)
        else {}
    )
    mail_config["wait_timeout"] = max(
        10,
        int(
            registration_config.get("protocol_login_otp_timeout")
            or registration_config.get("protocol_otp_timeout")
            or mail_config.get("wait_timeout")
            or 90
        ),
    )
    mail_config["wait_chunk"] = max(
        30,
        min(
            45,
            int(
                registration_config.get("protocol_login_poll_chunk")
                or registration_config.get("protocol_otp_poll_chunk")
                or mail_config.get("wait_chunk")
                or 45
            ),
        ),
    )
    mail_config["request_timeout"] = max(
        15,
        int(mail_config.get("request_timeout") or 30),
    )
    mailbox_providers = (
        mailbox_providers
        if mailbox_providers is not None
        else _protocol_mailbox_provider_map(mail_config)
    )
    # Password + TOTP normally completes without reading the mailbox.  Do not
    # reject an old account merely because its original pickup credential is
    # no longer present in the current registration pool.  The login protocol
    # will request a mailbox only if the official flow actually returns an
    # email-verification step, and will then surface that precise failure.
    provider_type = mailbox_providers.get(email.lower()) or "auto"
    login_errors: list[str] = []

    def capture_error(detail: str) -> None:
        value = str(detail or "").strip()
        if value:
            login_errors.append(value[:300])

    _acquire_reauth_slot(stop_check=stop_check)
    try:
        # Waiting for another account to finish must not consume this
        # account's own protocol/login timeout budget.
        runtime = ProtocolRuntimeSettings.from_config(registration_config)
        runtime = runtime.with_deadline(time.monotonic() + runtime.account_timeout)
        renewed = login_with_password_totp_one(
            1,
            email=email,
            password=password,
            totp_secret=totp_secret,
            proxy=proxy,
            stop_check=stop_check,
            fingerprint=fingerprint,
            device_id=device_id,
            require_password_method=True,
            mail_config=mail_config,
            provider_type=provider_type,
            proxy_config=proxy_config,
            protocol_runtime=runtime,
            error_sink=capture_error,
            allow_quarantined_mailbox=True,
        )
    finally:
        _PLAN_REAUTH_GATE.release()
    if not isinstance(renewed, dict) or not renewed.get("access_token"):
        detail = login_errors[-1] if login_errors else "未取得新 AT"
        raise InvalidAccessTokenError(f"密码和 2FA 重新登录失败：{detail}")
    renewed = dict(renewed)
    renewed.pop("proxy", None)
    renewed.setdefault("fingerprint", dict(fingerprint))
    return {**record, **renewed}


def account_renewal_attempts(
    record: dict[str, Any],
    proxy: str,
    *,
    stop_check=None,
    app_config: dict[str, Any] | None = None,
    renewal_context: AccountRenewalContext | None = None,
):
    """Renew a rejected AT without mail before trying password/TOTP login.

    Callers use a valid AT directly.  Session and OAuth refresh requests are
    much smaller than a full login, which may also need an email code.
    """
    current = dict(record)
    if current.get("session_token"):
        yield "会话刷新", lambda: refresh_chatgpt_session_tokens(
            {**current, "proxy": proxy}, force=True,
        )
    if current.get("refresh_token"):
        yield "刷新令牌", lambda: refresh_oauth_tokens(
            {**current, "proxy": proxy}, force=True,
        )
    if current.get("password") and current.get("totp_secret"):
        mailbox_providers = None
        if renewal_context is not None:
            app_config, mailbox_providers = renewal_context.resolve()
        yield "密码+2FA重新登录", lambda: _credential_relogin(
            current,
            proxy,
            stop_check=stop_check,
            app_config=app_config,
            mailbox_providers=mailbox_providers,
        )


def detect_account_plan(
    record: dict[str, Any],
    *,
    stop_check=None,
    app_config: dict[str, Any] | None = None,
    progress=None,
    renewal_context: AccountRenewalContext | None = None,
) -> dict[str, Any]:
    """Read accounts/check and recover a revoked AT with saved credentials."""
    started = time.monotonic()
    current = dict(record)
    route = str(current.get("proxy") or "").strip()

    def notify(message: str) -> None:
        if callable(progress):
            progress(str(message or "")[:240])

    def query(proxy: str) -> dict[str, Any]:
        notify("正在读取官方账号套餐")
        return check_trial_eligibility(
            current,
            proxy=proxy,
            timeout=PLAN_CHECK_TIMEOUT_SECONDS,
            probe_coupons=False,
        )

    def query_with_renewal(proxy: str) -> dict[str, Any]:
        nonlocal current
        try:
            return query(proxy)
        except InvalidAccessTokenError as initial_error:
            last_error: BaseException = initial_error
            attempted: list[str] = []
            for label, renew in account_renewal_attempts(
                current,
                proxy,
                stop_check=stop_check,
                app_config=app_config,
                renewal_context=renewal_context,
            ):
                if callable(stop_check) and stop_check():
                    raise RuntimeError("套餐检测已停止")
                attempted.append(label)
                notify(f"AT 已失效，正在{label}")
                try:
                    refreshed = dict(renew())
                    refreshed.pop("proxy", None)
                    current.update(refreshed)
                except InvalidAccessTokenError as error:
                    last_error = error
                    continue
                except Exception as error:  # noqa: BLE001
                    last_error = error
                    continue
                try:
                    notify(f"{label}成功，正在复核套餐")
                    return query(proxy)
                except InvalidAccessTokenError as error:
                    last_error = error
                    continue
            methods = "、".join(attempted) if attempted else "无可用续期凭据"
            raise InvalidAccessTokenError(
                "AT 已失效；已尝试"
                f"{methods}，仍未取得有效登录会话：{str(last_error)[:180]}"
            ) from last_error

    try:
        result = query_with_renewal(route)
    except Exception as first_error:
        rotated = (
            rotate_proxy_node(route)
            if route and is_proxy_transport_error(first_error)
            else ""
        )
        if not rotated or rotated == route:
            raise
        notify("当前代理异常，正在更换线路复核套餐")
        result = query_with_renewal(rotated)

    checked_at = result.get("checked_at") or _now()
    plan = str(result.get("plan_type") or "unknown").strip().lower()
    active = result.get("has_active_subscription") is True
    deactivated = result.get("is_deactivated") is True
    if active and plan in {"", "unknown", "free"}:
        plan = "plus"
    current.update(
        plan_type=plan,
        subscription_is_active=active,
        subscription_checked_at=checked_at,
        subscription_source="accounts_check_v4",
        plan_checked_at=checked_at,
        plan_check_error="",
        plan_check_elapsed_seconds=round(time.monotonic() - started, 1),
        is_deactivated=deactivated,
        status="已封号" if deactivated else "正常",
        health_status="invalid" if deactivated else "alive",
        health_checked_at=checked_at,
        health_error=(
            "account_deactivated: account has been deleted or deactivated"
            if deactivated
            else ""
        ),
        health_probe_error="",
        reauth_blocked_reason="account_deactivated" if deactivated else "",
        updated_at=_now(),
    )
    if deactivated or plan not in PAID_PLANS:
        current.update(
            codex_5h_remaining_percent=None,
            codex_5h_reset_at="",
            codex_7d_remaining_percent=None,
            codex_7d_reset_at="",
            codex_usage_checked_at="",
            codex_usage_error="",
        )
    elif result.get("codex_usage_error"):
        # Keep the last successful reading and its timestamp.  The failure is
        # visible beside it, rather than erasing known 5H/7D values.
        current["codex_usage_error"] = str(result["codex_usage_error"])[:160]
    elif result.get("codex_usage_checked_at"):
        current.update(
            codex_5h_remaining_percent=result.get("codex_5h_remaining_percent"),
            codex_5h_reset_at=str(result.get("codex_5h_reset_at") or ""),
            codex_7d_remaining_percent=result.get("codex_7d_remaining_percent"),
            codex_7d_reset_at=str(result.get("codex_7d_reset_at") or ""),
            codex_usage_checked_at=str(result["codex_usage_checked_at"]),
            codex_usage_error="",
        )
    return current


class AccountPlanJobs:
    def __init__(self, *, path, max_records: int = 5, config_loader=None):
        self.path = path
        self.config_loader = config_loader
        self.lock = threading.RLock()
        self.jobs: dict[str, dict[str, Any]] = {}
        self.stop_events: dict[str, threading.Event] = {}
        self.active_job_id = ""
        self.max_records = max(1, int(max_records))

    @staticmethod
    def _select(candidates) -> list[dict[str, str]]:
        return [
            {
                "key": str(item.get("key") or "").strip(),
                "email": str(item.get("email") or "").strip().lower(),
            }
            for item in candidates
            if isinstance(item, dict) and str(item.get("key") or "").strip()
        ]

    def _snapshot(self, job: dict[str, Any]) -> dict[str, Any]:
        result = {key: copy.deepcopy(value) for key, value in job.items() if key != "items"}
        result["items"] = list(copy.deepcopy(job.get("items") or ()))
        # The network counter should advance for every finished account, even
        # while its result is waiting for the next batched SQLite transaction.
        result["done"] = max(int(result.get("done") or 0), int(result.get("processed") or 0))
        return result

    def _prune_locked(self) -> None:
        removable = [
            job_id for job_id, job in self.jobs.items()
            if job_id != self.active_job_id and job.get("status") in {"completed", "stopped", "failed"}
        ]
        while len(self.jobs) > self.max_records and removable:
            self.jobs.pop(removable.pop(0), None)

    def _create(self, *, status: str, stage: str, total: int, concurrency: int):
        with self.lock:
            active = self.jobs.get(self.active_job_id)
            if active and active.get("status") in PLAN_ACTIVE_STATUSES:
                raise RuntimeError("已有套餐检测任务正在运行")
            job_id = uuid.uuid4().hex
            job = {
                "job_id": job_id,
                "status": status,
                "stage": stage,
                "total": max(0, int(total)),
                "done": 0,
                "processed": 0,
                "plus": 0,
                "free": 0,
                "other": 0,
                "failed": 0,
                "missing": 0,
                "stopped": 0,
                "concurrency": max(1, min(PLAN_CHECK_MAX_CONCURRENCY, int(concurrency or 1))),
                "created_at": _now(),
                "started_at": "",
                "finished_at": "",
                "items": deque(maxlen=500),
            }
            self.jobs[job_id] = job
            self.active_job_id = job_id
            event = threading.Event()
            self.stop_events[job_id] = event
            self._prune_locked()
            return job, event

    def start(self, candidates, *, concurrency: int = PLAN_CHECK_DEFAULT_CONCURRENCY):
        selected = self._select(candidates)
        if not selected:
            raise ValueError("当前筛选范围没有可检测套餐的账号")
        job, event = self._create(
            status="queued", stage="套餐检测排队中", total=len(selected), concurrency=concurrency,
        )
        threading.Thread(
            target=self._run, args=(job["job_id"], selected, event), daemon=True,
            name=f"account-plan-{job['job_id'][:8]}",
        ).start()
        return self._snapshot(job)

    def start_from_loader(self, loader, *, concurrency: int = PLAN_CHECK_DEFAULT_CONCURRENCY):
        if not callable(loader):
            raise TypeError("loader must be callable")
        job, event = self._create(
            status="preparing", stage="正在读取当前筛选账号", total=0, concurrency=concurrency,
        )
        threading.Thread(
            target=self._prepare, args=(job["job_id"], loader, event), daemon=True,
            name=f"account-plan-prepare-{job['job_id'][:8]}",
        ).start()
        return self._snapshot(job)

    def _prepare(self, job_id, loader, event):
        try:
            selected = self._select(loader())
        except Exception as error:  # noqa: BLE001
            with self.lock:
                job = self.jobs.get(job_id)
                if job:
                    job.update(status="failed", stage="读取当前筛选账号失败", error=str(error)[:300], finished_at=_now())
                self.stop_events.pop(job_id, None)
            release_process_memory()
            return
        with self.lock:
            job = self.jobs.get(job_id)
            if not job:
                return
            if event.is_set():
                job.update(status="stopped", stage="套餐检测已停止", finished_at=_now())
                self.stop_events.pop(job_id, None)
                selected.clear()
                release_process_memory()
                return
            if not selected:
                job.update(status="failed", stage="当前筛选范围没有可检测套餐的账号", finished_at=_now())
                self.stop_events.pop(job_id, None)
                release_process_memory()
                return
            job.update(status="queued", stage="账号读取完成，准备检测套餐", total=len(selected))
        self._run(job_id, selected, event)

    def _run(self, job_id: str, candidates: list[dict[str, str]], event: threading.Event):
        with self.lock:
            job = self.jobs.get(job_id)
            if not job:
                return
            job.update(status="running", stage="套餐检测运行中", started_at=_now())
            concurrency = int(job["concurrency"])

        renewal_context = AccountRenewalContext(self.config_loader)

        def run_one(candidate, record):
            if event.is_set():
                return "stopped", candidate["email"], "", None
            if not record:
                return "missing", candidate["email"], "账号已不存在", None

            def update_progress(stage: str) -> None:
                with self.lock:
                    current_job = self.jobs.get(job_id)
                    if current_job and current_job.get("status") == "running":
                        current_job["stage"] = f"{candidate['email']}：{stage}"

            started = time.monotonic()
            try:
                checked = detect_account_plan(
                    record,
                    stop_check=event.is_set,
                    progress=update_progress,
                    renewal_context=renewal_context,
                )
                plan = str(checked.get("plan_type") or "unknown").lower()
                bucket = "plus" if plan == "plus" else "free" if plan == "free" else "other"
                return bucket, candidate["email"], "", checked
            except Exception as error:  # noqa: BLE001
                message = str(error)[:300]
                failed_record = dict(record)
                failed_record.update(
                    plan_checked_at=_now(),
                    plan_check_error=message,
                    plan_check_elapsed_seconds=round(time.monotonic() - started, 1),
                )
                # A failed probe must not erase the last confirmed PLUS plan
                # or health state, but it must remain visible after refresh.
                return "failed", candidate["email"], message, failed_record

        pending: list[tuple[str, str, str, dict[str, Any]]] = []

        def flush():
            if not pending:
                return
            records = [row[3] for row in pending]
            try:
                upsert_account_records(records, self.path, include_records=False)
            except Exception as error:  # noqa: BLE001
                message = str(error)[:300]
                rows = [("failed", email, message, None) for _bucket, email, _message, _record in pending]
            else:
                rows = list(pending)
            with self.lock:
                job = self.jobs.get(job_id)
                if job:
                    for bucket, email, error, _record in rows:
                        job["done"] += 1
                        job[bucket if bucket in job else "failed"] += 1
                        job["items"].append({
                            "email": email,
                            "status": bucket,
                            "error": error,
                            "elapsed_seconds": float(
                                (_record or {}).get("plan_check_elapsed_seconds") or 0
                            ),
                        })
            pending.clear()

        def collect_future(future) -> None:
            bucket, email, error, checked = future.result()
            with self.lock:
                current = self.jobs.get(job_id)
                if current:
                    current["processed"] = int(current.get("processed") or 0) + 1
            if checked is None:
                with self.lock:
                    current = self.jobs.get(job_id)
                    if current:
                        current["done"] += 1
                        current[bucket if bucket in current else "failed"] += 1
                        current["items"].append({"email": email, "status": bucket, "error": error})
                return
            pending.append((bucket, email, error, checked))
            if len(pending) >= PLAN_WRITE_BATCH_SIZE:
                flush()

        run_error = ""
        try:
            with ThreadPoolExecutor(
                max_workers=min(concurrency, len(candidates)),
                thread_name_prefix="account-plan",
            ) as pool:
                pending_futures = set()
                low_water = max(concurrency * 2, PLAN_LOAD_BATCH_SIZE // 2)
                for start in range(0, len(candidates), PLAN_LOAD_BATCH_SIZE):
                    if event.is_set():
                        break
                    chunk = candidates[start : start + PLAN_LOAD_BATCH_SIZE]
                    records = load_account_records_by_keys(
                        (candidate["key"] for candidate in chunk), self.path,
                    )
                    pending_futures.update(
                        pool.submit(run_one, candidate, records.get(candidate["key"]))
                        for candidate in chunk
                    )
                    records.clear()
                    # Keep the worker queue bounded while allowing the next
                    # SQLite batch to load before the slowest probe finishes.
                    while len(pending_futures) > low_water:
                        finished, pending_futures = wait(
                            pending_futures, return_when=FIRST_COMPLETED,
                        )
                        for future in finished:
                            collect_future(future)
                while pending_futures:
                    finished, pending_futures = wait(
                        pending_futures, return_when=FIRST_COMPLETED,
                    )
                    for future in finished:
                        collect_future(future)
                flush()
        except Exception as error:  # noqa: BLE001
            run_error = str(error)[:300]
        finally:
            with self.lock:
                job = self.jobs.get(job_id)
                if job:
                    job.update(
                        status=(
                            "stopped" if event.is_set()
                            else "failed" if run_error else "completed"
                        ),
                        stage=(
                            "套餐检测已停止" if event.is_set()
                            else "套餐检测失败" if run_error else "套餐检测完成"
                        ),
                        finished_at=_now(),
                    )
                    if run_error:
                        job["error"] = run_error
                    self._prune_locked()
                self.stop_events.pop(job_id, None)
            candidates.clear()
            release_process_memory()

    def active(self):
        with self.lock:
            job = self.jobs.get(self.active_job_id)
            return self._snapshot(job) if job else None

    def stop(self, job_id):
        with self.lock:
            job = self.jobs.get(str(job_id or ""))
            if not job:
                return None
            event = self.stop_events.get(str(job_id or ""))
            if event:
                event.set()
            if job.get("status") in {"preparing", "queued", "running"}:
                job.update(status="stopping", stage="正在停止套餐检测")
            return self._snapshot(job)
