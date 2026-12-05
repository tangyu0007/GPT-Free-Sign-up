# -*- coding: utf-8 -*-
"""Lightweight, cancellable AT validation and silent renewal jobs."""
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
    AccountDeactivatedError,
    InvalidAccessTokenError,
    configured_health_proxy_candidates,
    probe_access_token,
    refresh_chatgpt_session_tokens,
    refresh_oauth_tokens,
)
from common.account_store import load_account_records_by_keys, upsert_account_records
from common.memory_release import release_process_memory


TOKEN_CHECK_DEFAULT_CONCURRENCY = 200
TOKEN_CHECK_MAX_CONCURRENCY = 200
TOKEN_CHECK_TIMEOUT_SECONDS = 12.0
TOKEN_SESSION_REFRESH_TIMEOUT_SECONDS = 12.0
TOKEN_OAUTH_REFRESH_TIMEOUT_SECONDS = 18.0
TOKEN_LOAD_BATCH_SIZE = 500
TOKEN_WRITE_BATCH_SIZE = 25


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _route_for(
    record: dict[str, Any], email: str, proxy_candidates: list[str],
) -> str:
    if proxy_candidates:
        index = sum(email.encode("utf-8", "ignore")) % len(proxy_candidates)
        return str(proxy_candidates[index] or "").strip()
    return str(record.get("proxy") or "").strip()


class AccountTokenJobs:
    def __init__(self, *, path, max_records: int = 5):
        self.path = path
        self.lock = threading.RLock()
        self.jobs: dict[str, dict[str, Any]] = {}
        self.stop_events: dict[str, threading.Event] = {}
        self.active_job_id = ""
        self.max_records = max(1, int(max_records))

    def _prune_jobs_locked(self) -> None:
        removable = [
            job_id for job_id, item in self.jobs.items()
            if job_id != self.active_job_id
            and item.get("status") in {"completed", "stopped", "failed"}
        ]
        while len(self.jobs) > self.max_records and removable:
            self.jobs.pop(removable.pop(0), None)

    @staticmethod
    def _snapshot(job: dict[str, Any]) -> dict[str, Any]:
        value = {
            key: copy.deepcopy(item)
            for key, item in job.items()
            if key != "items"
        }
        value["items"] = list(copy.deepcopy(job.get("items") or ()))
        value["done"] = max(
            int(value.get("done") or 0),
            int(value.get("processed") or 0),
        )
        return value

    def start(
        self, candidates, *, concurrency: int = TOKEN_CHECK_DEFAULT_CONCURRENCY,
    ) -> dict[str, Any]:
        selected = [
            {
                "key": str(item.get("key") or "").strip(),
                "email": str(item.get("email") or "").strip().lower(),
            }
            for item in candidates
            if isinstance(item, dict) and str(item.get("key") or "").strip()
        ]
        if not selected:
            raise ValueError("当前筛选范围没有可检测 AT 的账号")
        with self.lock:
            active = self.jobs.get(self.active_job_id)
            if active and active.get("status") in {"queued", "running", "stopping"}:
                raise RuntimeError("已有 AT 检测任务正在运行")
            job_id = uuid.uuid4().hex
            job = {
                "job_id": job_id,
                "status": "queued",
                "stage": "AT 检测排队中",
                "total": len(selected),
                "done": 0,
                "processed": 0,
                "valid": 0,
                "repaired": 0,
                "reauth_required": 0,
                "deactivated": 0,
                "error": 0,
                "missing": 0,
                "failed": 0,
                "stopped": 0,
                "concurrency": max(
                    1,
                    min(TOKEN_CHECK_MAX_CONCURRENCY, int(concurrency or 1)),
                ),
                "created_at": _now(),
                "started_at": "",
                "finished_at": "",
                "items": deque(maxlen=500),
            }
            self.jobs[job_id] = job
            self.active_job_id = job_id
            self._prune_jobs_locked()
            event = threading.Event()
            self.stop_events[job_id] = event
            threading.Thread(
                target=self._run,
                args=(job_id, selected, event),
                daemon=True,
                name=f"account-token-{job_id[:8]}",
            ).start()
            return self._snapshot(job)

    @staticmethod
    def _valid_fields(
        record: dict[str, Any], *, repaired: bool,
    ) -> dict[str, Any]:
        checked_at = _now()
        current = dict(record)
        current.update(
            access_token_status="repaired" if repaired else "valid",
            access_token_checked_at=checked_at,
            access_token_error="",
            last_token_refresh_error="",
            status="正常",
            health_status="alive",
            health_checked_at=checked_at,
            health_error="",
            health_probe_error="",
            reauth_blocked_reason="",
            updated_at=checked_at,
        )
        return current

    @staticmethod
    def _reauth_fields(record: dict[str, Any], error: BaseException) -> dict[str, Any]:
        checked_at = _now()
        message = str(error or "AT 已失效，静默续期失败")[:300]
        current = dict(record)
        current.update(
            access_token_status="reauth_required",
            access_token_checked_at=checked_at,
            access_token_error=message,
            last_token_refresh_failed_at=checked_at,
            last_token_refresh_error=message,
            status="异常",
            health_status="reauth_required",
            health_checked_at=checked_at,
            health_error="AT 已失效；Session / Refresh Token 无法静默续期，需重新登录",
            health_probe_error="",
            updated_at=checked_at,
        )
        return current

    @staticmethod
    def _deactivated_fields(record: dict[str, Any], error: BaseException) -> dict[str, Any]:
        checked_at = _now()
        message = str(error or "账号已停用")[:300]
        current = dict(record)
        current.update(
            access_token_status="deactivated",
            access_token_checked_at=checked_at,
            access_token_error=message,
            status="已封号",
            health_status="invalid",
            health_checked_at=checked_at,
            health_error=message,
            health_probe_error="",
            reauth_blocked_reason="account_deactivated",
            last_invalid_at=checked_at,
            updated_at=checked_at,
        )
        return current

    @staticmethod
    def _error_fields(record: dict[str, Any], error: BaseException) -> dict[str, Any]:
        checked_at = _now()
        current = dict(record)
        current.update(
            access_token_status="error",
            access_token_checked_at=checked_at,
            access_token_error=str(error or "AT 检测异常")[:300],
            updated_at=checked_at,
        )
        return current

    def _run(
        self,
        job_id: str,
        candidates: list[dict[str, str]],
        stop_event: threading.Event,
    ) -> None:
        with self.lock:
            job = self.jobs.get(job_id)
            if not job:
                return
            job.update(status="running", stage="AT 检测运行中", started_at=_now())
            concurrency = int(job["concurrency"])

        proxy_candidates = configured_health_proxy_candidates()

        def run_one(candidate, record):
            email = candidate["email"]
            if stop_event.is_set():
                return "stopped", email, "任务已停止", None
            if not record:
                return "missing", email, "账号已不存在", None
            current = dict(record)
            route = _route_for(current, email, proxy_candidates)
            try:
                probe_access_token(
                    current, proxy=route, timeout=TOKEN_CHECK_TIMEOUT_SECONDS,
                )
                return "valid", email, "", self._valid_fields(current, repaired=False)
            except AccountDeactivatedError as error:
                return "deactivated", email, str(error)[:300], self._deactivated_fields(current, error)
            except InvalidAccessTokenError as invalid_error:
                last_error: BaseException = invalid_error
                attempts = []
                if current.get("session_token"):
                    attempts.append((
                        "Session",
                        lambda: refresh_chatgpt_session_tokens(
                            {**current, "proxy": route}, force=True,
                            timeout=TOKEN_SESSION_REFRESH_TIMEOUT_SECONDS,
                        ),
                    ))
                if current.get("refresh_token"):
                    attempts.append((
                        "Refresh Token",
                        lambda: refresh_oauth_tokens(
                            {**current, "proxy": route}, force=True,
                            timeout=TOKEN_OAUTH_REFRESH_TIMEOUT_SECONDS,
                        ),
                    ))
                for _label, renew in attempts:
                    if stop_event.is_set():
                        return "stopped", email, "任务已停止", None
                    try:
                        renewed = dict(renew())
                        renewed.pop("proxy", None)
                        current.update(renewed)
                        probe_access_token(
                            current, proxy=route, timeout=TOKEN_CHECK_TIMEOUT_SECONDS,
                        )
                        return "repaired", email, "", self._valid_fields(current, repaired=True)
                    except AccountDeactivatedError as error:
                        return "deactivated", email, str(error)[:300], self._deactivated_fields(current, error)
                    except Exception as error:  # noqa: BLE001
                        last_error = error
                return (
                    "reauth_required", email, str(last_error)[:300],
                    self._reauth_fields(current, last_error),
                )
            except Exception as error:  # noqa: BLE001
                return "error", email, str(error)[:300], self._error_fields(current, error)

        def apply_result(bucket: str, email: str, error: str) -> None:
            with self.lock:
                current = self.jobs.get(job_id)
                if not current:
                    return
                current["done"] += 1
                if bucket in current:
                    current[bucket] += 1
                current["items"].append({
                    "email": email,
                    "status": bucket,
                    "error": error,
                })

        def flush_results(pending) -> None:
            if not pending:
                return
            try:
                upsert_account_records(
                    (item[3] for item in pending),
                    self.path,
                    include_records=False,
                )
            except Exception as persist_error:  # noqa: BLE001
                message = str(persist_error)[:300]
                for _bucket, email, _error, _record in pending:
                    apply_result("failed", email, message)
            else:
                for bucket, email, error, _record in pending:
                    apply_result(bucket, email, error)
            pending.clear()

        def collect_future(future, pending_writes) -> None:
            bucket, email, error, checked = future.result()
            with self.lock:
                current = self.jobs.get(job_id)
                if current:
                    current["processed"] = int(current.get("processed") or 0) + 1
            if checked is None:
                apply_result(bucket, email, error)
                return
            pending_writes.append((bucket, email, error, checked))
            if len(pending_writes) >= TOKEN_WRITE_BATCH_SIZE:
                flush_results(pending_writes)

        run_error = ""
        try:
            with ThreadPoolExecutor(
                max_workers=min(concurrency, len(candidates)),
                thread_name_prefix="account-token",
            ) as pool:
                pending_writes = []
                pending_futures = set()
                low_water = max(concurrency * 2, TOKEN_LOAD_BATCH_SIZE // 2)
                for start in range(0, len(candidates), TOKEN_LOAD_BATCH_SIZE):
                    if stop_event.is_set():
                        break
                    chunk = candidates[start:start + TOKEN_LOAD_BATCH_SIZE]
                    records = load_account_records_by_keys(
                        (candidate["key"] for candidate in chunk), self.path,
                    )
                    pending_futures.update(
                        pool.submit(run_one, candidate, records.get(candidate["key"]))
                        for candidate in chunk
                    )
                    records.clear()
                    while len(pending_futures) > low_water:
                        finished, pending_futures = wait(
                            pending_futures, return_when=FIRST_COMPLETED,
                        )
                        for future in finished:
                            collect_future(future, pending_writes)
                while pending_futures:
                    finished, pending_futures = wait(
                        pending_futures, return_when=FIRST_COMPLETED,
                    )
                    for future in finished:
                        collect_future(future, pending_writes)
                flush_results(pending_writes)
        except Exception as error:  # noqa: BLE001
            run_error = str(error)[:300]
        finally:
            with self.lock:
                job = self.jobs.get(job_id)
                if job:
                    job["status"] = (
                        "stopped" if stop_event.is_set()
                        else "failed" if run_error else "completed"
                    )
                    job["stage"] = (
                        "AT 检测已停止" if stop_event.is_set()
                        else "AT 检测失败" if run_error else "AT 检测完成"
                    )
                    if run_error:
                        job["failure_message"] = run_error
                    job["finished_at"] = _now()
                    self._prune_jobs_locked()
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
            if job.get("status") in {"queued", "running"}:
                job.update(status="stopping", stage="正在停止 AT 检测")
            return self._snapshot(job)
