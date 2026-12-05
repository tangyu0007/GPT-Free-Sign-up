# -*- coding: utf-8 -*-
"""Combined account health and offer checks with one accounts/check request."""
from __future__ import annotations

import copy
import threading
import uuid
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from typing import Any, Callable, Iterable

from common.account_health import check_account, configured_health_proxy_candidates
from common.account_plan_jobs import AccountRenewalContext
from common.account_store import load_account_records_by_keys, upsert_account_records
from common.memory_release import release_process_memory
from common.trial_eligibility import (
    check_trial_eligibility_from_account_info,
    status_fields,
)


COMBINED_CHECK_DEFAULT_CONCURRENCY = 200
COMBINED_CHECK_MAX_CONCURRENCY = 200
COMBINED_OFFER_TIMEOUT_SECONDS = 10.0
COMBINED_WRITE_BATCH_SIZE = 25
COMBINED_LOAD_BATCH_SIZE = 500
COMBINED_ACTIVE_STATUSES = {"preparing", "queued", "running", "stopping"}

_HEALTH_BUCKETS = {
    "alive", "limited", "invalid", "reauth_required", "error", "unknown",
    "registration_incomplete",
}
_OFFER_BUCKETS = {"eligible", "discount", "active", "ineligible", "unknown"}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class AccountCombinedJobs:
    """Run both checks while reusing health's accounts/check response."""

    def __init__(self, *, path, max_records: int = 5, config_loader=None):
        self.path = path
        self.config_loader = config_loader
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

    def _snapshot(self, job: dict[str, Any]) -> dict[str, Any]:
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

    @staticmethod
    def _select_candidates(candidates: Iterable[dict[str, Any]]) -> list[dict[str, str]]:
        return [
            {
                "key": str(item.get("key") or "").strip(),
                "email": str(item.get("email") or "").strip().lower(),
            }
            for item in candidates
            if isinstance(item, dict) and str(item.get("key") or "").strip()
        ]

    def _create_job(
        self,
        *,
        status: str,
        stage: str,
        total: int,
        concurrency: int,
    ) -> tuple[dict[str, Any], threading.Event]:
        with self.lock:
            active = self.jobs.get(self.active_job_id)
            if active and active.get("status") in COMBINED_ACTIVE_STATUSES:
                raise RuntimeError("已有测活+测优惠任务正在运行")
            job_id = uuid.uuid4().hex
            job = {
                "job_id": job_id,
                "status": status,
                "stage": stage,
                "total": max(0, int(total)),
                "done": 0,
                "processed": 0,
                "health_alive": 0,
                "health_limited": 0,
                "health_invalid": 0,
                "health_reauth_required": 0,
                "health_error": 0,
                "health_unknown": 0,
                "health_registration_incomplete": 0,
                "health_failed": 0,
                "offer_eligible": 0,
                "offer_discount": 0,
                "offer_active": 0,
                "offer_ineligible": 0,
                "offer_unknown": 0,
                "offer_failed": 0,
                "missing": 0,
                "stopped": 0,
                "concurrency": max(
                    1,
                    min(COMBINED_CHECK_MAX_CONCURRENCY, int(concurrency or 1)),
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
            return job, event

    def start(self, candidates, *, concurrency: int = COMBINED_CHECK_DEFAULT_CONCURRENCY) -> dict[str, Any]:
        selected = self._select_candidates(candidates)
        if not selected:
            raise ValueError("当前筛选范围没有可检测的账号")
        job, event = self._create_job(
            status="queued",
            stage="测活+测优惠排队中",
            total=len(selected),
            concurrency=concurrency,
        )
        with self.lock:
            threading.Thread(
                target=self._run,
                args=(job["job_id"], selected, event),
                daemon=True,
                name=f"account-combined-{job['job_id'][:8]}",
            ).start()
            return self._snapshot(job)

    def start_from_loader(
        self,
        loader: Callable[[], Iterable[dict[str, Any]]],
        *,
        concurrency: int = COMBINED_CHECK_DEFAULT_CONCURRENCY,
    ) -> dict[str, Any]:
        """Create the job before running a potentially slow filtered DB query."""
        if not callable(loader):
            raise TypeError("loader must be callable")
        job, event = self._create_job(
            status="preparing",
            stage="正在读取当前筛选账号",
            total=0,
            concurrency=concurrency,
        )
        with self.lock:
            threading.Thread(
                target=self._prepare,
                args=(job["job_id"], loader, event),
                daemon=True,
                name=f"account-combined-prepare-{job['job_id'][:8]}",
            ).start()
            return self._snapshot(job)

    def _prepare(
        self,
        job_id: str,
        loader: Callable[[], Iterable[dict[str, Any]]],
        stop_event: threading.Event,
    ) -> None:
        selected: list[dict[str, str]] = []
        try:
            selected = self._select_candidates(loader())
        except Exception as error:  # noqa: BLE001
            with self.lock:
                job = self.jobs.get(job_id)
                if job:
                    job.update(
                        status="stopped" if stop_event.is_set() else "failed",
                        stage=(
                            "测活+测优惠已停止"
                            if stop_event.is_set()
                            else "读取当前筛选账号失败"
                        ),
                        error=str(error)[:500],
                        finished_at=_now(),
                    )
                    self._prune_jobs_locked()
                self.stop_events.pop(job_id, None)
            release_process_memory()
            return

        with self.lock:
            job = self.jobs.get(job_id)
            if not job:
                selected.clear()
                self.stop_events.pop(job_id, None)
                return
            if stop_event.is_set():
                job.update(
                    status="stopped",
                    stage="测活+测优惠已停止",
                    finished_at=_now(),
                )
                selected.clear()
                self.stop_events.pop(job_id, None)
                self._prune_jobs_locked()
                release_process_memory()
                return
            if not selected:
                job.update(
                    status="failed",
                    stage="当前筛选范围没有可检测的账号",
                    error="当前筛选范围没有可检测的账号",
                    finished_at=_now(),
                )
                self.stop_events.pop(job_id, None)
                self._prune_jobs_locked()
                release_process_memory()
                return
            job.update(
                status="queued",
                stage="账号读取完成，准备开始检测",
                total=len(selected),
            )
        self._run(job_id, selected, stop_event)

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
            job.update(status="running", stage="测活+测优惠运行中", started_at=_now())
            concurrency = int(job["concurrency"])
        def run_one(
            candidate: dict[str, str],
            record: dict[str, Any] | None,
        ) -> tuple[str, str, str, str, dict[str, Any] | None]:
            if stop_event.is_set():
                return "stopped", "stopped", candidate["email"], "任务已停止", None
            if not record:
                return "missing", "offer_failed", candidate["email"], "账号已不存在", None
            try:
                checked = check_account(
                    record,
                    persist=False,
                    path=self.path,
                    include_account_check_info=True,
                    proxy_candidates=proxy_candidates,
                    stop_check=stop_event.is_set,
                    renewal_context=renewal_context,
                )
            except Exception as error:  # noqa: BLE001
                return "health_failed", "offer_failed", candidate["email"], str(error)[:300], None

            account_info = checked.pop("_account_check_info", None)
            probe_proxy = str(checked.pop("_account_check_proxy", "") or "")
            health_state = str(checked.get("health_status") or "unknown").strip().lower()
            health_bucket = health_state if health_state in _HEALTH_BUCKETS else "error"
            offer_bucket = "offer_failed"
            error = ""
            if isinstance(account_info, dict) and account_info:
                try:
                    offer = check_trial_eligibility_from_account_info(
                        checked,
                        account_info,
                        proxy=probe_proxy,
                        timeout=COMBINED_OFFER_TIMEOUT_SECONDS,
                    )
                    checked.update(status_fields(offer))
                    offer_state = str(offer.get("eligibility_status") or "unknown").strip().lower()
                    offer_bucket = offer_state if offer_state in _OFFER_BUCKETS else "unknown"
                except Exception as offer_error:  # noqa: BLE001
                    error = str(offer_error)[:300]
            else:
                error = str(checked.get("health_error") or checked.get("health_probe_error") or "未取得账号信息")[:300]

            return health_bucket, offer_bucket, candidate["email"], error, checked

        def apply_result(
            health_bucket: str,
            offer_bucket: str,
            email: str,
            error: str,
        ) -> None:
            with self.lock:
                job = self.jobs.get(job_id)
                if not job:
                    return
                job["done"] += 1
                if health_bucket in {"missing", "stopped"}:
                    job[health_bucket] += 1
                else:
                    health_key = f"health_{health_bucket}"
                    job[health_key if health_key in job else "health_failed"] += 1
                if offer_bucket != "stopped":
                    offer_key = offer_bucket if offer_bucket.startswith("offer_") else f"offer_{offer_bucket}"
                    job[offer_key if offer_key in job else "offer_failed"] += 1
                job["items"].append({
                    "email": email,
                    "health_status": health_bucket,
                    "offer_status": offer_bucket.removeprefix("offer_"),
                    "error": error,
                })

        def flush_results(
            pending: list[tuple[str, str, str, str, dict[str, Any]]],
        ) -> None:
            if not pending:
                return
            try:
                upsert_account_records(
                    (item[4] for item in pending),
                    self.path,
                    include_records=False,
                )
            except Exception as persist_error:  # noqa: BLE001
                message = str(persist_error)[:300]
                for _health, _offer, email, _error, _record in pending:
                    apply_result("health_failed", "offer_failed", email, message)
            else:
                for health_bucket, offer_bucket, email, error, _record in pending:
                    apply_result(health_bucket, offer_bucket, email, error)
            pending.clear()

        def mark_processed() -> None:
            with self.lock:
                current = self.jobs.get(job_id)
                if current:
                    current["processed"] = int(current.get("processed") or 0) + 1

        def collect_future(future, pending_writes) -> None:
            health_bucket, offer_bucket, email, error, checked = future.result()
            mark_processed()
            if checked is None:
                apply_result(health_bucket, offer_bucket, email, error)
                return
            pending_writes.append((health_bucket, offer_bucket, email, error, checked))
            if len(pending_writes) >= COMBINED_WRITE_BATCH_SIZE:
                flush_results(pending_writes)

        run_error = ""
        try:
            proxy_candidates = configured_health_proxy_candidates()
            renewal_context = AccountRenewalContext(self.config_loader)
            with ThreadPoolExecutor(
                max_workers=min(concurrency, len(candidates)),
                thread_name_prefix="account-combined",
            ) as pool:
                pending_writes: list[tuple[str, str, str, str, dict[str, Any]]] = []
                pending_futures = set()
                low_water = max(concurrency * 2, COMBINED_LOAD_BATCH_SIZE // 2)
                for start in range(0, len(candidates), COMBINED_LOAD_BATCH_SIZE):
                    if stop_event.is_set():
                        break
                    chunk = candidates[start : start + COMBINED_LOAD_BATCH_SIZE]
                    records = load_account_records_by_keys(
                        (candidate["key"] for candidate in chunk),
                        self.path,
                    )
                    pending_futures.update(
                        pool.submit(run_one, candidate, records.get(candidate["key"]))
                        for candidate in chunk
                    )
                    records.clear()
                    while len(pending_futures) > low_water:
                        finished, pending_futures = wait(
                            pending_futures,
                            return_when=FIRST_COMPLETED,
                        )
                        for future in finished:
                            collect_future(future, pending_writes)
                while pending_futures:
                    finished, pending_futures = wait(
                        pending_futures,
                        return_when=FIRST_COMPLETED,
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
                        "测活+测优惠已停止" if stop_event.is_set()
                        else "测活+测优惠失败" if run_error else "测活+测优惠完成"
                    )
                    if run_error:
                        job["error"] = run_error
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
            if job.get("status") in {"preparing", "queued", "running"}:
                job.update(status="stopping", stage="正在停止测活+测优惠")
            return self._snapshot(job)
