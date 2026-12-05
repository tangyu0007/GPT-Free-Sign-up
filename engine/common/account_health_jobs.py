# -*- coding: utf-8 -*-
"""Bounded, cancellable health checks for the account panel."""
from __future__ import annotations

import copy
import threading
import uuid
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from typing import Any

from common.account_health import check_account, configured_health_proxy_candidates
from common.account_plan_jobs import AccountRenewalContext
from common.account_store import load_account_records_by_keys, upsert_account_records
from common.memory_release import release_process_memory


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


_HEALTH_BUCKETS = {
    "alive", "limited", "invalid", "reauth_required", "error", "unknown",
    "registration_incomplete",
}
HEALTH_CHECK_DEFAULT_CONCURRENCY = 200
HEALTH_CHECK_MAX_CONCURRENCY = 200
HEALTH_LOAD_BATCH_SIZE = 500
HEALTH_WRITE_BATCH_SIZE = 25


class AccountHealthJobs:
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
        # Show each completed network check immediately while durable writes
        # remain batched.  Otherwise the panel appears to move 25 at a time.
        value["done"] = max(
            int(value.get("done") or 0),
            int(value.get("processed") or 0),
        )
        return value

    def start(
        self,
        candidates,
        *,
        concurrency: int = HEALTH_CHECK_DEFAULT_CONCURRENCY,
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
            raise ValueError("当前筛选范围没有可测活的账号")
        with self.lock:
            active = self.jobs.get(self.active_job_id)
            if active and active.get("status") in {"queued", "running", "stopping"}:
                raise RuntimeError("已有测活任务正在运行")
            job_id = uuid.uuid4().hex
            job = {
                "job_id": job_id,
                "status": "queued",
                "stage": "账号测活排队中",
                "total": len(selected),
                "done": 0,
                "processed": 0,
                "alive": 0,
                "limited": 0,
                "invalid": 0,
                "reauth_required": 0,
                "error": 0,
                "unknown": 0,
                "registration_incomplete": 0,
                "missing": 0,
                "failed": 0,
                "stopped": 0,
                "concurrency": max(
                    1,
                    min(HEALTH_CHECK_MAX_CONCURRENCY, int(concurrency or 1)),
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
                name=f"account-health-{job_id[:8]}",
            ).start()
            return self._snapshot(job)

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
            job.update(status="running", stage="账号测活运行中", started_at=_now())
            concurrency = int(job["concurrency"])
        def run_one(
            candidate: dict[str, str],
            record: dict[str, Any] | None,
        ) -> tuple[str, str, str, dict[str, Any] | None]:
            if stop_event.is_set():
                return "stopped", candidate["email"], "任务已停止", None
            if not record:
                return "missing", candidate["email"], "账号已不存在", None
            try:
                checked = check_account(
                    record,
                    persist=False,
                    path=self.path,
                    proxy_candidates=proxy_candidates,
                    stop_check=stop_event.is_set,
                    renewal_context=renewal_context,
                )
                state = str(checked.get("health_status") or "unknown").strip().lower()
                return (
                    state if state in _HEALTH_BUCKETS else "error",
                    candidate["email"],
                    str(
                        checked.get("health_error")
                        or checked.get("health_probe_error")
                        or ""
                    )[:300],
                    checked,
                )
            except Exception as error:  # noqa: BLE001
                return "failed", candidate["email"], str(error)[:300], None

        def apply_result(bucket: str, email: str, error: str) -> None:
            with self.lock:
                job = self.jobs.get(job_id)
                if not job:
                    return
                job["done"] += 1
                if bucket in job:
                    job[bucket] += 1
                job["items"].append({
                    "email": email,
                    "status": bucket,
                    "error": error,
                })

        def flush_results(
            pending: list[tuple[str, str, str, dict[str, Any]]],
        ) -> None:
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

        def mark_processed() -> None:
            with self.lock:
                current = self.jobs.get(job_id)
                if current:
                    current["processed"] = int(current.get("processed") or 0) + 1

        def collect_future(future, pending_writes) -> None:
            bucket, email, error, checked = future.result()
            mark_processed()
            if checked is None:
                apply_result(bucket, email, error)
                return
            pending_writes.append((bucket, email, error, checked))
            if len(pending_writes) >= HEALTH_WRITE_BATCH_SIZE:
                flush_results(pending_writes)

        run_error = ""
        try:
            proxy_candidates = configured_health_proxy_candidates()
            renewal_context = AccountRenewalContext(self.config_loader)
            with ThreadPoolExecutor(
                max_workers=min(concurrency, len(candidates)),
                thread_name_prefix="account-health",
            ) as pool:
                pending_writes: list[tuple[str, str, str, dict[str, Any]]] = []
                pending_futures = set()
                low_water = max(concurrency * 2, HEALTH_LOAD_BATCH_SIZE // 2)
                for start in range(0, len(candidates), HEALTH_LOAD_BATCH_SIZE):
                    if stop_event.is_set():
                        break
                    chunk = candidates[start : start + HEALTH_LOAD_BATCH_SIZE]
                    records = load_account_records_by_keys(
                        (candidate["key"] for candidate in chunk),
                        self.path,
                    )
                    pending_futures.update(
                        pool.submit(run_one, candidate, records.get(candidate["key"]))
                        for candidate in chunk
                    )
                    records.clear()
                    # Keep a rolling queue.  Loading the next 500 rows no
                    # longer waits for the slowest account in this batch.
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
                        "账号测活已停止" if stop_event.is_set()
                        else "账号测活失败" if run_error else "账号测活完成"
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
                job.update(status="stopping", stage="正在停止账号测活")
            return self._snapshot(job)
