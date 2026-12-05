# -*- coding: utf-8 -*-
"""Bounded, cancellable batch jobs for the account offer detector."""
from __future__ import annotations

import copy
import threading
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from typing import Any

from common.account_health import InvalidAccessTokenError
from common.account_plan_jobs import AccountRenewalContext, account_renewal_attempts
from common.account_store import (
    account_delete_key,
    load_account_records_by_keys,
    update_account_record_fields,
)
from common.memory_release import release_process_memory
from common.trial_eligibility import check_trial_eligibility, status_fields
from proxy_util import is_proxy_transport_error, rotate_proxy_node


OFFER_CHECK_TIMEOUT_SECONDS = 10.0
OFFER_CHECK_DEFAULT_CONCURRENCY = 200
OFFER_CHECK_MAX_CONCURRENCY = 200
OFFER_LOAD_BATCH_SIZE = 500
OFFER_WRITE_BATCH_SIZE = 25
_RENEWED_SESSION_FIELDS = (
    "access_token", "session_token", "refresh_token", "id_token",
    "expires_at", "account_id", "session", "browser_type",
    "tls_impersonate", "user_agent", "sec_ch_ua",
    "sec_ch_ua_full_version_list", "platform_version",
    "accept_language", "locale", "timezone", "timezone_offset_min",
    "fingerprint_country",
    "device_id", "protocol_screen", "protocol_hardware_concurrency",
    "protocol_device_memory", "protocol_platform", "protocol_webgl_vendor",
    "protocol_webgl_renderer", "protocol_device_pixel_ratio",
    "protocol_profile_id", "fingerprint",
)


def _failure_category(error: BaseException | str) -> str:
    text = str(error or "").strip().lower()
    if "curl: (97)" in text or "socks5 connection" in text or "proxy connect" in text:
        return "proxy_connection"
    if "curl: (28)" in text or "timed out" in text or "timeout" in text:
        return "timeout"
    if "token_invalidated" in text or "at 已失效" in text or "http 401" in text or "http_401" in text:
        return "invalid_at"
    if "429" in text or "rate_limit" in text:
        return "rate_limited"
    if "403" in text or "cf_blocked" in text:
        return "forbidden"
    if any(marker in text for marker in ("http_500", "http_502", "http_503", "http_504")):
        return "upstream_error"
    if "database" in text or "sqlite" in text or "locked" in text:
        return "local_storage"
    if "missing_accounts" in text or "invalid_json" in text:
        return "invalid_response"
    return "other"


def _failure_message(error: BaseException | str, category: str) -> str:
    messages = {
        "proxy_connection": "代理连接失败",
        "timeout": "请求超过 10 秒未返回",
        "invalid_at": "AT 失效，使用已保存凭据重登后仍失败",
        "rate_limited": "远端接口限流",
        "forbidden": "远端接口拒绝访问",
        "upstream_error": "远端服务异常",
        "local_storage": "本地账号状态保存失败",
        "invalid_response": "远端响应格式异常",
    }
    if category in messages:
        return messages[category]
    text = " ".join(str(error or "").strip().split())
    return text[:180] or "未分类异常"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class TrialEligibilityJobs:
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
        value = {key: copy.deepcopy(item) for key, item in job.items() if key != "items"}
        items = job.get("items") or []
        value["items_total"] = int(value.get("total") or 0)
        value["items"] = copy.deepcopy(items)
        value["done"] = max(
            int(value.get("done") or 0),
            int(value.get("processed") or 0),
        )
        return value

    def start(
        self,
        records,
        *,
        concurrency: int = OFFER_CHECK_DEFAULT_CONCURRENCY,
    ) -> dict[str, Any]:
        selected = []
        for record in records:
            if not isinstance(record, dict):
                continue
            key = str(record.get("key") or "").strip()
            if key:
                selected.append({
                    "key": key,
                    "email": str(record.get("email") or "").strip().lower(),
                })
            elif str(record.get("access_token") or "").strip():
                # Keep support for direct, keyless callers such as small
                # in-memory checks.  Database-backed jobs retain keys only.
                selected.append(dict(record))
        if not selected:
            raise ValueError("当前筛选范围没有可检测优惠的账号")
        with self.lock:
            active = self.jobs.get(self.active_job_id)
            if active and active.get("status") in {"queued", "running", "stopping"}:
                raise RuntimeError("已有优惠检测任务正在运行")
            job_id = uuid.uuid4().hex
            job = {
                "job_id": job_id, "status": "queued", "stage": "优惠检测排队中",
                "total": len(selected), "done": 0, "eligible": 0, "discount": 0,
                "processed": 0,
                "active": 0, "ineligible": 0, "unknown": 0, "failed": 0, "stopped": 0,
                "concurrency": max(
                    1,
                    min(OFFER_CHECK_MAX_CONCURRENCY, int(concurrency or 1)),
                ),
                "retried": 0,
                "retry_recovered": 0,
                "failure_reasons": {},
                "failure_details": [],
                "created_at": _now(), "started_at": "", "finished_at": "",
                # The panel only renders 500 rows.  Keep the full candidate
                # keys for the worker, but avoid another per-account UI dict
                # for large runs.
                "items": [
                    {"email": str(r.get("email") or ""), "status": "queued", "result": None, "error": ""}
                    for r in selected[:500]
                ],
            }
            self.jobs[job_id] = job
            self.active_job_id = job_id
            self._prune_jobs_locked()
            event = threading.Event()
            self.stop_events[job_id] = event
            thread = threading.Thread(target=self._run, args=(job_id, selected, event), daemon=True, name=f"offer-check-{job_id[:8]}")
            thread.start()
            return self._snapshot(job)

    def _run(self, job_id: str, records: list[dict[str, Any]], stop_event: threading.Event) -> None:
        with self.lock:
            job = self.jobs.get(job_id)
            if not job:
                return
            job.update(status="running", stage="优惠检测运行中", started_at=_now())
            concurrency = int(job["concurrency"])
        renewal_context = AccountRenewalContext(self.config_loader)

        def run_one(index: int, record: dict[str, Any] | None):
            if stop_event.is_set():
                return index, "stopped", {}, "任务已停止", "", False, False, "", {}
            if not record:
                return index, "failed", {}, "账号已不存在", "local_storage", False, False, "", {}
            route = str(record.get("proxy") or "").strip()
            retried = False

            def query_with_renewal(proxy: str):
                current = dict(record)
                renewed = False
                try:
                    return check_trial_eligibility(
                        current,
                        proxy=proxy,
                        timeout=OFFER_CHECK_TIMEOUT_SECONDS,
                    ), current, renewed
                except InvalidAccessTokenError as initial_error:
                    last_error: BaseException = initial_error
                    attempted: list[str] = []
                    for label, renew in account_renewal_attempts(
                        current,
                        proxy,
                        stop_check=stop_event.is_set,
                        renewal_context=renewal_context,
                    ):
                        if stop_event.is_set():
                            raise RuntimeError("优惠检测已停止")
                        attempted.append(label)
                        try:
                            refreshed = dict(renew())
                            refreshed.pop("proxy", None)
                            current.update(refreshed)
                            result = check_trial_eligibility(
                                current,
                                proxy=proxy,
                                timeout=OFFER_CHECK_TIMEOUT_SECONDS,
                            )
                            return result, current, True
                        except Exception as error:  # noqa: BLE001
                            last_error = error
                    methods = "、".join(attempted) if attempted else "无可用续期凭据"
                    raise InvalidAccessTokenError(
                        "AT 已失效；已尝试"
                        f"{methods}，仍未取得有效登录会话：{str(last_error)[:180]}"
                    ) from last_error

            try:
                result, current, renewed_session = query_with_renewal(route)
            except Exception as first_error:
                # Retry only transport failures through a fresh sticky exit.
                # AT, authorization, rate-limit and business responses are
                # authoritative and are never amplified by another request.
                rotated = (
                    rotate_proxy_node(route)
                    if route and is_proxy_transport_error(first_error)
                    else ""
                )
                if not rotated or rotated == route:
                    category = _failure_category(first_error)
                    return index, "failed", {}, str(first_error)[:300], category, False, False, "", {}
                retried = True
                try:
                    result, current, renewed_session = query_with_renewal(rotated)
                except Exception as retry_error:
                    category = _failure_category(retry_error)
                    return index, "failed", {}, str(retry_error)[:300], category, True, False, "", {}

            try:
                fields = status_fields(result)
                if renewed_session:
                    fields.update({
                        field: current[field]
                        for field in _RENEWED_SESSION_FIELDS
                        if field in current and current[field] not in (None, "")
                    })
                state = str(result.get("eligibility_status") or "unknown")
                bucket = state if state in {"eligible", "discount", "active", "ineligible"} else "unknown"
                return (
                    index, bucket, result, "", "", retried, retried,
                    account_delete_key(record), fields,
                )
            except Exception as error:
                category = _failure_category(error)
                return index, "failed", {}, str(error)[:300], category, retried, False, "", {}

        def apply_result(result_row) -> None:
            index, bucket, result, error, failure_category, retried, recovered, _key, _fields = result_row
            with self.lock:
                job = self.jobs.get(job_id)
                if not job:
                    return
                email = str(records[index].get("email") or "")
                if index < len(job["items"]):
                    job["items"][index].update(
                        status=bucket,
                        result={
                            "label": result.get("label"),
                            "campaign_id": result.get("promo_campaign_id"),
                            "has_promotion": result.get("has_promotion"),
                        } if result else None,
                        error=error,
                    )
                job["done"] += 1
                if bucket in job:
                    job[bucket] += 1
                if retried:
                    job["retried"] += 1
                if recovered:
                    job["retry_recovered"] += 1
                if failure_category:
                    reasons = job["failure_reasons"]
                    reasons[failure_category] = int(reasons.get(failure_category) or 0) + 1
                if bucket == "failed" and len(job["failure_details"]) < 20:
                    job["failure_details"].append({
                        "email": email,
                        "category": failure_category or "other",
                        "message": _failure_message(error, failure_category or "other"),
                    })

        def flush_results(pending: list[tuple]) -> None:
            if not pending:
                return
            updates = {
                row[7]: row[8]
                for row in pending
                if row[7] and row[8]
            }
            try:
                update_account_record_fields(
                    updates,
                    path=self.path,
                    include_records=False,
                )
            except Exception as persist_error:  # noqa: BLE001
                message = str(persist_error)[:300]
                for row in pending:
                    apply_result((
                        row[0], "failed", {}, message, "local_storage",
                        row[5], False, "", {},
                    ))
            else:
                for row in pending:
                    apply_result(row)
            pending.clear()

        def mark_processed() -> None:
            with self.lock:
                current = self.jobs.get(job_id)
                if current:
                    current["processed"] = int(current.get("processed") or 0) + 1

        def collect_future(future, pending_writes) -> None:
            row = future.result()
            mark_processed()
            if not row[7] or not row[8]:
                apply_result(row)
                return
            pending_writes.append(row)
            if len(pending_writes) >= OFFER_WRITE_BATCH_SIZE:
                flush_results(pending_writes)

        run_error = ""
        try:
            with ThreadPoolExecutor(max_workers=min(concurrency, len(records)), thread_name_prefix="offer") as pool:
                pending_writes: list[tuple] = []
                pending_futures = set()
                low_water = max(concurrency * 2, OFFER_LOAD_BATCH_SIZE // 2)
                for start in range(0, len(records), OFFER_LOAD_BATCH_SIZE):
                    if stop_event.is_set():
                        break
                    compact_chunk = records[start : start + OFFER_LOAD_BATCH_SIZE]
                    keys = [
                        str(record.get("key") or "").strip()
                        for record in compact_chunk
                        if str(record.get("key") or "").strip()
                    ]
                    stored = load_account_records_by_keys(keys, self.path) if keys else {}
                    for offset, compact in enumerate(compact_chunk):
                        index = start + offset
                        key = str(compact.get("key") or "").strip()
                        record = stored.get(key) if key else compact
                        pending_futures.add(pool.submit(run_one, index, record))
                    stored.clear()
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
                        "优惠检测已停止" if stop_event.is_set()
                        else "优惠检测失败" if run_error else "优惠检测完成"
                    )
                    if run_error:
                        job["error"] = run_error
                    job["finished_at"] = _now()
                    self._prune_jobs_locked()
                self.stop_events.pop(job_id, None)
            records.clear()
            release_process_memory()

    def active(self):
        with self.lock:
            job = self.jobs.get(self.active_job_id)
            return self._snapshot(job) if job else None

    def snapshot(self, job_id):
        with self.lock:
            job = self.jobs.get(str(job_id or ""))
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
                job.update(status="stopping", stage="正在停止优惠检测")
            return self._snapshot(job)
