"""Bounded background recovery pool with saved, spaced retry state."""
from __future__ import annotations

import json
import inspect
import threading
import time
from collections import deque
from pathlib import Path
from typing import Callable

from account_recovery import (
    MAX_SECONDARY_RECOVERY_ATTEMPTS,
    ensure_registration_test_profile,
    find_account,
    now,
    recover_account,
    recovery_view,
)

SECONDARY_RETRY_INTERVAL_SECONDS = 10 * 60
RECOVERY_NO_PROGRESS_LIMIT = 6
RECOVERY_RESUME_WORKERS = 2
RECOVERY_MAX_WORKERS = 100
RECOVERY_REGISTRATION_WORKERS = 8
RECOVERY_REGISTRATION_MAX_WORKERS = 10
# Scheduler threads are lightweight claimers; the dynamic admission limit
# below decides how many heavyweight recovery/login sessions may run.  Keeping
# this at ten made the advertised idle target impossible to grow past ten even
# when the host had ample free memory.
RECOVERY_SCHEDULER_MAX_WORKERS = 40
RECOVERY_MEMORY_RESERVE_MB = 2048.0
RECOVERY_ESTIMATED_WORKER_MB = 512.0
RECOVERY_SCAN_CACHE_SECONDS = 10.0


def _host_memory_status() -> dict[str, float] | None:
    """Read Linux host memory without adding a runtime dependency."""
    try:
        values: dict[str, float] = {}
        with open("/proc/meminfo", "r", encoding="utf-8") as stream:
            for line in stream:
                key, raw = line.split(":", 1)
                amount = raw.strip().split()[0]
                values[key] = float(amount) / 1024.0
        total = values.get("MemTotal", 0.0)
        available = values.get("MemAvailable", 0.0)
        if total <= 0 or available < 0:
            return None
        return {
            "total_mb": total,
            "available_mb": available,
            "percent": max(0.0, min(100.0, (total - available) / total * 100.0)),
        }
    except (OSError, ValueError, IndexError):
        return None


def _unattempted_mailbox_slot(error: object) -> bool:
    text = str(error or "").lower()
    return all(marker in text for marker in (
        "icloud mailbox slot unavailable", "tried 0;", "pickup_timeout=",
    ))


class IdleRecovery:
    def __init__(self, *, accounts_path: Path, settings_path: Path, load_config: Callable,
                 registration_busy: Callable, log: Callable = lambda _text: None,
                 runner: Callable = recover_account, clock: Callable = time.time,
                 parallel_with_registration: bool = False,
                 mailbox_issue_loader: Callable | None = None,
                 mailbox_retry_runner: Callable | None = None,
                 mailbox_delete_runner: Callable | None = None,
                 account_recycle_runner: Callable | None = None,
                 outcome_callback: Callable[[str, str], None] | None = None,
                 mailbox_retry_path: Path | None = None,
                 active_registration_emails: Callable = lambda: set(),
                 memory_status: Callable = _host_memory_status,
                 worker_count: int = 8):
        self.accounts_path, self.settings_path = accounts_path, settings_path
        self.load_config, self.registration_busy = load_config, registration_busy
        self.log, self.runner, self.clock = log, runner, clock
        self.parallel_with_registration = bool(parallel_with_registration)
        self.mailbox_issue_loader = mailbox_issue_loader
        self.mailbox_retry_runner = mailbox_retry_runner
        self.mailbox_delete_runner = mailbox_delete_runner
        self.account_recycle_runner = account_recycle_runner
        self.outcome_callback = outcome_callback
        self.mailbox_retry_path = Path(mailbox_retry_path or settings_path.with_name("mailbox_auto_retry.json"))
        self.active_registration_emails = active_registration_emails
        self.memory_status = memory_status
        # Recovery calls retain sizeable HTTP/session state.  The production
        # The panel shares one process with the UI and account-library work, so a
        # large pool can exhaust the host even while most workers wait on I/O.
        self.worker_count = max(1, min(RECOVERY_MAX_WORKERS, int(worker_count or 1)))
        self._full_power_limit = min(RECOVERY_REGISTRATION_WORKERS, self.worker_count)
        self._next_full_power_ramp_at = 0.0
        self._memory_status: dict[str, float] | None = None
        self.lock = threading.RLock()
        self.halt, self.wake, self.idle = threading.Event(), threading.Event(), threading.Event()
        self.idle.set()
        self.thread = None
        self.threads: list[threading.Thread] = []
        self._claimed_emails: set[str] = set()
        self._claimed_resources: set[str] = set()
        self._claimed_resource_by_email: dict[str, str] = {}
        self._recovery_scan_lock = threading.Lock()
        self._recovery_scan_cache: tuple[dict, ...] = ()
        self._recovery_scan_cached_at = 0.0
        self._task_sequence = 0
        self._task_cards: deque[dict] = deque(maxlen=500)
        self._active_task_cards: dict[str, dict] = {}
        self._log_context = threading.local()
        try:
            saved = json.loads(self.settings_path.read_text(encoding="utf-8"))
            if not isinstance(saved, dict):
                raise ValueError("Invalid recovery settings")
        except FileNotFoundError:
            saved = {}
        except (OSError, ValueError):
            saved = {"enabled": False, "pause_reason": "settings_unreadable"}
        legacy_auto_pause = (
            saved.get("enabled") is False and saved.get("pause_reason") == "no_progress"
        )
        self.enabled = saved.get("enabled", True) is True or legacy_auto_pause
        self.pause_reason = (
            "" if self.enabled else "no_progress" if saved.get("pause_reason") == "no_progress"
            else "settings_unreadable" if saved.get("pause_reason") == "settings_unreadable"
            else "traffic_exhausted" if saved.get("pause_reason") == "traffic_exhausted"
            else "manual"
        )
        self._control_generation = 0
        self._no_progress_failures = 0
        requested_resume = self.enabled and (
            saved.get("resuming") is True or legacy_auto_pause
        )
        try:
            registration_active = bool(self.registration_busy())
        except Exception:
            # If registration state cannot be read, retain the conservative
            # two-worker resume guard until one recovery succeeds.
            registration_active = True
        self._resuming = requested_resume and registration_active
        idle_resume_ramp = requested_resume and not registration_active
        if idle_resume_ramp:
            # With no foreground registration to protect, resume from two and
            # use the normal memory-aware ramp instead of waiting indefinitely
            # for one slow account to finish before admitting any more work.
            self._full_power_limit = min(self.worker_count, RECOVERY_RESUME_WORKERS)
            self._next_full_power_ramp_at = float(self.clock()) + 10.0
            try:
                self._write_control(True, "", resuming=False)
            except OSError:
                pass
        self._paused_scan_after = 0.0
        self.state = {"state": "starting", "active": False, "email": "", "step": "等待副线程补全任务",
                      "pending_count": 0, "needs_credentials_count": 0, "cooldown_count": 0,
                      "ready_count": 0,
                      "mailbox_retry_count": 0, "mailbox_retry_cooldown_count": 0,
                      "work_kind": "", "retry_attempt": 0, "active_count": 0,
                      "active_limit": min(
                          RECOVERY_RESUME_WORKERS
                          if self._resuming or idle_resume_ramp
                          else RECOVERY_SCHEDULER_MAX_WORKERS,
                          self.worker_count,
                      ),
                      "last_error": "", "next_attempt_at": None}

    def _notify_outcome(self, email: str, outcome: str) -> None:
        callback = self.outcome_callback
        if not callable(callback):
            return
        try:
            callback(str(email or "").strip().lower(), str(outcome or "").strip().lower())
        except Exception:
            # Status synchronization must never turn a completed recovery into
            # another failed recovery attempt.
            return

    def _active_worker_limit(self, pending_count: int) -> int:
        """Use idle capacity aggressively without repeating the production OOM."""
        pending = max(0, int(pending_count or 0))
        if self._resuming:
            return max(1, min(self.worker_count, RECOVERY_RESUME_WORKERS))
        if pending <= 0:
            return 1

        registration_active = self.registration_busy()

        try:
            memory = self.memory_status() if callable(self.memory_status) else None
        except Exception:
            memory = None
        self._memory_status = dict(memory) if isinstance(memory, dict) else None
        if not memory:
            # Unknown memory pressure must remain conservative.  Production
            # Linux exposes /proc/meminfo, while tests and other hosts may not.
            safe_capacity = min(self.worker_count, RECOVERY_REGISTRATION_WORKERS)
        else:
            total_mb = max(0.0, float(memory.get("total_mb") or 0.0))
            available_mb = max(0.0, float(memory.get("available_mb") or 0.0))
            percent = max(0.0, min(100.0, float(memory.get("percent") or 0.0)))
            active = len(self._claimed_emails)
            room_capacity = active + max(
                0,
                int((available_mb - RECOVERY_MEMORY_RESERVE_MB) / RECOVERY_ESTIMATED_WORKER_MB),
            )
            host_capacity = max(RECOVERY_REGISTRATION_WORKERS, int(total_mb / 320.0)) if total_mb else RECOVERY_REGISTRATION_WORKERS
            pressure_capacity = (
                2 if percent >= 78.0 else
                4 if percent >= 72.0 else
                8 if percent >= 65.0 else
                12 if percent >= 58.0 else
                16 if percent >= 52.0 else
                20 if percent >= 46.0 else
                24 if percent >= 40.0 else
                self.worker_count
            )
            safe_capacity = max(
                1,
                min(
                    self.worker_count,
                    RECOVERY_SCHEDULER_MAX_WORKERS,
                    host_capacity,
                    room_capacity,
                    pressure_capacity,
                ),
            )

        # Registration and recovery are both mostly remote I/O, but each
        # recovery session still retains enough state that an unrestricted
        # pool previously exhausted this host.  Idle mode may now grow beyond
        # ten only through the live memory gate above.  Registration mode
        # retains the measured ten-session ceiling, and an unreadable memory
        # sample keeps the conservative limit of eight.
        if registration_active:
            safe_capacity = min(safe_capacity, RECOVERY_REGISTRATION_MAX_WORKERS)

        # Do not let a hundred waiting threads all enter before RSS reflects
        # their sessions.  Grow by four every ten seconds; shrink immediately.
        current = float(self.clock())
        if safe_capacity < self._full_power_limit:
            self._full_power_limit = safe_capacity
        elif current >= self._next_full_power_ramp_at:
            self._full_power_limit = min(safe_capacity, self._full_power_limit + 4)
            self._next_full_power_ramp_at = current + 10.0
        return max(1, min(self.worker_count, pending, self._full_power_limit))

    def snapshot(self) -> dict:
        with self.lock:
            claimed = sorted(self._claimed_emails)
            result = {
                **self.state,
                "enabled": self.enabled,
                "pause_reason": self.pause_reason,
                "resuming": self._resuming,
                "registration_priority": self.registration_busy() and not self.parallel_with_registration,
                "parallel_with_registration": self.parallel_with_registration,
                "worker_count": self.worker_count,
                "target_concurrency": self.worker_count,
                "scheduler_workers": min(self.worker_count, RECOVERY_SCHEDULER_MAX_WORKERS),
                "full_power": not self.registration_busy(),
                "memory_limited": int(self.state.get("active_limit") or 1) < self.worker_count,
                "memory_percent": (
                    round(float(self._memory_status.get("percent")), 1)
                    if self._memory_status and self._memory_status.get("percent") is not None
                    else None
                ),
                # Activity is derived from the reservations instead of the last
                # worker that happened to update the shared display state.
                "active": bool(claimed),
                "active_count": len(claimed),
            }
            if not self.enabled:
                result["next_attempt_at"] = None
                result["state"] = "disabled"
                result["step"] = (
                    "连续补全未成功，已暂停派发" if self.pause_reason == "no_progress"
                    else "补全设置无法读取，已暂停派发" if self.pause_reason == "settings_unreadable"
                    else "代理疑似无流量，副线程已由流量熔断器停止" if self.pause_reason == "traffic_exhausted"
                    else "副线程补全已暂停"
                )
            if claimed and str(result.get("email") or "").strip().lower() not in claimed:
                result["email"] = claimed[0]
            elif not claimed:
                result["email"] = ""
            return result

    def task_snapshot(self, limit: int = 100) -> list[dict]:
        """Return bounded public cards for the secondary-worker interface."""
        bounded = max(1, min(500, int(limit or 100)))
        with self.lock:
            recent = list(self._task_cards)[-bounded:]
            selected = {int(card.get("index") or 0): card for card in recent}
            for card in self._active_task_cards.values():
                selected[int(card.get("index") or 0)] = card
            ordered = sorted(selected.values(), key=lambda card: int(card.get("index") or 0))
            if len(ordered) > bounded:
                active_ids = {
                    int(card.get("index") or 0)
                    for card in self._active_task_cards.values()
                }
                active = [card for card in ordered if int(card.get("index") or 0) in active_ids]
                inactive = [card for card in ordered if int(card.get("index") or 0) not in active_ids]
                ordered = inactive[-max(0, bounded - len(active)):] + active[-bounded:]
                ordered.sort(key=lambda card: int(card.get("index") or 0))
            return [dict(card) for card in ordered]

    def _start_task_card(
        self,
        email: str,
        *,
        kind: str,
        step: str,
        attempt: int = 1,
    ) -> None:
        target = str(email or "").strip().lower()
        if not target:
            return
        with self.lock:
            self._task_sequence += 1
            stamp = time.strftime("%H:%M:%S")
            card = {
                "index": self._task_sequence,
                "email": target,
                "status": "running",
                "kind": str(kind or "account_recovery"),
                "attempt": max(1, int(attempt or 1)),
                "step": str(step or "副线程任务已领取")[:300],
                "error": "",
                "started_at": stamp,
                "updated_at": stamp,
                "finished_at": "",
            }
            self._task_cards.append(card)
            self._active_task_cards[target] = card
            self._log_context.email = target

    def current_log_context(self) -> tuple[int | None, str]:
        """Return only this worker thread's current card and proven account route."""
        email = str(getattr(self._log_context, "email", "") or "")
        with self.lock:
            card = self._active_task_cards.get(email) if email else None
            if card is None:
                return None, ""
            route = str(card.get("route_type") or "")
            return int(card["index"]), route if route in {"proxy", "direct", "local"} else ""

    def _set_task_route(self, email: str, proxy: object) -> None:
        value = str(proxy or "").strip().lower()
        route = "local" if value == "local" else "direct" if value in {"", "none", "direct", "直连"} else "proxy"
        with self.lock:
            card = self._active_task_cards.get(str(email or "").strip().lower())
            if card is not None:
                card["route_type"] = route

    def _update_task_card(
        self,
        email: str,
        *,
        status: str | None = None,
        step: str = "",
        error: str = "",
    ) -> None:
        target = str(email or "").strip().lower()
        with self.lock:
            card = self._active_task_cards.get(target)
            if not card:
                return
            if status in {"running", "success", "failed", "pending", "cancelled", "skipped"}:
                card["status"] = status
            if step:
                card["step"] = str(step)[:300]
            if error:
                card["error"] = str(error)[:400]
            card["updated_at"] = time.strftime("%H:%M:%S")
            if card["status"] in {"success", "failed", "pending", "cancelled", "skipped"}:
                card["finished_at"] = card["updated_at"]

    def _finish_task_card(
        self,
        email: str,
        status: str,
        step: str,
        error: str = "",
    ) -> None:
        self._update_task_card(email, status=status, step=step, error=error)

    def _read_mailbox_retries(self) -> dict[str, dict]:
        with self.lock:
            try:
                value = json.loads(self.mailbox_retry_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return {}
            items = value.get("items") if isinstance(value, dict) else None
            if not isinstance(items, dict):
                return {}
            return {
                str(email).strip().lower(): dict(item)
                for email, item in items.items()
                if str(email).strip() and isinstance(item, dict)
            }

    def _write_mailbox_retries(self, items: dict[str, dict]) -> None:
        with self.lock:
            self.mailbox_retry_path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.mailbox_retry_path.with_suffix(".tmp")
            temporary.write_text(
                json.dumps({"version": 1, "items": items}, ensure_ascii=False, separators=(",", ":")) + "\n",
                encoding="utf-8",
            )
            try:
                temporary.chmod(0o600)
            except OSError:
                pass
            temporary.replace(self.mailbox_retry_path)

    def reset_mailbox_retries(self, emails) -> int:
        """Forget exhausted counters after an explicit recycle-bin restore."""
        targets = {
            str(email or "").strip().lower()
            for email in emails or []
            if str(email or "").strip()
        }
        if not targets:
            return 0
        with self.lock:
            items = self._read_mailbox_retries()
            removed = sum(items.pop(email, None) is not None for email in targets)
            if removed:
                self._write_mailbox_retries(items)
            return removed

    def due_issue_mailbox_deletion_emails(
        self, current_email: str, *, limit: int = 250,
    ) -> set[str]:
        """Select only due delete-only mailbox retries; account checks happen in the caller."""
        current = str(current_email or "").strip().lower()
        now_value = float(self.clock())
        items = self._read_mailbox_retries()
        due = sorted(
            email for email, item in items.items()
            if str(item.get("kind") or "") in {"pending_check", "verification_required", "unavailable"}
            and float(item.get("next_attempt_at") or 0) <= now_value
        )
        selected = [current] if current in due else []
        selected.extend(email for email in due if email != current)
        return set(selected[:max(1, int(limit))])

    def schedule_restored_mailbox_reviews(self, rows) -> int:
        """Persist fresh 1/3 reviews independently of transient mailbox state.

        A restored address can look available again before the worker's next
        cycle. Keeping this explicit marker prevents startup/state cleanup
        from silently dropping the user-requested three-attempt review.
        """
        normalized: dict[str, dict] = {}
        for raw in rows or []:
            item = raw if isinstance(raw, dict) else {"email": raw}
            email = str(item.get("email") or "").strip().lower()
            if not email:
                continue
            normalized[email] = {
                "email": email,
                "provider_ref": str(item.get("provider_ref") or ""),
                "kind": "restored_review",
                "forced_review": True,
                "attempts": 0,
                "proxy_failures": 0,
                "next_attempt_at": 0,
                "last_error": "",
            }
        if not normalized:
            return 0
        with self.lock:
            items = self._read_mailbox_retries()
            items.update(normalized)
            self._write_mailbox_retries(items)
        self.wake.set()
        return len(normalized)

    @staticmethod
    def _mailbox_slots(rows) -> list[dict]:
        slots: list[dict] = []
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            slots.append(row)
            slots.extend(item for item in (row.get("aliases") or []) if isinstance(item, dict))
        return slots

    def _busy_emails(self) -> set[str]:
        from common.account_activity import active_account_emails
        with self.lock:
            claimed = set(self._claimed_emails)
        return active_account_emails() | claimed | {
            str(email or "").strip().lower()
            for email in self.active_registration_emails()
            if str(email or "").strip()
        }

    @staticmethod
    def _resource_key(record: dict | None) -> str:
        """Serialize one real mailbox and its aliases, not a whole provider group."""
        item = record if isinstance(record, dict) else {}
        email = str(item.get("email") or "").strip().lower()
        if "@" in email:
            local, domain = email.rsplit("@", 1)
            email = f"{local.split('+', 1)[0]}@{domain}"
        return "email:" + email

    def _claim(self, email: str, resource_key: str = "") -> bool:
        """Reserve one address and its pickup resource across all workers."""
        target = str(email or "").strip().lower()
        if not target:
            return False
        resource = str(resource_key or ("email:" + target)).strip()
        with self.lock:
            if (self.halt.is_set() or not self.enabled
                    or (self._resuming and len(self._claimed_emails) >= RECOVERY_RESUME_WORKERS)
                    or target in self._claimed_emails or resource in self._claimed_resources):
                return False
            self._claimed_emails.add(target)
            self._claimed_resources.add(resource)
            self._claimed_resource_by_email[target] = resource
            self.idle.clear()
            self.state["active"] = True
            self.state["active_count"] = len(self._claimed_emails)
            return True

    def _release_claim(self, email: str) -> None:
        target = str(email or "").strip().lower()
        with self.lock:
            card = self._active_task_cards.pop(target, None)
            if card and card.get("status") == "running":
                card["status"] = "pending"
                card["step"] = str(card.get("step") or "本轮已结束，等待下一次副线程调度")[:300]
                card["updated_at"] = time.strftime("%H:%M:%S")
                card["finished_at"] = card["updated_at"]
            self._claimed_emails.discard(target)
            resource = self._claimed_resource_by_email.pop(target, "")
            if resource:
                self._claimed_resources.discard(resource)
            if getattr(self._log_context, "email", "") == target:
                self._log_context.email = ""
            active_count = len(self._claimed_emails)
            self.state["active_count"] = active_count
            self.state["active"] = active_count > 0
            if active_count:
                # A finished worker must not make the UI claim the whole pool
                # is idle while another worker is still doing network work.
                self.state["state"] = "running"
                if str(self.state.get("email") or "").strip().lower() not in self._claimed_emails:
                    self.state["email"] = sorted(self._claimed_emails)[0]
            else:
                self.state["email"] = ""
                self.state["work_kind"] = ""
                self.idle.set()

    def _recycle_account(
        self,
        email: str,
        provider_ref: str,
        *,
        terminal_reason: str = "",
    ) -> dict:
        runner = self.account_recycle_runner
        if not callable(runner):
            return {"recycled": False, "error": "副线程永久删除处理器未启动"}
        if terminal_reason:
            try:
                inspect.signature(runner).bind(
                    email,
                    provider_ref,
                    terminal_reason=terminal_reason,
                )
            except (TypeError, ValueError):
                pass
            else:
                return runner(
                    email,
                    provider_ref,
                    terminal_reason=terminal_reason,
                )
        return runner(email, provider_ref)

    def _mailbox_retry_candidate(self) -> tuple[dict | None, int, int, float | None]:
        from mailbox_panel import confirmed_mailbox_cleanup_reason

        if not callable(self.mailbox_issue_loader) or not callable(self.mailbox_retry_runner):
            return None, 0, 0, None
        rows = self.mailbox_issue_loader()
        slots = self._mailbox_slots(rows)
        # Reconciliation is one read/modify/write transaction. Without this,
        # parallel mailbox workers could resurrect a retry another worker had
        # just removed, or lose a newly scheduled retry.
        with self.lock:
            saved = self._read_mailbox_retries()
            current: dict[str, dict] = {}
            for slot in slots:
                email = str(slot.get("email") or "").strip().lower()
                if not email or slot.get("deleted") or slot.get("registered") or slot.get("account_saved"):
                    continue
                cleanup_reason = confirmed_mailbox_cleanup_reason(slot)
                if not cleanup_reason:
                    continue
                issue_kind = str(slot.get("issue_kind") or "")
                previous = saved.get(email) or {}
                kind = issue_kind if issue_kind in {
                    "pending_check", "verification_required", "unavailable"
                } else "pending_check"
                current[email] = {
                    **previous,
                    "email": email,
                    "provider_ref": str(slot.get("provider_ref") or previous.get("provider_ref") or ""),
                    "kind": kind,
                    "cleanup_reason": cleanup_reason,
                    "attempts": max(0, int(previous.get("attempts") or 0)),
                    "next_attempt_at": max(0.0, float(previous.get("next_attempt_at") or 0)),
                }
            if current != saved:
                self._write_mailbox_retries(current)
        now_value = self.clock()
        busy_emails = self._busy_emails()
        with self.lock:
            claimed_resources = set(self._claimed_resources)
        ready = [item for item in current.values()
                 if float(item.get("next_attempt_at") or 0) <= now_value
                 and item["email"] not in busy_emails
                 and self._resource_key(item) not in claimed_resources]
        later = [float(item["next_attempt_at"]) for item in current.values()
                 if float(item.get("next_attempt_at") or 0) > now_value]
        ready.sort(key=lambda item: (float(item.get("next_attempt_at") or 0), str(item.get("email") or "")))
        return (ready[0] if ready else None), len(current), len(later), min(later) if later else None

    def _run_mailbox_retry_if_ready(self) -> bool:
        # Several workers can inspect the same oldest row at once. If another
        # worker wins that reservation, immediately select the next row instead
        # of wasting a whole polling interval and slowly ramping concurrency.
        candidate = None
        for _ in range(self.worker_count + 1):
            with self.lock:
                if self._resuming and len(self._claimed_emails) >= RECOVERY_RESUME_WORKERS:
                    return False
            selected, count, cooldown_count, next_attempt = self._mailbox_retry_candidate()
            with self.lock:
                self.state.update(
                    mailbox_retry_count=count,
                    mailbox_retry_cooldown_count=cooldown_count,
                )
                if selected is None:
                    if next_attempt is not None:
                        existing = self.state.get("next_attempt_at")
                        self.state["next_attempt_at"] = min(existing, next_attempt) if isinstance(existing, (int, float)) else next_attempt
                    return False
                email = str(selected["email"])
                if not self._claim(email, self._resource_key(selected)):
                    continue
                control_generation = self._control_generation
                candidate = selected
                attempts = max(0, int(candidate.get("attempts") or 0))
                self.state.update(
                    state="running",
                    active=True,
                    email=email,
                    work_kind="mailbox_retry",
                    retry_attempt=min(3, attempts + 1),
                    step=(
                        "回收站恢复邮箱定时复查"
                        if candidate.get("kind") == "restored_review"
                        else "待复查邮箱自动重试注册"
                        if candidate.get("kind") == "pending_check"
                        else "验证受阻邮箱自动重试注册"
                    ),
                    last_error="",
                )
                self._start_task_card(
                    email,
                    kind="mailbox_retry",
                    step=str(self.state.get("step") or "后台邮箱重试"),
                    attempt=min(3, attempts + 1),
                )
                break
        if candidate is None:
            return False

        def stop_check() -> bool:
            return (
                self.halt.is_set() or not self.enabled
                or self._control_generation != control_generation
            )

        def event(_index, status=None, **fields):
            if "proxy" in fields:
                self._set_task_route(email, fields["proxy"])
            with self.lock:
                if fields.get("step"):
                    self.state["step"] = str(fields["step"])
                if fields.get("error"):
                    self.state["last_error"] = str(fields["error"])
            self._update_task_card(
                email,
                status="running" if status not in {"cancelled"} else "cancelled",
                step=str(fields.get("step") or ""),
                error=str(fields.get("error") or ""),
            )

        def remove_saved() -> None:
            with self.lock:
                items = self._read_mailbox_retries()
                if items.pop(email, None) is not None:
                    self._write_mailbox_retries(items)

        def delete_exhausted() -> bool:
            try:
                result = (
                    self.mailbox_delete_runner(email, str(candidate.get("provider_ref") or ""))
                    if callable(self.mailbox_delete_runner) else {}
                )
            except Exception as error:
                result = {}
                candidate["last_error"] = f"mailbox_auto_delete_failed:{type(error).__name__}"
            if isinstance(result, dict) and result.get("account_saved"):
                remove_saved()
                candidate["account_saved"] = True
                return True
            deleted = bool(result.get("deleted")) if isinstance(result, dict) else bool(result)
            if deleted:
                remove_saved()
            else:
                candidate["next_attempt_at"] = self.clock() + 300
                with self.lock:
                    items = self._read_mailbox_retries()
                    items[email] = candidate
                    self._write_mailbox_retries(items)
            return deleted

        if str(candidate.get("kind") or "") in {
            "pending_check", "verification_required", "unavailable",
        }:
            self._set_task_route(email, "local")
            try:
                self._emit_log(f"异常邮箱自动删除开始 · {email}")
                deleted = delete_exhausted()
                account_saved = bool(candidate.get("account_saved"))
                step = (
                    "账号已建立，转入副线程补全"
                    if account_saved
                    else "待复查、验证受阻或收码超时邮箱已永久删除"
                    if deleted
                    else "异常邮箱删除未完成，5 分钟后重试"
                )
                with self.lock:
                    self.state.update(
                        state="idle" if deleted or account_saved else "waiting",
                        step=step,
                        last_error="" if deleted or account_saved else "mailbox_auto_delete_pending",
                        retry_attempt=0,
                    )
                self._emit_log(
                    f"异常邮箱自动删除 · {email} · {step}",
                    "success" if deleted or account_saved else "warning",
                )
                self._finish_task_card(
                    email,
                    "success" if deleted else "pending",
                    step,
                    str(self.state.get("last_error") or ""),
                )
                return True
            finally:
                self._release_claim(email)

        self._emit_log(f"后台邮箱重试 {min(3, attempts + 1)}/3 开始 · {email}")
        try:
            if attempts >= 3:
                deleted = delete_exhausted()
                with self.lock:
                    self.state.update(
                        state="idle" if deleted else "waiting",
                        step="账号已建立，转入副线程补全" if candidate.get("account_saved") else "重试 3 次仍失败，已移入回收站" if deleted else "移入回收站未完成，稍后重试",
                        last_error="" if deleted else "mailbox_auto_delete_pending",
                    )
                self._emit_log(
                    f"后台邮箱重试已耗尽 · {email} · " + ("账号已建立，转入副线程补全" if candidate.get("account_saved") else "已移入回收站" if deleted else "移入回收站暂未完成"),
                    "warning" if deleted else "error",
                )
                self._finish_task_card(
                    email,
                    "pending" if candidate.get("account_saved") else "failed",
                    str(self.state.get("step") or "后台邮箱重试已耗尽"),
                    str(self.state.get("last_error") or ""),
                )
                return True
            try:
                result = self.mailbox_retry_runner(
                    email,
                    str(candidate.get("provider_ref") or ""),
                    str(candidate.get("kind") or "pending_check"),
                    stop_check=stop_check,
                    task_event=event,
                )
            except Exception as error:
                result = {"success": False, "error": f"{type(error).__name__}: {error}"[:300]}
            if (result or {}).get("no_attempt") and not (result or {}).get("account_saved"):
                remove_saved()
                with self.lock:
                    self.state.update(state="idle", step="邮箱状态已变化，已撤销旧重试计划",
                                      retry_attempt=0, last_error="")
                self._finish_task_card(email, "skipped", "邮箱状态已变化，已撤销旧重试计划")
                return True
            if (stop_check() or (result or {}).get("cancelled")) and not (
                (result or {}).get("success") or (result or {}).get("account_saved")
            ):
                with self.lock:
                    disabled = self.halt.is_set() or not self.enabled
                    self.state.update(
                        state="disabled" if disabled else "waiting",
                        step="后台邮箱重试已停止，未计入重试次数",
                        last_error="",
                        retry_attempt=attempts,
                    )
                self._emit_log(
                    f"后台邮箱重试已停止 · {email} · 未计入重试次数",
                    "warning",
                )
                self._finish_task_card(email, "cancelled", "后台邮箱重试已停止，未计入重试次数")
                return True
            if result and (result.get("success") or result.get("account_saved")):
                remove_saved()
                handed_off = bool(result.get("account_saved")) and not bool(result.get("success"))
                with self.lock:
                    self.state.update(
                        state="idle",
                        step="账号已建立，转入副线程补全" if handed_off else "邮箱重试注册成功",
                        last_error="",
                        retry_attempt=0,
                    )
                self._emit_log(
                    f"后台邮箱重试 · {email} · " + ("账号已建立，转入副线程补全" if handed_off else "注册成功"),
                    "success",
                )
                self._finish_task_card(
                    email,
                    "pending" if handed_off else "success",
                    "账号已建立，转入副线程补全" if handed_off else "邮箱重试注册成功",
                )
                return True
            outcome = str(
                (result or {}).get("recovery_outcome")
                or (result or {}).get("recovery_retry_kind")
                or ""
            )
            error_text = str((result or {}).get("error") or "registration_retry_failed")[:300]
            if outcome == "proxy_transport":
                proxy_failures = max(0, int(candidate.get("proxy_failures") or 0)) + 1
                retry_at = self.clock() + SECONDARY_RETRY_INTERVAL_SECONDS
                candidate.update(
                    proxy_failures=proxy_failures,
                    next_attempt_at=retry_at,
                    last_error=error_text,
                )
                with self.lock:
                    items = self._read_mailbox_retries()
                    items[email] = candidate
                    self._write_mailbox_retries(items)
                with self.lock:
                    self.state.update(
                        state="waiting",
                        step="代理连接失败，已延后 10 分钟；不计入 3 次机会",
                        retry_attempt=attempts,
                        last_error=error_text,
                        next_attempt_at=retry_at,
                    )
                self._emit_log(
                    f"后台邮箱重试 · {email} · 代理连接失败，10 分钟内不重试",
                    "warning",
                )
                self._finish_task_card(email, "pending", "代理连接失败，已延后 10 分钟", error_text)
                return True
            if outcome == "no_attempt":
                retry_at = self.clock() + SECONDARY_RETRY_INTERVAL_SECONDS
                candidate.update(next_attempt_at=retry_at, last_error=error_text)
                with self.lock:
                    items = self._read_mailbox_retries()
                    items[email] = candidate
                    self._write_mailbox_retries(items)
                with self.lock:
                    self.state.update(
                        state="waiting",
                        step="代理池暂未就绪，本次未发起注册且不计入 3 次机会",
                        retry_attempt=attempts,
                        last_error=error_text,
                        next_attempt_at=retry_at,
                    )
                self._emit_log(
                    f"后台邮箱重试 · {email} · 本次未形成有效请求，不计入 3 次机会",
                    "warning",
                )
                self._finish_task_card(email, "pending", "代理池暂未就绪，本次未计入重试次数", error_text)
                return True
            attempts += 1
            candidate["proxy_failures"] = 0
            if attempts >= 3:
                candidate["attempts"] = attempts
                candidate["next_attempt_at"] = 0
                candidate["last_error"] = error_text
                with self.lock:
                    items = self._read_mailbox_retries()
                    items[email] = candidate
                    self._write_mailbox_retries(items)
                deleted = delete_exhausted()
                with self.lock:
                    self.state.update(
                        state="idle" if deleted else "waiting",
                        step="账号已建立，转入副线程补全" if candidate.get("account_saved") else "重试 3 次仍失败，已移入回收站" if deleted else "重试已耗尽，等待移入回收站",
                        last_error="" if deleted else error_text,
                    )
                self._emit_log(
                    f"后台邮箱重试 3/3 失败 · {email} · " + ("账号已建立，转入副线程补全" if candidate.get("account_saved") else "已移入回收站" if deleted else "等待移入回收站"),
                    "warning" if deleted else "error",
                )
            else:
                retry_at = self.clock() + SECONDARY_RETRY_INTERVAL_SECONDS
                candidate.update(attempts=attempts, next_attempt_at=retry_at, last_error=error_text)
                with self.lock:
                    items = self._read_mailbox_retries()
                    items[email] = candidate
                    self._write_mailbox_retries(items)
                with self.lock:
                    self.state.update(
                        state="waiting",
                        step=f"本次未成功，10 分钟后进行第 {attempts + 1}/3 次重试",
                        last_error=error_text,
                        next_attempt_at=retry_at,
                    )
                self._emit_log(f"后台邮箱重试 {attempts}/3 失败 · {email} · 10 分钟后再试", "warning")
            self._finish_task_card(
                email,
                "failed" if attempts >= 3 else "pending",
                str(self.state.get("step") or "后台邮箱重试未完成"),
                error_text,
            )
            return True
        finally:
            self._release_claim(email)

    def _emit_log(self, text: str, level: str | None = "info") -> None:
        # Retain compatibility with one-argument callbacks used by tools and
        # tests, while the panel receives an explicit result classification.
        task, route_type = self.current_log_context()
        try:
            inspect.signature(self.log).bind(
                text, level=level, task=task, route_type=route_type,
            )
        except (TypeError, ValueError):
            try:
                inspect.signature(self.log).bind(text, level=level)
            except (TypeError, ValueError):
                self.log(text)
            else:
                self.log(text, level=level)
        else:
            self.log(text, level=level, task=task, route_type=route_type)

    def _write_control(self, enabled: bool, pause_reason: str, *, resuming: bool = False) -> None:
        self.settings_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.settings_path.with_suffix(".tmp")
        temporary.write_text(
            json.dumps({"enabled": enabled, "pause_reason": pause_reason, "resuming": resuming}) + "\n",
            encoding="utf-8",
        )
        temporary.replace(self.settings_path)

    def set_enabled(self, enabled: bool, pause_reason: str | None = None) -> None:
        with self.lock:
            selected_reason = (
                ""
                if enabled
                else str(pause_reason or self.pause_reason or "manual")
            )
            requested_resume = enabled and (not self.enabled or self._resuming)
            try:
                registration_active = bool(self.registration_busy())
            except Exception:
                registration_active = True
            resuming = requested_resume and registration_active
            if enabled == self.enabled and selected_reason == self.pause_reason:
                return
            self._write_control(enabled, selected_reason, resuming=resuming)
            self.enabled = enabled
            self.pause_reason = selected_reason
            self._resuming = resuming
            self._control_generation += 1
            self._no_progress_failures = 0
            self._paused_scan_after = 0.0
            if resuming:
                self.state["active_limit"] = min(self.worker_count, RECOVERY_RESUME_WORKERS)
            elif requested_resume:
                self._full_power_limit = min(self.worker_count, RECOVERY_RESUME_WORKERS)
                self._next_full_power_ramp_at = float(self.clock()) + 10.0
                self.state["active_limit"] = self._full_power_limit
        self.wake.set()

    def _note_recovery_result(self, *, completed: bool, generation: int) -> None:
        with self.lock:
            if not self.enabled or self.halt.is_set() or generation != self._control_generation:
                return
            if completed:
                self._no_progress_failures = 0
                if self._resuming:
                    try:
                        self._write_control(True, "")
                    except OSError:
                        return
                    self._resuming = False
                    self.wake.set()
                return
            # Account failures already have per-account retry spacing and a
            # three-attempt terminal path. They must not disable the entire
            # recovery pool, because unrelated accounts can still progress.
            self._no_progress_failures = min(
                RECOVERY_NO_PROGRESS_LIMIT, self._no_progress_failures + 1
            )

    def start(self) -> None:
        with self.lock:
            if any(thread.is_alive() for thread in self.threads):
                return
            self.halt.clear()
            self.wake.clear()
            if not self._claimed_emails:
                self.idle.set()
            self.threads = [
                threading.Thread(
                    target=self._loop,
                    name=f"idle-account-recovery-{index + 1}",
                    daemon=True,
                )
                for index in range(min(self.worker_count, RECOVERY_SCHEDULER_MAX_WORKERS))
            ]
            self.thread = self.threads[0]
        for thread in self.threads:
            thread.start()

    def request_stop(self) -> None:
        """Signal every recovery worker without waiting for network calls."""
        self.halt.set()
        self.wake.set()

    def stop(self, timeout: float = 45.0) -> None:
        self.request_stop()
        deadline = time.monotonic() + max(0.0, float(timeout))
        for thread in list(self.threads):
            thread.join(timeout=max(0.0, deadline - time.monotonic()))

    def wait_for_idle(self, stop_check: Callable = lambda: False) -> bool:
        while not self.idle.wait(timeout=0.2):
            if stop_check():
                return False
        return not stop_check()

    def _loop(self) -> None:
        # The application finishes startup reconciliation before constructing
        # this pool, so every worker can begin claiming work immediately.
        while not self.halt.is_set():
            try:
                self.cycle()
            except Exception as error:
                with self.lock:
                    active_count = len(self._claimed_emails)
                    self.state.update(
                        state="running" if active_count else "error",
                        active=bool(active_count),
                        active_count=active_count,
                        step="其他副线程仍在处理，异常任务稍后重试" if active_count else "副线程检查失败，稍后重试",
                        last_error=type(error).__name__,
                    )
                    if not active_count:
                        self.idle.set()
                self._emit_log(f"副线程检查失败 · {type(error).__name__}", "error")
            self.wake.wait(timeout=3)
            self.wake.clear()

    def _load_recovery_scan(self, loader: Callable) -> list[dict]:
        """Share one bounded account scan across all recovery workers.

        Every worker previously decoded the same large private SQLite payload
        every three seconds.  With 16 I/O workers that monopolised the Python
        process and starved the panel API.  A short shared snapshot is enough
        because claims and the account-operation lock still re-read and guard
        the authoritative row before any mutation.
        """
        with self._recovery_scan_lock:
            current = float(self.clock())
            if (
                self._recovery_scan_cached_at > 0
                and current - self._recovery_scan_cached_at < RECOVERY_SCAN_CACHE_SECONDS
            ):
                return self._recovery_scan_cache
            records = list(loader(self.accounts_path))
            # Rows are treated as immutable candidates.  Sharing this tuple is
            # important in full-power mode: dozens of waiting schedulers must
            # not duplicate the whole private recovery index every cycle.
            self._recovery_scan_cache = tuple(dict(row) for row in records)
            # Stamp after the query.  The previous pre-query timestamp made a
            # slow scan expire before it even completed, so every waiting
            # scheduler immediately repeated the same 2 GiB table scan.
            self._recovery_scan_cached_at = float(self.clock())
            return self._recovery_scan_cache

    def _drop_from_recovery_scan(self, email: str) -> None:
        target = str(email or "").strip().lower()
        if not target:
            return
        with self._recovery_scan_lock:
            had_rows = bool(self._recovery_scan_cache)
            self._recovery_scan_cache = tuple(
                row for row in self._recovery_scan_cache
                if str(row.get("email") or "").strip().lower() != target
            )
            if had_rows and not self._recovery_scan_cache:
                self._recovery_scan_cached_at = 0.0

    def release_scan_cache(self) -> int:
        """Release the reconstructible candidate snapshot while no worker is active."""
        with self.lock:
            if self._claimed_emails:
                return 0
        with self._recovery_scan_lock:
            rows = len(self._recovery_scan_cache)
            self._recovery_scan_cache = ()
            self._recovery_scan_cached_at = 0.0
            return rows

    def cycle(self) -> None:
        from common.account_store import load_recovery_candidates, upsert_account_record
        with self.lock:
            if self.halt.is_set():
                return
            if not self.enabled:
                if self.clock() < self._paused_scan_after:
                    return
                self._paused_scan_after = self.clock() + 30.0
        records = self._load_recovery_scan(load_recovery_candidates)
        pending_views = [
            (row, recovery_view(row))
            for row in records
            if recovery_view(row)["recovery_pending"]
        ]
        candidates = [row for row, _view in pending_views]
        busy_emails = self._busy_emails()
        ready = [row for row in candidates
                 if float(row.get("recovery_next_attempt_at") or 0) <= self.clock()
                 and str(row.get("email") or "").strip().lower() not in busy_emails]
        def recovery_priority(row: dict) -> int:
            phase = str(
                row.get("security_password_change_phase") or ""
            ).strip().lower()
            error = str(row.get("security_completion_error") or "").lower()
            if (
                row.get("security_password_change_pending") is True
                or row.get("password_reset_required") is True
                or phase in {"prepared", "retry_add", "submitted"}
                or "password_reset_http_409" in error
                or "password_already_set" in error
            ):
                return 0
            if (
                row.get("password_set") is True
                and (
                    not str(row.get("totp_secret") or "").strip()
                    or row.get("mfa_enabled") is not True
                    or bool(row.get("mfa_enrollment_pending"))
                )
            ):
                return 1
            if (
                row.get("registration_profile_required") is True
                or "registration_profile_information_required" in error
            ):
                return 2
            if row.get("registration_identity_required") is True:
                return 9
            return 5
        # Preserve the database's due-time/recency order within each class,
        # while ensuring resumable password/TOTP checkpoints are not starved
        # behind hundreds of permanent identity-gate rows.
        ready.sort(key=recovery_priority)
        later = [float(row["recovery_next_attempt_at"]) for row in candidates if float(row.get("recovery_next_attempt_at") or 0) > self.clock()]
        with self.lock:
            active_limit = self._active_worker_limit(len(candidates))
            self.state.update(pending_count=len(candidates), needs_credentials_count=0,
                              ready_count=len(ready),
                              active_limit=active_limit,
                              cooldown_count=len(later), next_attempt_at=min(later) if later else None)
            if self.halt.is_set() or not self.enabled:
                self.state.update(state="disabled", active=False, step="副线程补全已暂停")
                return
            if self.registration_busy() and not self.parallel_with_registration:
                self.state.update(state="paused", active=False, step="主线程优先，副线程进度已保存")
                return
        if not ready:
            if self._run_mailbox_retry_if_ready():
                return
            with self.lock:
                # Another worker may own every ready row. Do not overwrite its
                # running state with a false idle/waiting display.
                if not self._claimed_emails:
                    self.state.update(state="waiting" if candidates else "idle", active=False,
                        active_count=0, email="", work_kind="",
                        step="等待下一次副线程补全" if candidates else "暂无待补全任务")
                    self.idle.set()
            return
        with self.lock:
            # Recheck under the same lock used by wait_for_idle's active event.
            if len(self._claimed_emails) >= active_limit:
                return
            record = next(
                (
                    item for item in ready
                    if str(item.get("email") or "").strip().lower()
                    not in self._claimed_emails
                    and self._resource_key(item) not in self._claimed_resources
                ),
                None,
            )
            if record is None:
                return
            email = str(record["email"])
            if not self._claim(email, self._resource_key(record)):
                return
            control_generation = self._control_generation
            view = recovery_view(record)
            needs_profile = bool(view.get("needs_profile"))
            stored_attempts = max(
                0,
                int(record.get("secondary_recovery_attempts") or 0),
            )
            # Older rows can already contain 3/3 while lacking the transient
            # recycle_pending marker.  Never send another OTP for those rows;
            # go straight to the terminal recycle action.
            recycle_pending = (
                view.get("recovery_disposition") == "recycle_pending"
                or stored_attempts >= MAX_SECONDARY_RECOVERY_ATTEMPTS
            )
            identity_recycle = (
                view.get("recovery_block_reason") in {
                    "identity_verification_required",
                    "identity_verification_recycle_pending",
                }
            )
            no_network_reason = (
                view.get("recovery_block_reason") == "original_mfa_credentials_missing"
            )
            step = (
                "正在安全移入回收站"
                if recycle_pending or identity_recycle
                else "自动生成测试资料后继续补全"
                if needs_profile
                else "副线程正在补全原账号"
            )
            self.state.update(state="running", active=True, email=email, work_kind="account_recovery", step=step, last_error="")
            self._start_task_card(
                email,
                kind="account_recovery",
                step=step,
                attempt=min(
                    MAX_SECONDARY_RECOVERY_ATTEMPTS,
                    max(1, int(record.get("secondary_recovery_attempts") or 0) + 1),
                ),
            )

        pause_cause = ""
        attempted = False
        completed = False
        def stop_check() -> bool:
            nonlocal pause_cause
            with self.lock:
                if self.halt.is_set():
                    cause = "服务正在停止"
                elif not self.enabled:
                    cause = (
                        f"连续 {RECOVERY_NO_PROGRESS_LIMIT} 次补全未成功，系统暂停"
                        if self.pause_reason == "no_progress"
                        else "代理流量熔断，副线程已停止"
                        if self.pause_reason == "traffic_exhausted"
                        else "副线程已手动关闭"
                    )
                elif self._control_generation != control_generation:
                    cause = "副线程开关已切换，本次任务结束"
                elif not self.parallel_with_registration and self.registration_busy():
                    cause = "主注册任务优先"
                else:
                    return False
                if not pause_cause:
                    pause_cause = cause
            return True

        last_logged_error = ""

        def event(_index, status=None, **fields):
            nonlocal last_logged_error
            if "proxy" in fields:
                self._set_task_route(email, fields["proxy"])
            # The final pause message includes both the cause and the saved checkpoint.
            if status == "cancelled" and (pause_cause or stop_check()):
                return
            if status == "failed" and _unattempted_mailbox_slot(fields.get("error")):
                return  # The deferred result below reports this without a failure log.
            with self.lock:
                self.state.update(step=str(fields.get("step") or self.state["step"]))
                if fields.get("error"):
                    self.state["last_error"] = str(fields["error"])
            self._update_task_card(
                email,
                status="cancelled" if status == "cancelled" else "running",
                step=str(fields.get("step") or ""),
                error=str(fields.get("error") or ""),
            )
            if fields.get("error"):
                step_text = str(fields.get("step") or "")
                current_error = str(fields["error"]).strip()
                terminal_identity = "identity_verification_required" in current_error.lower()
                level = (
                    "warning"
                    if status == "cancelled" or "代理" in step_text or terminal_identity
                    else "error"
                )
                if current_error != last_logged_error:
                    self._emit_log(
                        f"副线程补全{'已暂停' if status == 'cancelled' else '失败'} · {email} · {current_error}",
                        level,
                    )
                    last_logged_error = current_error
            elif fields.get("step"):
                self._emit_log(f"副线程补全 · {email} · {fields['step']}", "success" if status == "success" else "warning" if status == "cancelled" else None)

        self._emit_log(f"副线程补全开始 · {email}")
        try:
            if identity_recycle:
                result = {
                    "recovery_outcome": "terminal_identity",
                    "error": "registration_identity_verification_required",
                }
            elif recycle_pending:
                result = {"recovery_outcome": "recycle_pending"}
            elif no_network_reason:
                reason = str(view.get("recovery_hint") or "该账号缺少可安全补全的检查点")
                event(1, "failed", error=reason, step="无法安全发起远端补全，本次计入有效失败")
                result = {"recovery_outcome": "effective_failure", "error": reason}
            else:
                if needs_profile:
                    with self.lock:
                        record, generated = ensure_registration_test_profile(email, self.accounts_path)
                    if generated:
                        self._emit_log(f"副线程补全 · {email} · 已自动生成并保存测试资料", "success")
                try:
                    attempted = True
                    result = self.runner(self.load_config(), email, self.accounts_path,
                        stop_check=stop_check, pause_check=lambda: False, task_event=event)
                except Exception as error:
                    result = {
                        "recovery_outcome": "no_attempt",
                        "recovery_retry_kind": "no_attempt",
                        "error": f"{type(error).__name__}: {error}"[:300],
                    }
                    event(1, "failed", error=result["error"], step="副线程本地检查未完成，本次不计补全次数")
            current = find_account(email, self.accounts_path) or record
            current_view = recovery_view(current)
            outcome = str((result or {}).get("recovery_outcome") or (result or {}).get("recovery_retry_kind") or "")
            if current_view.get("recovery_block_reason") in {
                "identity_verification_required",
                "identity_verification_recycle_pending",
            }:
                outcome = "terminal_identity"
            if outcome == "no_attempt" and _unattempted_mailbox_slot((result or {}).get("error")):
                outcome = "mailbox_slot_wait"
            if str(current.get("registration_state") or "") == "complete" or (
                result and result.get("registration_state") == "complete"
            ):
                current.update(
                    recovery_next_attempt_at=0,
                    auto_recovery_attempts=0,
                    identity_recovery_attempts=0,
                    secondary_recovery_attempts=0,
                    recovery_proxy_failures=0,
                    recovery_disposition="",
                    recovery_failure_kind="",
                    recovery_recycled_at="",
                )
                with self.lock:
                    self.state.update(state="idle", step="原账号补全完成", last_error="", next_attempt_at=None)
                self._emit_log(f"副线程补全成功 · {email}", "success")
                self._finish_task_card(email, "success", "原账号补全完成")
                upsert_account_record(current, self.accounts_path)
                self._notify_outcome(email, "complete")
                completed = True
            elif pause_cause or stop_check():
                step = f"{pause_cause}，已保存进度"
                with self.lock:
                    self.state.update(state="paused" if self.enabled else "disabled", step=step, last_error="")
                self._emit_log(f"副线程补全已暂停 · {email} · {step}", "warning")
                self._finish_task_card(email, "cancelled", step)
            elif outcome == "mailbox_slot_wait":
                attempted = False
                retry = self.clock() + SECONDARY_RETRY_INTERVAL_SECONDS
                step = "未取得邮箱槽位，本轮未开始；延后 10 分钟，不计入补全次数和全局暂停计数"
                current.update(recovery_next_attempt_at=retry, recovery_failure_kind="no_attempt", updated_at=now())
                upsert_account_record(current, self.accounts_path)
                with self.lock:
                    self.state.update(state="waiting", step=step, last_error="", next_attempt_at=retry)
                self._emit_log(f"副线程补全 · {email} · {step}", "warning")
                self._finish_task_card(email, "pending", step)
            elif outcome == "proxy_transport":
                proxy_failures = int(current.get("recovery_proxy_failures") or 0) + 1
                retry = self.clock() + SECONDARY_RETRY_INTERVAL_SECONDS
                current.update(recovery_proxy_failures=proxy_failures, recovery_next_attempt_at=retry,
                               recovery_failure_kind="proxy_transport", updated_at=now())
                with self.lock:
                    self.state.update(state="waiting", step="代理连接失败，已延后 10 分钟",
                                      next_attempt_at=retry)
                self._emit_log(f"副线程补全 · {email} · 代理连接失败，10 分钟内不重试", "warning")
                self._finish_task_card(email, "pending", "代理连接失败，已延后 10 分钟")
                upsert_account_record(current, self.accounts_path)
            elif outcome == "no_attempt":
                retry_delay = max(
                    SECONDARY_RETRY_INTERVAL_SECONDS,
                    float((result or {}).get("retry_after") or 0),
                )
                retry = self.clock() + retry_delay
                step = "本次未完成补全，已延后且不计补全次数"
                current.update(recovery_next_attempt_at=retry, recovery_failure_kind=outcome, updated_at=now())
                with self.lock:
                    self.state.update(state="waiting", step=step, last_error="", next_attempt_at=retry)
                self._emit_log(f"副线程补全 · {email} · {step}，不计入 3 次机会", "warning")
                self._finish_task_card(email, "pending", step)
                upsert_account_record(current, self.accounts_path)
            elif outcome == "mailbox_quarantined":
                # The pickup credential was already suspended before this
                # worker sent an OTP. Do not spend one of the three real
                # timeout attempts, and keep the previous timeout marker so
                # prepare_icloud_account_recovery can release the exact slot.
                retry = self.clock() + SECONDARY_RETRY_INTERVAL_SECONDS
                current.update(
                    recovery_next_attempt_at=retry,
                    recovery_failure_kind=str(
                        current.get("recovery_failure_kind") or "mailbox_code_timeout"
                    ),
                    updated_at=now(),
                )
                upsert_account_record(current, self.accounts_path)
                step = "邮箱仍在收码暂停期，本轮未发送验证码；10 分钟后复查，不计入 3 次机会"
                with self.lock:
                    self.state.update(state="waiting", step=step, next_attempt_at=retry)
                self._emit_log(f"副线程补全 · {email} · {step}", "warning")
                self._finish_task_card(email, "pending", step)
            else:
                already_exhausted = current_view.get("recovery_disposition") == "recycle_pending"
                terminal_identity = outcome == "terminal_identity"
                terminal_account = outcome == "terminal_account"
                mailbox_timeout = outcome == "mailbox_code_timeout"
                attempts = (
                    MAX_SECONDARY_RECOVERY_ATTEMPTS
                    if terminal_account
                    else int(current.get("secondary_recovery_attempts") or 0)
                )
                if (not already_exhausted and not terminal_account
                        and not terminal_identity):
                    attempts += 1
                failure_kind = str(
                    "identity_verification_required"
                    if outcome == "terminal_identity"
                    else "account_deactivated"
                    if outcome == "terminal_account"
                    else "mailbox_code_timeout"
                    if mailbox_timeout
                    else current.get("last_recovery_block_reason") or outcome or "completion_failed"
                )
                current.update(
                    secondary_recovery_attempts=attempts,
                    auto_recovery_attempts=attempts,
                    recovery_proxy_failures=0,
                    recovery_failure_kind=failure_kind,
                    identity_recovery_attempts=(attempts if current.get("registration_identity_required") else 0),
                    updated_at=now(),
                )
                if (
                    terminal_identity
                    or attempts >= MAX_SECONDARY_RECOVERY_ATTEMPTS
                    or already_exhausted
                ):
                    current.update(recovery_disposition="recycle_pending", recovery_next_attempt_at=0)
                    upsert_account_record(current, self.accounts_path)
                    try:
                        recycled = (
                            self._recycle_account(
                                email,
                                str(current.get("provider_ref") or ""),
                                terminal_reason=(
                                    "registration_identity_verification_required"
                                    if outcome == "terminal_identity"
                                    else "mailbox_issue_auto_delete"
                                    if mailbox_timeout
                                    else ""
                                ),
                            )
                        )
                    except Exception as error:
                        recycled = {"recycled": False, "error": f"{type(error).__name__}: {error}"[:300]}
                    latest = find_account(email, self.accounts_path) or current
                    identity_terminal = outcome == "terminal_identity"
                    terminal_label = (
                        "官方身份验证未通过"
                        if identity_terminal
                        else "邮箱验证码连续 3 次超时"
                        if mailbox_timeout
                        else "补全 3 次未完成"
                    )
                    if (recycled or {}).get("account_deleted"):
                        with self.lock:
                            self.state.update(
                                state="idle",
                                step=f"{terminal_label}，账号已永久删除",
                                last_error="",
                                next_attempt_at=None,
                            )
                        self._emit_log(
                            f"副线程{terminal_label} · {email} · 账号已永久删除",
                            "warning",
                        )
                        self._finish_task_card(
                            email,
                            "failed",
                            f"{terminal_label}，账号已永久删除",
                        )
                        self._notify_outcome(email, "deleted")
                    elif str(latest.get("registration_state") or "") == "complete":
                        latest.update(recovery_disposition="", secondary_recovery_attempts=0,
                                      auto_recovery_attempts=0, identity_recovery_attempts=0,
                                      recovery_proxy_failures=0, recovery_next_attempt_at=0,
                                      recovery_failure_kind="", recovery_recycled_at="", updated_at=now())
                        upsert_account_record(latest, self.accounts_path)
                        with self.lock:
                            self.state.update(state="idle", step="原账号已完成，取消回收", last_error="", next_attempt_at=None)
                        self._emit_log(f"副线程补全成功 · {email} · 已取消过期的回收动作", "success")
                        self._finish_task_card(email, "success", "原账号已完成，取消回收")
                        self._notify_outcome(email, "complete")
                    elif (recycled or {}).get("defer"):
                        retry_after = max(60, int((recycled or {}).get("retry_after") or 600))
                        retry = self.clock() + retry_after
                        # Keep the original account failure classification.
                        # A pickup probe/replacement delay must never overwrite
                        # the reason the account itself could not be completed.
                        latest.update(
                            # Exhausted rows stay on the recycle-only path.
                            # Clearing this marker used to send the account
                            # back through password/OTP recovery every ten
                            # minutes whenever a mailbox probe said "defer".
                            recovery_disposition="recycle_pending",
                            secondary_recovery_attempts=min(
                                MAX_SECONDARY_RECOVERY_ATTEMPTS,
                                max(0, int(latest.get("secondary_recovery_attempts") or 0)),
                            ),
                            auto_recovery_attempts=min(
                                MAX_SECONDARY_RECOVERY_ATTEMPTS,
                                max(0, int(latest.get("auto_recovery_attempts") or 0)),
                            ),
                            recovery_next_attempt_at=retry,
                            updated_at=now(),
                        )
                        upsert_account_record(latest, self.accounts_path)
                        if (recycled or {}).get("mailbox_healthy"):
                            step = (
                                "取件链接可访问；官方身份验证未通过，仅重试永久删除"
                                if identity_terminal
                                else "取件链接可访问；账号补全已达 3 次，仅重试永久删除"
                            )
                        elif (recycled or {}).get("missing_credential"):
                            step = "缺少原邮箱取件凭据；补全已停止，仅重试永久删除"
                        else:
                            step = "邮箱退役或状态核对未完成；补全已停止，仅重试永久删除"
                        with self.lock:
                            self.state.update(
                                state="waiting",
                                step=step,
                                last_error=str((recycled or {}).get("error") or "")[:300],
                                next_attempt_at=retry,
                            )
                        self._emit_log(
                            f"副线程{terminal_label} · {email} · {step}",
                            "warning",
                        )
                        self._finish_task_card(email, "pending", step, str((recycled or {}).get("error") or ""))
                    elif (recycled or {}).get("recycled"):
                        latest.update(recovery_disposition="recycled", recovery_next_attempt_at=0,
                                      recovery_recycled_at=now(), updated_at=now())
                        upsert_account_record(latest, self.accounts_path)
                        with self.lock:
                            self.state.update(state="idle", step=f"{terminal_label}，邮箱已移入回收站",
                                              last_error="", next_attempt_at=None)
                        self._emit_log(f"副线程{terminal_label} · {email} · 已安全移入回收站，账号凭据保留", "warning")
                        self._finish_task_card(email, "failed", f"{terminal_label}，邮箱已移入回收站")
                        self._notify_outcome(email, "recycled")
                    else:
                        retry = self.clock() + 60
                        latest.update(recovery_disposition="recycle_pending", recovery_next_attempt_at=retry,
                                      updated_at=now())
                        upsert_account_record(latest, self.accounts_path)
                        retry_step = f"{terminal_label}，等待重试永久删除"
                        with self.lock:
                            self.state.update(state="waiting", step=retry_step,
                                              last_error=str((recycled or {}).get("error") or ""), next_attempt_at=retry)
                        self._emit_log(f"副线程{terminal_label} · {email} · 永久删除暂未完成，稍后重试", "error")
                        self._finish_task_card(
                            email,
                            "failed",
                            retry_step,
                            str((recycled or {}).get("error") or ""),
                        )
                else:
                    retry = self.clock() + SECONDARY_RETRY_INTERVAL_SECONDS
                    current.update(recovery_disposition="", recovery_next_attempt_at=retry)
                    upsert_account_record(current, self.accounts_path)
                    if failure_kind == "mailbox_code_timeout":
                        retry_step = (
                            f"验证码已发出但收码超时，本次计入第 {attempts}/3 次；"
                            f"10 分钟后进行第 {attempts + 1}/3 次限时复查"
                        )
                    else:
                        retry_step = (
                            f"本次未完成，10 分钟后进行第 {attempts + 1}/3 次补全"
                        )
                    with self.lock:
                        self.state.update(state="waiting", step=retry_step,
                                          next_attempt_at=retry)
                    self._emit_log(
                        f"副线程补全 {attempts}/3 未完成 · {email} · {retry_step}",
                        "warning",
                    )
                    self._finish_task_card(
                        email,
                        "pending",
                        retry_step,
                        str((result or {}).get("error") or ""),
                    )
        finally:
            try:
                if attempted and (completed or not pause_cause):
                    self._note_recovery_result(completed=completed, generation=control_generation)
            finally:
                self._drop_from_recovery_scan(email)
                self._release_claim(email)
