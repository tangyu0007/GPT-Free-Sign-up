"""Registration task wave planning and per-proxy concurrency control."""

from __future__ import annotations

import asyncio
import threading
from contextlib import asynccontextmanager, contextmanager
from typing import AsyncIterator, Callable, Iterator

from mail.parsing import base_mailbox_address
from proxy_util import normalize_proxy_url
from register.sessions import JobCancelled
from common.registration_concurrency import DISPATCH_CONTROLLER


class _ProcessProxyGate:
    """One process-wide lock plus a reference count for one normalized proxy."""

    __slots__ = ("lock", "users")

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.users = 0


_PROCESS_PROXY_GATES_LOCK = threading.Lock()
_PROCESS_PROXY_GATES: dict[str, _ProcessProxyGate] = {}


def _reserve_process_proxy_gate(key: str) -> _ProcessProxyGate:
    with _PROCESS_PROXY_GATES_LOCK:
        gate = _PROCESS_PROXY_GATES.get(key)
        if gate is None:
            gate = _ProcessProxyGate()
            _PROCESS_PROXY_GATES[key] = gate
        gate.users += 1
        return gate


def _release_process_proxy_gate(key: str, gate: _ProcessProxyGate) -> None:
    with _PROCESS_PROXY_GATES_LOCK:
        gate.users = max(0, gate.users - 1)
        if gate.users == 0 and _PROCESS_PROXY_GATES.get(key) is gate:
            _PROCESS_PROXY_GATES.pop(key, None)


@contextmanager
def process_proxy_slot(
    proxy: str,
    *,
    stop_check: Callable[[], bool],
    on_wait: Callable[[], None] = lambda: None,
) -> Iterator[None]:
    """Synchronously share the same per-proxy gate used by async batches."""
    key = normalize_proxy_url(proxy)
    gate = _reserve_process_proxy_gate(key) if key else None
    acquired = False
    try:
        if gate is not None:
            acquired = gate.lock.acquire(blocking=False)
            if not acquired:
                on_wait()
                while not acquired:
                    if stop_check():
                        raise JobCancelled("stop requested while waiting for process proxy")
                    acquired = gate.lock.acquire(timeout=0.05)
        if stop_check():
            raise JobCancelled("stop requested before proxy operation")
        yield
    finally:
        if gate is not None:
            if acquired:
                gate.lock.release()
            _release_process_proxy_gate(key, gate)


class ProxyConcurrencyLimiter:
    """Keep each proxy exclusive across batches, threads and event loops."""

    def __init__(self) -> None:
        self._slots: dict[str, asyncio.BoundedSemaphore] = {}

    @asynccontextmanager
    async def slot(
        self,
        proxy: str,
        *,
        stop_check: Callable[[], bool],
        on_wait: Callable[[], None],
    ) -> AsyncIterator[None]:
        key = normalize_proxy_url(proxy)
        gate = self._slots.setdefault(key, asyncio.BoundedSemaphore(1)) if key else None
        process_gate: _ProcessProxyGate | None = None
        process_gate_acquired = False
        if gate is not None:
            if gate.locked():
                on_wait()
                while True:
                    if stop_check():
                        raise JobCancelled("stop requested while waiting for proxy")
                    try:
                        await asyncio.wait_for(gate.acquire(), timeout=0.25)
                        break
                    except asyncio.TimeoutError:
                        continue
            else:
                await gate.acquire()
        try:
            if key:
                process_gate = _reserve_process_proxy_gate(key)
                process_gate_acquired = process_gate.lock.acquire(blocking=False)
                if not process_gate_acquired:
                    on_wait()
                    while True:
                        if stop_check():
                            raise JobCancelled("stop requested while waiting for process proxy")
                        if process_gate.lock.acquire(blocking=False):
                            process_gate_acquired = True
                            break
                        await asyncio.sleep(0.05)
            if stop_check():
                raise JobCancelled("stop requested before registration")
            controller = DISPATCH_CONTROLLER.get()
            if controller is None:
                yield
            else:
                async with controller.slot(stop_check):
                    yield
        finally:
            if process_gate is not None:
                if process_gate_acquired:
                    process_gate.lock.release()
                _release_process_proxy_gate(key, process_gate)
            if gate is not None:
                gate.release()


async def run_registration_thread(function, /, *args, **kwargs):
    """Keep the proxy slot until a cancelled synchronous worker has exited."""
    worker = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        # Cancelling to_thread cannot stop its thread. Releasing the caller's
        # proxy slot now would let another task use the same proxy concurrently.
        while not worker.done():
            try:
                await asyncio.shield(worker)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not worker.cancelled():
            worker.exception()
        raise


def _is_alias(email: str) -> bool:
    address = str(email or "").strip().lower()
    return "@" in address and "+" in address.rsplit("@", 1)[0]


def build_registration_waves(
    emails: list[str],
    concurrency: int,
    *,
    fixed_alias_batch: bool = False,
) -> list[tuple[list[int], bool]]:
    """Return 1-based task-index waves and whether each wave is an alias pair.

    Complete adjacent alias pairs run as isolated waves. The next pair is not
    dispatched until both tasks in the current wave have fully returned.
    Non-paired tasks retain ordinary concurrency-based batching.
    """
    task_count = len(emails)
    if task_count <= 0:
        return []
    if fixed_alias_batch:
        return [(list(range(1, task_count + 1)), task_count == 2)]

    width = max(1, int(concurrency or 1))
    waves: list[tuple[list[int], bool]] = []
    regular: list[int] = []

    def flush_regular() -> None:
        if regular:
            # The scheduler's semaphore keeps this wave at ``width`` active
            # tasks and immediately backfills a freed slot, matching the
            # original behavior for non-paired registrations.
            waves.append((list(regular), False))
            regular.clear()

    index = 0
    while index < task_count:
        email = emails[index]
        paired = bool(
            index + 1 < task_count
            and _is_alias(email)
            and _is_alias(emails[index + 1])
            and base_mailbox_address(email)
            == base_mailbox_address(emails[index + 1])
        )
        if paired:
            flush_regular()
            waves.append(([index + 1, index + 2], True))
            index += 2
            continue
        regular.append(index + 1)
        index += 1
    flush_regular()
    return waves
