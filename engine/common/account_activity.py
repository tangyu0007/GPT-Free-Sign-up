"""Process-wide mutual exclusion for operations on one account identity."""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Callable, Iterator

class _AccountGate:
    """One re-entrant lock and its holder/waiter reference count."""

    __slots__ = ("lock", "users")

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.users = 0


_ACCOUNT_GATES_LOCK = threading.Lock()
_ACCOUNT_GATES: dict[str, _AccountGate] = {}


def _normalize_email(email: str) -> str:
    return str(email or "").strip().lower()


def _reserve_gate(email: str) -> _AccountGate:
    with _ACCOUNT_GATES_LOCK:
        gate = _ACCOUNT_GATES.get(email)
        if gate is None:
            gate = _AccountGate()
            _ACCOUNT_GATES[email] = gate
        gate.users += 1
        return gate


def _release_gate(email: str, gate: _AccountGate) -> None:
    with _ACCOUNT_GATES_LOCK:
        gate.users = max(0, gate.users - 1)
        if gate.users == 0 and _ACCOUNT_GATES.get(email) is gate:
            _ACCOUNT_GATES.pop(email, None)


def active_account_emails() -> set[str]:
    """Return a stable snapshot containing both holders and queued waiters."""
    with _ACCOUNT_GATES_LOCK:
        return set(_ACCOUNT_GATES)


@contextmanager
def account_operation(
    email: str,
    *,
    stop_check: Callable[[], bool],
    on_wait: Callable[[], None] = lambda: None,
) -> Iterator[None]:
    """Serialize account work by normalized email and allow queued work to stop.

    ``RLock`` deliberately permits a caller to nest helpers for the same email
    on one thread without deadlocking.  Registry entries are reserved before
    acquisition so scheduling code can avoid identities that already have a
    holder or waiter.
    """
    from register.sessions import JobCancelled

    address = _normalize_email(email)
    if not address:
        if stop_check():
            raise JobCancelled("stop requested before account operation")
        yield
        return

    gate = _reserve_gate(address)
    acquired = False
    try:
        acquired = gate.lock.acquire(blocking=False)
        if not acquired:
            on_wait()
            while not acquired:
                if stop_check():
                    raise JobCancelled("stop requested while waiting for account operation")
                acquired = gate.lock.acquire(timeout=0.05)
        if stop_check():
            raise JobCancelled("stop requested before account operation")
        yield
    finally:
        if acquired:
            gate.lock.release()
        _release_gate(address, gate)
