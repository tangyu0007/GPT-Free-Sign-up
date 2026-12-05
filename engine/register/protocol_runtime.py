"""Per-task runtime settings for the synchronous protocol registrar."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
import time
from typing import Iterator


def _as_bool(value: object, default: bool) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value or "").strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return default


def _as_positive(value: object, default: float, *, minimum: float = 0.1) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return default
    return max(minimum, parsed)


@dataclass(frozen=True)
class ProtocolRuntimeSettings:
    """Immutable settings carried by one protocol registration task."""

    tls_verify: bool | str = True
    request_timeout: float = 30.0
    connect_timeout: float = 10.0
    oauth_timeout: float = 60.0
    sentinel_http_timeout: float = 30.0
    sentinel_worker_timeout: float = 90.0
    sentinel_bootstrap_cache_ttl: float = 300.0
    sentinel_sdk_cache_ttl: float = 86400.0
    sentinel_behavior_duration_ms: int = 4200
    sentinel_native_enabled: bool = False
    sentinel_vm_concurrency: int = 16
    sentinel_worker_persistent: bool = True
    sentinel_worker_pool_size: int = 32
    # /api/auth/session already supplies the AT, session cookie and account id.
    # The extra /backend-api/me request is useful for diagnostics, but is not a
    # registration boundary and costs one more proxied request per account.
    verify_chatgpt_me: bool = False
    enable_totp_after_register: bool = True
    # The panel can release the high-volume signup slot as soon as the remote
    # account and a verified ChatGPT session have been persisted. Password and
    # TOTP completion then continue in the independent recovery workers.
    defer_security_after_account_created: bool = False
    prefer_password_first_on_email_landing: bool = False
    account_timeout: float = 480.0
    economy_mode: bool = False
    observe_proxy_exit: bool = True
    deadline: float | None = None

    @classmethod
    def from_config(cls, registration: dict | None = None) -> "ProtocolRuntimeSettings":
        cfg = registration if isinstance(registration, dict) else {}
        ca_bundle = str(cfg.get("protocol_ca_bundle") or "").strip()
        tls_verify: bool | str = ca_bundle or _as_bool(
            cfg.get("protocol_tls_verify"), True
        )
        return cls(
            tls_verify=tls_verify,
            request_timeout=_as_positive(
                cfg.get("protocol_request_timeout"), 30.0
            ),
            connect_timeout=_as_positive(
                cfg.get("protocol_connect_timeout"), 10.0
            ),
            oauth_timeout=_as_positive(cfg.get("protocol_oauth_timeout"), 60.0),
            sentinel_http_timeout=_as_positive(
                cfg.get("protocol_sentinel_timeout"), 30.0
            ),
            sentinel_worker_timeout=_as_positive(
                cfg.get("protocol_sentinel_worker_timeout"), 90.0
            ),
            sentinel_bootstrap_cache_ttl=max(
                0.0,
                _as_positive(
                    cfg.get("protocol_sentinel_bootstrap_cache_ttl"),
                    300.0,
                    minimum=0.0,
                ),
            ),
            sentinel_sdk_cache_ttl=max(
                0.0,
                _as_positive(
                    cfg.get("protocol_sentinel_sdk_cache_ttl"),
                    86400.0,
                    minimum=0.0,
                ),
            ),
            sentinel_behavior_duration_ms=int(
                _as_positive(
                    cfg.get("protocol_sentinel_behavior_duration_ms"),
                    4200.0,
                    minimum=500.0,
                )
            ),
            sentinel_native_enabled=_as_bool(
                cfg.get("protocol_sentinel_native_enabled"), False
            ),
            sentinel_vm_concurrency=int(
                _as_positive(
                    cfg.get("protocol_sentinel_vm_concurrency"),
                    16.0,
                    minimum=1.0,
                )
            ),
            sentinel_worker_persistent=_as_bool(
                cfg.get("protocol_sentinel_worker_persistent"), True
            ),
            sentinel_worker_pool_size=int(
                _as_positive(
                    cfg.get("protocol_sentinel_worker_pool_size"),
                    32.0,
                    minimum=1.0,
                )
            ),
            verify_chatgpt_me=_as_bool(cfg.get("protocol_verify_me"), False),
            enable_totp_after_register=_as_bool(
                cfg.get("protocol_enable_totp_after_register"), True
            ),
            defer_security_after_account_created=_as_bool(
                cfg.get("protocol_defer_security_after_account_created"), False
            ),
            prefer_password_first_on_email_landing=_as_bool(
                cfg.get("protocol_prefer_password_first_on_email_landing"), False
            ),
            account_timeout=_as_positive(
                cfg.get("protocol_account_timeout") or cfg.get("timeout"),
                480.0,
            ),
            economy_mode=_as_bool(cfg.get("economy_mode"), False),
        )

    def with_deadline(self, deadline: float) -> "ProtocolRuntimeSettings":
        return replace(self, deadline=float(deadline))

    def for_proxy_attempt(self, attempt: int) -> "ProtocolRuntimeSettings":
        if not self.economy_mode:
            return replace(self, observe_proxy_exit=int(attempt) == 0)
        # A dead residential exit should release its registration slot quickly.
        # Successful accounts still record the same sticky-session exit at the
        # completion boundary, so this does not weaken one-account/one-IP or
        # one-account/one-fingerprint behaviour.
        return replace(
            self,
            request_timeout=min(self.request_timeout, 15.0),
            oauth_timeout=min(self.oauth_timeout, 30.0),
            sentinel_http_timeout=min(self.sentinel_http_timeout, 20.0),
            observe_proxy_exit=False,
        )

    def expired(self) -> bool:
        return self.deadline is not None and time.monotonic() >= self.deadline

    def timeout_for(self, requested: float) -> float:
        value = max(0.1, float(requested))
        if self.deadline is None:
            return value
        return max(0.1, min(value, self.deadline - time.monotonic()))

    def transport_timeout_for(self, requested: float) -> float | tuple[float, float]:
        """Limit slow proxy handshakes without shortening a connected request."""
        total = self.timeout_for(requested)
        if total <= 0.2:
            return total
        connect = min(max(0.1, self.connect_timeout), max(0.1, total - 0.1))
        return connect, max(0.1, total - connect)


_DEFAULT_RUNTIME = ProtocolRuntimeSettings()
_CURRENT_RUNTIME: ContextVar[ProtocolRuntimeSettings] = ContextVar(
    "protocol_runtime_settings", default=_DEFAULT_RUNTIME
)


def current_runtime_settings() -> ProtocolRuntimeSettings:
    return _CURRENT_RUNTIME.get()


@contextmanager
def activate_runtime(settings: ProtocolRuntimeSettings) -> Iterator[None]:
    token = _CURRENT_RUNTIME.set(settings)
    try:
        yield
    finally:
        _CURRENT_RUNTIME.reset(token)
