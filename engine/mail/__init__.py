# -*- coding: utf-8 -*-
"""Mail providers for GPT registration OTP.

Supported:
  - outlook_token: email----password----client_id----refresh_token  (Graph / IMAP)
  - icloud_api:    email----api_key  (https://mail-api.example.invalid Hide My Email API)
  - domain_api:    auto-created custom-domain mailboxes via Freemail-compatible API
  - maddy_webui:   auto-created maddy mailboxes via maddy-webui automation API
  - fastmail_api:  server-managed Fastmail alias pool via mailcode-api
"""

from __future__ import annotations

import hashlib
import contextvars
import ipaddress
import imaplib
import json
import logging
import math
import os
import re
import secrets
import string
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from email import message_from_bytes, policy
from email.header import decode_header, make_header
from email.utils import parsedate_to_datetime
from itertools import islice
from pathlib import Path
from threading import Lock, RLock, local
from typing import Any, Callable
from urllib.parse import quote, urlparse

import requests
from urllib3.exceptions import InsecureRequestWarning

from mail.parsing import (
    CANONICAL_PROVIDER_TYPES,
    ICLOUD_PROVIDER_TYPES,
    OUTLOOK_PROVIDER_TYPES,
    SUPPORTED_PROVIDER_TYPES,
    base_mailbox_address,
    extract_code as _extract_code,
    normalize_provider_type,
    parse_domain_mailboxes,
    parse_fastmail_accounts,
    parse_icloud_credentials,
    parse_outlook_credentials,
)
from mail.pickup import (
    PickupResponseError, PickupResponseParser, pickup_json_fallback_url,
    pickup_recipient_addresses, pickup_visible_text,
)
from common.mailbox_pickup_health import (
    pickup_health_quarantined, pickup_health_snapshot, pickup_health_record_code_timeout,
    is_mailbox_code_timeout, pickup_health_key,
)
from common.network_audit_adapter import instrument_network_session

try:
    import fcntl  # type: ignore
except Exception:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

logger = logging.getLogger(__name__)
PICKUP_DIAGNOSTIC_SINK: contextvars.ContextVar[Callable[[str], None] | None] = contextvars.ContextVar(
    "mail_pickup_diagnostic_sink", default=None
)


def _pickup_recipient_shape(raw: Any) -> str:
    """Bounded schema of fixed field paths/types, with no upstream values."""
    fields: set[str] = set()
    remaining = 200
    type_names = {str: "str", list: "list", dict: "dict", int: "int",
                  float: "float", bool: "bool", type(None): "null"}
    # Canonical output names are local constants. Unknown/dynamic keys never
    # become paths, including unrecognised header.name values.
    names = {name.casefold(): name for name in (
        "to", "to_addrs", "recipients", "recipient", "email", "address", "emailAddress", "value",
        "messages", "message", "data", "result", "list", "mail", "latest",
        "body", "body_text", "body_html", "text", "text_content", "content", "preview", "html", "html_content",
        "code", "otp", "verification_code", "latest_code",
    )}
    header_names = {"to": "To", "delivered-to": "Delivered-To"}

    def allowed_name(value: Any, mapping: dict[str, str]) -> str | None:
        if not isinstance(value, str) or len(value) > 64:
            return None
        return mapping.get(value.strip().casefold())

    def describe(value: Any, path: str) -> None:
        fields.add(path + ":" + type_names.get(type(value), "other"))

    def headers(node: Any, path: str, depth: int) -> None:
        nonlocal remaining
        if remaining <= 0 or depth > 8:
            return
        remaining -= 1
        if isinstance(node, dict):
            for key, value in islice(node.items(), 100):
                name = allowed_name(key, header_names)
                if name:
                    location = path + "." + name
                    describe(value, location)
                    visit(value, location, depth + 1)
        elif isinstance(node, list):
            for item in node[:100]:
                if remaining <= 0:
                    break
                remaining -= 1
                if not isinstance(item, dict):
                    continue
                # Read only the two fixed metadata keys; a header's arbitrary
                # name is compared with the allowlist and is never emitted.
                metadata = {}
                for key, value in islice(item.items(), 100):
                    name = allowed_name(key, {"name": "name", "value": "value"})
                    if name:
                        metadata[name] = value
                name = allowed_name(metadata.get("name"), header_names)
                if name and "value" in metadata:
                    location = path + "[]." + name + ".value"
                    describe(metadata["value"], location)
                    visit(metadata["value"], location, depth + 1)

    def visit(node: Any, path: str, depth: int) -> None:
        nonlocal remaining
        if remaining <= 0 or depth > 8:
            return
        remaining -= 1
        if isinstance(node, list):
            for item in node[:100]:
                visit(item, path + "[]", depth + 1)
        elif isinstance(node, dict):
            for key, value in islice(node.items(), 100):
                if allowed_name(key, {"headers": "headers"}):
                    location = path + ".headers"
                    describe(value, location)
                    headers(value, location, depth + 1)
                    continue
                name = allowed_name(key, names)
                if name:
                    location = path + "." + name
                    describe(value, location)
                    if isinstance(value, (dict, list)):
                        visit(value, location, depth + 1)

    visit(raw, "root", 0)
    return ",".join(sorted(fields)[:20])[:1600] or "none"

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
STATE_FILE = DATA_DIR / "outlook_token_state.json"  # shared mailbox state (all providers)
ACCOUNT_TRASH_FILE = DATA_DIR / "account_trash.json"
CDKS_FILE = DATA_DIR / "cdks.json"

OUTLOOK_TOKEN_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/token"
OUTLOOK_GRAPH_MESSAGES_URL = "https://graph.microsoft.com/v1.0/me/messages"
# 个人 MSA 多数 token 未授权 Mail.Read → AADSTS70000；优先用 IMAP
OUTLOOK_GRAPH_SCOPE = "offline_access https://graph.microsoft.com/Mail.Read"
OUTLOOK_IMAP_SCOPE = "offline_access https://outlook.office.com/IMAP.AccessAsUser.All"


SPLIT_SLOTS_PER_MAILBOX = 1


def split_mailbox_address(email: str, slot: int = 1) -> str:
    """Return a stable plus-address for one of a mailbox's alias slots."""
    base = base_mailbox_address(str(email or "").strip().lower())
    if "@" not in base:
        return base
    local, domain = base.rsplit("@", 1)
    slot_number = max(1, int(slot or 1))
    # Slot 1 preserves the address generated by earlier releases. Additional
    # slots use a distinct deterministic seed, so restarts never change them.
    seed = base if slot_number == 1 else f"{base}#split-slot-{slot_number}"
    tag = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]
    return f"{local}+split{tag}@{domain}"


def split_mailbox_addresses(
    email: str,
    count: int = SPLIT_SLOTS_PER_MAILBOX,
) -> list[str]:
    return [
        split_mailbox_address(email, slot)
        for slot in range(1, max(0, int(count or 0)) + 1)
    ]


def is_split_mailbox_address(email: str) -> bool:
    address = str(email or "").strip().lower()
    return bool(address and "+" in address.rsplit("@", 1)[0])


def _requested_mailbox_slot(requested: str, credential_email: str) -> str:
    credential = str(credential_email or "").strip().lower()
    wanted = str(requested or "").strip().lower()
    if not wanted:
        return credential
    return wanted if base_mailbox_address(wanted) == base_mailbox_address(credential) else ""


def _normalize_domain_values(raw: Any) -> list[str]:
    values: list[str] = []
    if isinstance(raw, list):
        values = [str(item or "").strip().lower() for item in raw]
    elif isinstance(raw, str):
        values = [
            item.strip().lower()
            for item in re.split(r"[,;\s]+", raw)
            if item.strip()
        ]
    seen: set[str] = set()
    out: list[str] = []
    for value in values:
        if value and value not in seen:
            seen.add(value)
            out.append(value)
    return out


OUTLOOK_DEFAULT_IMAP_HOST = "outlook.office365.com"

ICLOUD_API_DEFAULT_BASE = "https://mail-api.example.invalid"
DOMAIN_API_DEFAULT_BASE = "https://mail.example.invalid"
DOMAIN_API_DEFAULT_CAPACITY = 500
DOMAIN_API_DEFAULT_LOCAL_LENGTH = 12
MADDY_WEBUI_DEFAULT_BASE = "https://192.0.2.10/api"
MADDY_WEBUI_DEFAULT_HOST = "mail-admin.example.invalid"
MADDY_WEBUI_DEFAULT_CAPACITY = 500
MADDY_WEBUI_DEFAULT_LOCAL_LENGTH = 12
# Legacy Maddy domain that must stay out of future mailbox selection.
MADDY_WEBUI_DEFAULT_BLOCKED_DOMAINS = ("mail.example.invalid",)

FASTMAIL_API_DEFAULT_BASE = "http://127.0.0.1:8686"
FASTMAIL_API_DEFAULT_CAPACITY = 500
# mailcode-api caps the server-side long poll (CODE_WAIT_MAX_SECONDS, default 60s).
FASTMAIL_WAIT_REQUEST_MAX_SECONDS = 60
FASTMAIL_CAPACITY_CACHE_TTL = 45.0
_FASTMAIL_ACQUIRE_ROTATION_LOCK = Lock()
_FASTMAIL_ACQUIRE_ROTATION = 0
_FASTMAIL_CAPACITY_CACHE_LOCK = Lock()
_FASTMAIL_CAPACITY_CACHE: dict[tuple[str, str], tuple[float, dict[str, int]]] = {}


def _maddy_blocked_domains(entry: dict[str, Any] | None = None) -> set[str]:
    blocked = set(_normalize_domain_values(list(MADDY_WEBUI_DEFAULT_BLOCKED_DOMAINS)))
    if isinstance(entry, dict):
        blocked.update(_normalize_domain_values(entry.get("blocked_domains")))
    return {domain for domain in blocked if domain}


ICLOUD_WAIT_MAX_AGE_SECONDS = 600
ICLOUD_RESYNC_INTERVAL_SECONDS = 15.0
# The provider supports a 60-second long poll. Keep the client read timeout
# longer than that so a slow upstream response is not turned into a false
# polling failure every 15 seconds.
ICLOUD_WAIT_REQUEST_MAX_SECONDS = 60
ICLOUD_WAIT_HTTP_RETRIES = 2
ICLOUD_TRANSIENT_HTTP_STATUSES = {408, 425, 429, 500, 502, 503, 504}
# Private pickup links can hold a request for about 30 seconds before replying
# with HTTP 200 and no code. Both the probe and a live read must outlast it.
PRIVATE_PICKUP_READ_TIMEOUT_SECONDS = 40.0
_PICKUP_PUBLIC_ERROR_CODES = frozenset({
    "UPSTREAM_UNREACHABLE", "UPSTREAM_TIMEOUT", "UPSTREAM_ERROR",
    "RATE_LIMITED", "TOO_MANY_REQUESTS", "SERVICE_UNAVAILABLE",
    "replace", "expired", "limit", "error", "invalid",
    "bad_address", "unused", "closed",
})


def _pickup_public_error_code(payload: Any) -> str:
    """Expose only known error identifiers, never response text or secrets."""
    if not isinstance(payload, dict):
        return ""
    error = payload.get("error")
    values = (
        payload.get("upstream_error_code"), payload.get("error_code"),
        error.get("code") if isinstance(error, dict) else error,
        payload.get("status"),
    )
    for value in values:
        if isinstance(value, str) and value.strip() in _PICKUP_PUBLIC_ERROR_CODES:
            return value.strip()
    return ""
_mailbox_state_lock = Lock()
IN_USE_STALE_SECONDS = 15 * 60  # longer than the default 8-minute registration timeout
AUTO_RETRY_RESERVED_STATE = "auto_retry_reserved"
UNAVAILABLE_STATES = {"used", "token_invalid", "failed", "pickup_pending", AUTO_RETRY_RESERVED_STATE}
RATE_LIMIT_COOLDOWN_SECONDS = 30 * 60
BJ_TZ = timezone(timedelta(hours=8))
OTP_CODE_GRACE_SECONDS = 5.0

# External APIs: prefer direct (no system proxy)
_NO_PROXY = {"http": None, "https": None}
_DOMAIN_API_SESSION_CACHE_LOCK = Lock()
_DOMAIN_API_SESSION_CACHE: dict[tuple[str, str, str], dict[str, Any]] = {}
_PICKUP_SOURCE_HEALTH_LOCK = Lock()
_PICKUP_SOURCE_HEALTH: dict[str, tuple[float, bool]] = {}
_PICKUP_SOURCE_FAILURES: dict[str, tuple[float, set[str]]] = {}


def _pickup_source(url: str) -> str:
    """Identify a supplier without retaining or logging its private inbox path."""
    parsed = urlparse(str(url or ""))
    if parsed.scheme.lower() not in {"https", "http"} or not parsed.hostname:
        return ""
    try:
        port = parsed.port or (443 if parsed.scheme.lower() == "https" else 80)
    except ValueError:
        return ""
    return f"{parsed.scheme.lower()}://{parsed.hostname.lower()}:{port}"


def _record_pickup_source_result(
    url: str, *, success: bool = False, transient_error: bool = False,
    rate_limited: bool = False,
) -> None:
    """Expire a positive preflight after a supplier-wide live pickup failure.

    A single broken private link must not disable every mailbox on the host.
    Three different links failing within 30 seconds, or an explicit 429,
    temporarily block new registration batches. Existing accounts stay saved.
    """
    source = _pickup_source(url)
    if not source:
        return
    now = time.monotonic()
    with _PICKUP_SOURCE_HEALTH_LOCK:
        if success:
            # A single inbox can work while the supplier is failing other
            # inboxes. Keep distinct transient failures for their full window
            # so an interleaved success cannot hide a source-wide outage.
            failures = _PICKUP_SOURCE_FAILURES.get(source)
            if failures and now - failures[0] >= 30.0:
                _PICKUP_SOURCE_FAILURES.pop(source, None)
            previous = _PICKUP_SOURCE_HEALTH.get(source)
            if not (previous and previous[0] > now and previous[1] is False):
                _PICKUP_SOURCE_HEALTH[source] = (now + 60.0, True)
            return
        if not transient_error and not rate_limited:
            return
        started, failed_links = _PICKUP_SOURCE_FAILURES.get(source, (now, set()))
        if now - started >= 30.0:
            started, failed_links = now, set()
        failed_links.add(hashlib.sha256(str(url).encode("utf-8")).hexdigest())
        _PICKUP_SOURCE_FAILURES[source] = (started, failed_links)
        if rate_limited or len(failed_links) >= 3:
            _PICKUP_SOURCE_HEALTH[source] = (now + 30.0, False)


def _http_session() -> requests.Session:
    s = requests.Session()
    s.trust_env = False
    s.proxies = _NO_PROXY
    return instrument_network_session(s, "mail_pickup", "direct")


def available_emails_with_responsive_pickup(
    mail_config: dict[str, Any], emails: list[str], *,
    timeout: float = PRIVATE_PICKUP_READ_TIMEOUT_SECONDS,
) -> tuple[list[str], int]:
    """Avoid starting signups against an unresponsive iCloud pickup source.

    Probe at most two configured inbox URLs per source.  The probe is read-only
    and never logs a private pickup URL, response body, or verification code.
    Only HTTP 200 proves the pickup URL can serve an inbox. Timeouts and all
    non-200 responses (including invalid or expired 4xx links) do not. A
    source outage is cached briefly so rolling batches do not hammer
    it, while a healthy source is still checked again after one minute.
    """
    if not emails:
        return [], 0
    requested = {base_mailbox_address(str(email).strip().lower()) for email in emails}
    source_by_email: dict[str, str] = {}
    samples: dict[str, list[str]] = {}
    for entry in _iter_provider_entries(mail_config, provider_type="icloud_api"):
        for credential in parse_icloud_credentials(
            str(entry.get("mailboxes") or entry.get("pool") or "")
        ):
            address = str(credential.get("email") or "").strip().lower()
            if address not in requested:
                continue
            url = str(credential.get("api_key") or "").strip()
            source = _pickup_source(url)
            if not source:
                continue
            source_by_email[address] = source
            source_samples = samples.setdefault(source, [])
            if len(source_samples) < 2 and url not in source_samples:
                source_samples.append(url)

    now = time.monotonic()
    source_ok: dict[str, bool] = {}
    with _PICKUP_SOURCE_HEALTH_LOCK:
        for source in samples:
            cached = _PICKUP_SOURCE_HEALTH.get(source)
            if cached and cached[0] > now:
                source_ok[source] = cached[1]

    def probe(url: str) -> bool:
        session = _http_session()
        try:
            with session.get(
                url, headers={"Accept": "application/json, text/plain"},
                timeout=(min(5.0, timeout / 2), timeout),
                allow_redirects=False, stream=True,
            ) as response:
                if response.status_code != 200:
                    return False
                # A 200 response means the private link answered, but an
                # explicit upstream outage still cannot deliver a new OTP.
                # Inspect only a bounded sample; never log the body or URL.
                sample = bytearray()
                for chunk in response.iter_content(chunk_size=512):
                    if chunk:
                        sample.extend(chunk)
                    if len(sample) > 8192:
                        break
                if len(sample) <= 8192:
                    try:
                        payload = json.loads(sample)
                    except (ValueError, UnicodeDecodeError, TypeError):
                        payload = None
                    if isinstance(payload, dict) and (
                        _pickup_public_error_code(payload) in {
                            "UPSTREAM_UNREACHABLE", "UPSTREAM_TIMEOUT",
                            "UPSTREAM_ERROR", "SERVICE_UNAVAILABLE",
                        }
                        or payload.get("wait_reason") == "upstream_retry"
                    ):
                        return False
                return True
        except requests.RequestException:
            return False
        finally:
            session.close()

    unchecked = {source: urls for source, urls in samples.items() if source not in source_ok}
    if unchecked:
        with ThreadPoolExecutor(max_workers=min(4, sum(len(v) for v in unchecked.values()))) as pool:
            results = {
                source: [pool.submit(probe, url) for url in urls]
                for source, urls in unchecked.items()
            }
            for source, futures in results.items():
                healthy = any(future.result() for future in futures)
                with _PICKUP_SOURCE_HEALTH_LOCK:
                    current = _PICKUP_SOURCE_HEALTH.get(source)
                    if current and current[0] > time.monotonic() and current[1] is False:
                        healthy = False
                    else:
                        if healthy:
                            failures = _PICKUP_SOURCE_FAILURES.get(source)
                            if failures and time.monotonic() - failures[0] >= 30.0:
                                _PICKUP_SOURCE_FAILURES.pop(source, None)
                        _PICKUP_SOURCE_HEALTH[source] = (
                            time.monotonic() + (60.0 if healthy else 30.0), healthy
                        )
                source_ok[source] = healthy

    selected = [
        email for email in emails
        if source_ok.get(source_by_email.get(base_mailbox_address(email), ""), True)
    ]
    return selected, len(emails) - len(selected)


def _domain_api_cache_key(api_base: str, username: str, password: str) -> tuple[str, str, str]:
    return (
        str(api_base or "").strip().rstrip("/").lower(),
        str(username or "").strip().lower(),
        hashlib.sha256(str(password or "").encode("utf-8")).hexdigest(),
    )


def _domain_api_cache_entry(api_base: str, username: str, password: str) -> dict[str, Any]:
    key = _domain_api_cache_key(api_base, username, password)
    with _DOMAIN_API_SESSION_CACHE_LOCK:
        entry = _DOMAIN_API_SESSION_CACHE.get(key)
        if entry is None:
            entry = {
                "cookies": None,
                "logged_in": False,
                "domains_cache": None,
                "lock": RLock(),
            }
            _DOMAIN_API_SESSION_CACHE[key] = entry
        return entry


# backward-compat alias
_ms_session = _http_session
_outlook_token_state_lock = _mailbox_state_lock
OUTLOOK_IN_USE_STALE_SECONDS = IN_USE_STALE_SECONDS
OUTLOOK_UNAVAILABLE_STATES = UNAVAILABLE_STATES


def _parse_state_payload(data: Any) -> dict[str, dict[str, Any]]:
    state: dict[str, dict[str, Any]] = {}
    if not isinstance(data, dict):
        return state
    for key, value in data.items():
        email = str(key).strip().lower()
        if not email:
            continue
        if isinstance(value, dict):
            entry = {
                "state": str(value.get("state") or "used").strip() or "used",
                "reason": str(value.get("reason") or ""),
                "updated_at": str(value.get("updated_at") or ""),
            }
            # Preserve provider metadata (provider/provider_ref/label/api_base/
            # account/key/...) so dynamic pools keep their attribution across
            # read-modify-write cycles from other providers and processes.
            for meta_key, meta_value in value.items():
                if meta_key not in entry:
                    entry[meta_key] = meta_value
            state[email] = entry
        else:
            state[email] = {"state": str(value or "used"), "reason": "", "updated_at": ""}
    return state


def _load_state_unlocked() -> dict[str, dict[str, Any]]:
    try:
        if not STATE_FILE.exists():
            return {}
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}
    return _parse_state_payload(data)


def _save_state_unlocked(state: dict[str, dict[str, Any]]) -> None:
    import os
    import tempfile

    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    try:
        prior_owner = STATE_FILE.stat()
    except FileNotFoundError:
        prior_owner = None
    ordered = {key: state[key] for key in sorted(state)}
    payload = json.dumps(ordered, ensure_ascii=False, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{STATE_FILE.name}.",
        suffix=".tmp",
        dir=str(STATE_FILE.parent),
        text=True,
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        # An administrator may run a one-off repair as root while the panel
        # service runs under its own user. Preserve the existing file owner
        # before the atomic replacement so the service can still read it.
        if prior_owner is not None and os.name != "nt":
            temporary_owner = os.stat(tmp_name)
            if (temporary_owner.st_uid, temporary_owner.st_gid) != (
                prior_owner.st_uid, prior_owner.st_gid,
            ):
                os.chown(tmp_name, prior_owner.st_uid, prior_owner.st_gid)
        Path(tmp_name).replace(STATE_FILE)
        try:
            os.chmod(STATE_FILE, 0o600)
        except Exception:
            pass
    finally:
        try:
            Path(tmp_name).unlink(missing_ok=True)
        except Exception:
            pass


def _with_state_file_lock():
    """Cross-process exclusive lock for mailbox state JSON."""
    from contextlib import contextmanager

    @contextmanager
    def _cm():
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        lock_path = STATE_FILE.with_suffix(STATE_FILE.suffix + ".lock")
        with lock_path.open("a+", encoding="utf-8") as lock_file:
            if fcntl is not None:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                if fcntl is not None:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    return _cm()


def _load_state(*, lock: bool = True) -> dict[str, dict[str, Any]]:
    if not lock:
        return _load_state_unlocked()
    with _mailbox_state_lock:
        with _with_state_file_lock():
            return _load_state_unlocked()


def _save_state(state: dict[str, dict[str, Any]]) -> None:
    with _mailbox_state_lock:
        with _with_state_file_lock():
            _save_state_unlocked(state)


def _entry_available(entry: dict[str, Any] | None) -> bool:
    if not isinstance(entry, dict):
        return True
    if entry.get("deleted"):
        return False
    current = str(entry.get("state") or "")
    if current == "cooldown":
        updated_at = str(entry.get("updated_at") or "")
        try:
            ts = datetime.fromisoformat(updated_at)
            age = (
                datetime.now(timezone.utc)
                - (ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc))
            ).total_seconds()
            return age >= RATE_LIMIT_COOLDOWN_SECONDS
        except Exception:
            return False
    if current in UNAVAILABLE_STATES:
        return False
    if current == "in_use":
        updated_at = str(entry.get("updated_at") or "")
        try:
            ts = datetime.fromisoformat(updated_at)
            age = (
                datetime.now(timezone.utc)
                - (ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc))
            ).total_seconds()
            return age >= IN_USE_STALE_SECONDS
        except Exception:
            return True
    return True


def _mailbox_live_reservation_bases(
    store: dict[str, dict[str, Any]],
    *,
    allow_reserved_address: str = "",
) -> set[str]:
    """Index physical inboxes already owned by foreground or retry work.

    The mailbox state can contain tens of thousands of rows.  Building this
    index once keeps capacity scans and candidate selection linear instead of
    rescanning the entire state for every configured mailbox while holding the
    global state lock.
    """
    allowed = str(allow_reserved_address or "").strip().lower()
    reserved: set[str] = set()
    for sibling, raw_entry in store.items():
        sibling_address = str(sibling or "").strip().lower()
        if not sibling_address or not isinstance(raw_entry, dict) or raw_entry.get("deleted"):
            continue
        state = str(raw_entry.get("state") or "").strip().lower()
        if (
            (state == "in_use" and not _entry_available(raw_entry))
            or (state == AUTO_RETRY_RESERVED_STATE and sibling_address != allowed)
        ):
            base = base_mailbox_address(sibling_address)
            if base:
                reserved.add(base)
    return reserved


def _mailbox_base_has_live_reservation(
    store: dict[str, dict[str, Any]],
    address: str,
    *,
    allow_reserved_address: str = "",
    reserved_bases: set[str] | None = None,
) -> bool:
    """Return whether one physical inbox is already owned by another task.

    Primary addresses and their generated plus aliases share one pickup
    credential. Letting two of those addresses wait for OTP mail at the same
    time makes recipient-less pickup APIs return the sibling's newest code.
    The state-file lock held by callers makes this the final atomic guard even
    when multiple rolling registration batches use the same pool snapshot.

    ``auto_retry_reserved`` also owns the physical inbox while the background
    worker is queued. The worker may exempt its own exact reserved address.
    Stale ``in_use`` rows keep the existing automatic-expiry semantics.
    """
    target_base = base_mailbox_address(str(address or "").strip().lower())
    if not target_base:
        return False
    indexed = reserved_bases if reserved_bases is not None else _mailbox_live_reservation_bases(
        store,
        allow_reserved_address=allow_reserved_address,
    )
    return target_base in indexed


def _set_state(address: str, state: str, reason: str = "") -> None:
    target = str(address or "").strip().lower()
    if not target:
        return
    with _mailbox_state_lock:
        with _with_state_file_lock():
            store = _load_state_unlocked()
            previous = store.get(target) if isinstance(store.get(target), dict) else {}
            metadata = {
                key: value
                for key, value in previous.items()
                if key not in {"state", "reason", "updated_at"}
            }
            store[target] = {
                **metadata,
                "state": str(state),
                "reason": str(reason or ""),
                "updated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S%z"),
            }
            _save_state_unlocked(store)


def _release_state(address: str, *, any_state: bool = False) -> None:
    """Drop mailbox state so it becomes available again.

    By default only clears ``in_use``. Pass any_state=True to also clear
    failed/token_invalid (used for browser or network infrastructure errors).
    """
    target = str(address or "").strip().lower()
    if not target:
        return
    with _mailbox_state_lock:
        with _with_state_file_lock():
            store = _load_state_unlocked()
            entry = store.get(target)
            if not isinstance(entry, dict):
                return
            if entry.get("deleted"):
                return
            st = str(entry.get("state") or "")
            if any_state or st == "in_use":
                store.pop(target, None)
                _save_state_unlocked(store)


def _message_tracking_ref(message: dict[str, Any]) -> str:
    provider = str(message.get("provider") or "").strip()
    mailbox = str(message.get("mailbox") or "").strip()
    message_id = str(message.get("message_id") or "").strip()
    if message_id:
        return f"id:{provider}:{mailbox}:{message_id}"
    received_at = message.get("received_at")
    received_value = (
        received_at.isoformat()
        if isinstance(received_at, datetime)
        else str(received_at or "")
    )
    content = "\n".join(
        str(message.get(key) or "")
        for key in ("subject", "sender", "text_content", "html_content")
    )
    digest = hashlib.sha256(content.encode("utf-8", errors="replace")).hexdigest()
    return f"content:{provider}:{mailbox}:{received_value}:{digest}"


def _message_before_code_boundary(mailbox: dict[str, Any], message: dict[str, Any]) -> bool:
    boundary = _mailbox_code_boundary(mailbox)
    received_at = message.get("received_at")
    if not isinstance(boundary, datetime) or not isinstance(received_at, datetime):
        return False
    if not received_at.tzinfo:
        received_at = received_at.replace(tzinfo=timezone.utc)
    return received_at < boundary


def _parse_received_at(value: Any) -> datetime | None:
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(float(value), tz=timezone.utc)
        except Exception:
            return None
    text = str(value or "").strip()
    if not text:
        return None
    try:
        date = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
        return date if date.tzinfo else date.replace(tzinfo=timezone.utc)
    except Exception:
        pass
    try:
        date = parsedate_to_datetime(text)
        return date if date.tzinfo else date.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def _mailbox_code_boundary(mailbox: dict[str, Any]) -> datetime | None:
    """Return the newest boundary written by either registration flow."""
    boundaries: list[datetime] = []
    for value in (
        mailbox.get("_code_not_before"),
        mailbox.get("_received_after"),
    ):
        if isinstance(value, datetime):
            boundary = value
        else:
            boundary = _parse_received_at(value)
        if boundary is None:
            continue
        if not boundary.tzinfo:
            boundary = boundary.replace(tzinfo=timezone.utc)
        boundaries.append(boundary)
    return max(boundaries) if boundaries else None


def mark_mailbox_code_boundary(
    mailbox: dict[str, Any],
    *,
    grace_seconds: float = OTP_CODE_GRACE_SECONDS,
    reset_seen_codes: bool = False,
) -> datetime:
    """Mark the start of a new OTP transaction for every mail provider."""
    try:
        grace = max(0.0, float(grace_seconds))
    except (TypeError, ValueError):
        grace = OTP_CODE_GRACE_SECONDS
    boundary = datetime.now(timezone.utc) - timedelta(seconds=grace)
    mailbox["_code_not_before"] = boundary
    mailbox["_received_after"] = boundary.isoformat()
    if reset_seen_codes:
        seen_codes = mailbox.get("_seen_otp_codes")
        if isinstance(seen_codes, list):
            seen_codes.clear()
    return boundary


class OutlookTokenError(RuntimeError):
    pass


class ICloudApiError(RuntimeError):
    pass


class PickupBusyError(ICloudApiError):
    pass


class PickupRecipientMetadataError(ICloudApiError):
    """The service returned a code without enough data to identify its alias."""


class PickupRateLimitedError(ICloudApiError):
    """Stop this pickup transaction when its service asks us to slow down."""


_pickup_locks: dict[str, Any] = {}
_pickup_locks_guard = Lock()
_pickup_held = local()


@contextmanager
def mailbox_code_transaction(mailbox: dict[str, Any], *, stop_check=None, blocking=True):
    """Lease one pickup credential through sending, polling and validation.

    A GET may consume a message upstream. Previews must not take a code from
    an active auth transaction. The file lock also covers bridge processes.
    """
    url = str(mailbox.get("api_key") or "").strip()
    if not url.lower().startswith(("http://", "https://")):
        yield
        return
    key = hashlib.sha256(url.encode("utf-8")).hexdigest()
    with _pickup_locks_guard:
        lock = _pickup_locks.setdefault(key, RLock())
    acquired = False
    handle = None
    held = getattr(_pickup_held, "keys", None)
    if held is None:
        held = _pickup_held.keys = set()
    nested = key in held
    try:
        while not acquired:
            if callable(stop_check) and stop_check():
                raise ICloudApiError("已停止等待共用取件链接")
            acquired = lock.acquire(blocking=False)
            if not acquired:
                if not blocking:
                    raise PickupBusyError("该取件链接正在用于账号验证，请等待任务结束后查看邮件")
                time.sleep(0.1)
        if not nested and fcntl is not None:
            directory = DATA_DIR / "pickup_locks"
            directory.mkdir(parents=True, exist_ok=True)
            handle = os.fdopen(os.open(directory / (key + ".lock"), os.O_CREAT | os.O_RDWR, 0o600), "a+")
            while True:
                try:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if not blocking:
                        raise PickupBusyError("该取件链接正在用于账号验证，请等待任务结束后查看邮件")
                    if callable(stop_check) and stop_check():
                        raise ICloudApiError("已停止等待共用取件链接")
                    time.sleep(0.1)
        if not nested:
            held.add(key)
        yield
    finally:
        if not nested and acquired:
            held.discard(key)
        if handle is not None:
            handle.close()
        if acquired:
            lock.release()


def _mailbox_code_transaction_held(mailbox: dict[str, Any]) -> bool:
    """Return whether this thread owns the pickup URL's exclusive transaction."""
    url = str(mailbox.get("api_key") or "").strip()
    if not url.lower().startswith(("http://", "https://")):
        return False
    key = hashlib.sha256(url.encode("utf-8")).hexdigest()
    return key in (getattr(_pickup_held, "keys", None) or set())


class DomainApiError(RuntimeError):
    pass


class MaddyWebuiError(RuntimeError):
    pass


class FastmailApiError(RuntimeError):
    pass


def _fastmail_capacity_cache_key(api_base: str, admin_key: str) -> tuple[str, str]:
    return (
        str(api_base or "").strip().rstrip("/").lower(),
        hashlib.sha256(str(admin_key or "").encode("utf-8")).hexdigest(),
    )


def _icloud_message_for_code(raw: Any) -> dict[str, Any]:
    """Normalize the iCloud API's mail preview variants for local OTP parsing."""
    if not isinstance(raw, dict):
        return {}
    body = raw.get("body") if isinstance(raw.get("body"), dict) else {}

    def first_value(*keys: str) -> str:
        for key in keys:
            value = raw.get(key)
            if value not in (None, ""):
                return str(value)
            value = body.get(key)
            if value not in (None, ""):
                return str(value)
        return ""

    return {
        "subject": first_value("subject", "title"),
        "text_content": first_value(
            "text_content", "text", "body_text", "content", "preview"
        ),
        "html_content": first_value("html_content", "html", "body_html"),
        "received_at": _parse_received_at(
            raw.get("received_at") or raw.get("date") or raw.get("timestamp")
        ),
    }


def _icloud_payload_messages(data: dict[str, Any]) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for key in ("mail", "message", "email", "latest"):
        value = data.get(key)
        values = value if isinstance(value, list) else [value]
        for item in values:
            if not isinstance(item, dict):
                continue
            item_id = str(item.get("id") or item.get("message_id") or "")
            if item_id and item_id in seen_ids:
                continue
            if item_id:
                seen_ids.add(item_id)
            messages.append(item)
    values = data.get("messages")
    if isinstance(values, list):
        for item in values:
            if not isinstance(item, dict):
                continue
            item_id = str(item.get("id") or item.get("message_id") or "")
            if item_id and item_id in seen_ids:
                continue
            if item_id:
                seen_ids.add(item_id)
            messages.append(item)
    if not messages and any(
        key in data for key in ("subject", "text", "preview", "body", "html")
    ):
        messages.append(data)
    return messages


def _icloud_payload_code_candidates(
    data: dict[str, Any],
) -> list[tuple[str, str, datetime | None]]:
    """Return top-level and nested OTP candidates from one API response."""
    candidates: list[tuple[str, str, datetime | None]] = []
    seen: set[tuple[str, str, str]] = set()

    def add(code: Any, subject: Any = "", received_at: Any = None) -> None:
        value = str(code or "").strip()
        title = str(subject or "").strip()
        received = _parse_received_at(received_at)
        received_key = received.isoformat() if received else ""
        if not value or (value, title, received_key) in seen:
            return
        seen.add((value, title, received_key))
        candidates.append((value, title, received))

    first_message = _icloud_payload_messages(data)
    first_subject = first_message[0].get("subject") if first_message else ""
    add(data.get("code"), first_subject, data.get("received_at"))
    for raw in first_message:
        add(
            raw.get("code") or raw.get("otp") or raw.get("verification_code"),
            raw.get("subject"),
            raw.get("received_at") or raw.get("date") or raw.get("timestamp"),
        )
        parsed = _icloud_message_for_code(raw)
        add(_extract_code(parsed), parsed.get("subject"), parsed.get("received_at"))
    return candidates


class OutlookTokenProvider:
    name = "outlook_token"

    def __init__(self, entry: dict, conf: dict):
        self.conf = conf
        self.provider_ref = str(entry.get("provider_ref") or "")
        self.label = str(entry.get("label") or self.provider_ref or "Outlook Pool")
        self.pool = parse_outlook_credentials(
            str(entry.get("mailboxes") or entry.get("pool") or "")
        )
        self.mode = str(entry.get("mode") or "imap").strip().lower() or "imap"
        if self.mode not in {"graph", "imap", "auto"}:
            self.mode = "imap"
        self.imap_host = (
            str(entry.get("imap_host") or OUTLOOK_DEFAULT_IMAP_HOST).strip()
            or OUTLOOK_DEFAULT_IMAP_HOST
        )
        self.message_limit = max(1, int(entry.get("message_limit") or 10))
        self.session = _http_session()

    def close(self) -> None:
        self.session.close()

    def _exchange_refresh_token(self, client_id: str, refresh_token: str, scope: str) -> str:
        last_err = None
        for attempt in range(3):
            try:
                resp = self.session.post(
                    OUTLOOK_TOKEN_URL,
                    data={
                        "client_id": client_id,
                        "grant_type": "refresh_token",
                        "refresh_token": refresh_token,
                        "scope": scope,
                    },
                    headers={
                        "Content-Type": "application/x-www-form-urlencoded",
                        "User-Agent": self.conf["user_agent"],
                    },
                    timeout=self.conf["request_timeout"],
                )
                try:
                    data = resp.json()
                except Exception:
                    data = {}
                if resp.status_code != 200:
                    detail = (
                        data.get("error_description")
                        or data.get("error")
                        or resp.text[:300]
                    )
                    err_text = str(detail)
                    if "AADSTS70000" in err_text or "scopes requested are unauthorized" in err_text:
                        if "Mail.Read" in scope or "graph.microsoft.com" in scope:
                            err_text = (
                                f"{err_text} | hint: this token has no Graph Mail.Read; "
                                f"set mail.providers[].mode=imap (or auto)"
                            )
                    raise OutlookTokenError(
                        f"OutlookToken refresh failed: HTTP {resp.status_code}, {err_text}"
                    )
                access_token = str(data.get("access_token") or "").strip()
                if not access_token:
                    raise OutlookTokenError("OutlookToken refresh response missing access_token")
                return access_token
            except OutlookTokenError:
                raise
            except Exception as e:
                last_err = e
                if attempt < 2:
                    time.sleep(1.5)
                    continue
        raise OutlookTokenError(f"token exchange failed: {last_err}")

    def _cached_access_token(
        self, mailbox: dict[str, Any], client_id: str, refresh_token: str, scope: str
    ) -> str:
        cache = mailbox.get("_outlook_token_cache")
        if not isinstance(cache, dict):
            cache = {}
            mailbox["_outlook_token_cache"] = cache
        cached = cache.get(scope)
        if isinstance(cached, tuple) and len(cached) == 2 and time.monotonic() < cached[1]:
            return str(cached[0])
        token = self._exchange_refresh_token(client_id, refresh_token, scope)
        cache[scope] = (token, time.monotonic() + 600)
        return token

    def _verify_imap_access(
        self, email: str, client_id: str, refresh_token: str
    ) -> tuple[bool, str]:
        try:
            access_token = self._exchange_refresh_token(
                client_id, refresh_token, OUTLOOK_IMAP_SCOPE
            )
        except OutlookTokenError as error:
            return False, f"token_invalid: {error}"
        except Exception as error:
            return False, f"token_exchange: {error}"

        auth_string = f"user={email}\x01auth=Bearer {access_token}\x01\x01"
        try:
            imap = imaplib.IMAP4_SSL(self.imap_host, timeout=self.conf["request_timeout"])
            try:
                imap.authenticate("XOAUTH2", lambda _: auth_string.encode("utf-8"))
                status, _ = imap.select("INBOX", readonly=True)
                if status != "OK":
                    return False, "imap_select_failed"
                return True, ""
            finally:
                try:
                    imap.logout()
                except Exception:
                    pass
        except Exception as error:
            return False, str(error)

    def create_mailbox(
        self,
        username: str | None = None,
        *,
        allow_used: bool = False,
    ) -> dict[str, Any]:
        if not self.pool:
            raise RuntimeError(
                "OutlookToken pool is empty. "
                "Import email----password----client_id----refresh_token lines."
            )
        requested_email = str(username or "").strip().lower()
        tried: set[str] = set()
        while True:
            with _mailbox_state_lock:
                with _with_state_file_lock():
                    store = _load_state_unlocked()
                    reserved_bases = _mailbox_live_reservation_bases(store)

                    def candidate_available(item: dict[str, str]) -> bool:
                        credential_email = item["email"].strip().lower()
                        slot = _requested_mailbox_slot(requested_email, credential_email)
                        if not slot or credential_email in tried:
                            return False
                        entry = store.get(slot)
                        if (entry or {}).get("deleted"):
                            return False
                        available = _entry_available(entry) or (
                            allow_used
                            and str((entry or {}).get("state") or "").lower() == "used"
                        )
                        return available and not _mailbox_base_has_live_reservation(
                            store,
                            slot,
                            reserved_bases=reserved_bases,
                        )

                    credential = next(
                        (
                            item
                            for item in self.pool
                            if candidate_available(item)
                        ),
                        None,
                    )
                    if credential is None:
                        scope = f" for {requested_email}" if requested_email else ""
                        reasons: dict[str, int] = {}
                        for item in self.pool:
                            credential_email = item["email"].strip().lower()
                            slot = _requested_mailbox_slot(requested_email, credential_email)
                            if requested_email and not slot:
                                continue
                            st = store.get(slot or credential_email) or {}
                            key = str(st.get("state") or "available")
                            reasons[key] = reasons.get(key, 0) + 1
                        detail = ", ".join(f"{k}={v}" for k, v in sorted(reasons.items()))
                        raise RuntimeError(
                            f"[{self.label}] OutlookToken pool exhausted{scope} "
                            f"({len(self.pool)} total, tried {len(tried)}; {detail or 'none'}). "
                            f"在面板点「释放 failed/in_use」或清空 data/outlook_token_state.json 后重试。"
                        )
                    email_lower = credential["email"].strip().lower()
                    slot_address = _requested_mailbox_slot(requested_email, email_lower)
                    store[slot_address] = {
                        "state": "in_use",
                        "reason": "",
                        "updated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S%z"),
                    }
                    _save_state_unlocked(store)

            tried.add(email_lower)
            login_email = base_mailbox_address(credential["email"])
            if self.mode == "graph":
                return {
                    "provider": self.name,
                    "provider_ref": self.provider_ref,
                    "address": slot_address,
                    "login_address": login_email,
                    "base_address": login_email,
                    "label": self.label,
                    "password": credential.get("password", ""),
                    "client_id": credential["client_id"],
                    "refresh_token": credential["refresh_token"],
                }

            ok, reason = self._verify_imap_access(
                login_email,
                credential["client_id"],
                credential["refresh_token"],
            )
            if ok or self.mode == "auto":
                if not ok and self.mode == "auto":
                    logger.warning(
                        "[%s] IMAP check failed for %s: %s",
                        self.name,
                        credential["email"],
                        reason,
                    )
                return {
                    "provider": self.name,
                    "provider_ref": self.provider_ref,
                    "address": slot_address,
                    "login_address": login_email,
                    "base_address": login_email,
                    "label": self.label,
                    "password": credential.get("password", ""),
                    "client_id": credential["client_id"],
                    "refresh_token": credential["refresh_token"],
                }

            state = "token_invalid" if "token_invalid" in reason else "failed"
            _set_state(credential["email"], state, reason[:300])
            logger.warning("[%s] skipping %s: %s", self.name, credential["email"], reason)

    def _read_graph(self, access_token: str) -> list[dict[str, Any]]:
        resp = self.session.get(
            OUTLOOK_GRAPH_MESSAGES_URL,
            headers={
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json",
                "User-Agent": self.conf["user_agent"],
            },
            params={
                "$top": self.message_limit,
                "$orderby": "receivedDateTime desc",
                "$select": "subject,receivedDateTime,from,toRecipients,ccRecipients,bccRecipients,body,bodyPreview",
            },
            timeout=self.conf["request_timeout"],
        )
        try:
            data = resp.json()
        except Exception:
            data = {}
        if resp.status_code != 200:
            detail = (
                data.get("error", {}).get("message")
                if isinstance(data.get("error"), dict)
                else resp.text[:300]
            )
            raise RuntimeError(f"OutlookToken Graph failed: HTTP {resp.status_code}, {detail}")
        items = data.get("value") if isinstance(data, dict) else None
        return [item for item in items if isinstance(item, dict)] if isinstance(items, list) else []

    @staticmethod
    def _graph_sender(message: dict[str, Any]) -> str:
        sender = message.get("from") or {}
        if isinstance(sender, dict):
            address = sender.get("emailAddress") or {}
            if isinstance(address, dict):
                return str(address.get("address") or address.get("name") or "")
        return ""

    @staticmethod
    def _graph_recipients(message: dict[str, Any]) -> list[str]:
        recipients: list[str] = []
        for key in ("toRecipients", "ccRecipients", "bccRecipients"):
            values = message.get(key)
            if not isinstance(values, list):
                continue
            for item in values:
                if not isinstance(item, dict):
                    continue
                address = item.get("emailAddress") if isinstance(item.get("emailAddress"), dict) else {}
                value = str(address.get("address") or "").strip().lower()
                if value:
                    recipients.append(value)
        return recipients

    def _normalize_graph_item(self, mailbox: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
        body = item.get("body") if isinstance(item.get("body"), dict) else {}
        content_type = str(body.get("contentType") or "").lower()
        content = str(body.get("content") or "")
        text_content = content if content_type != "html" else str(item.get("bodyPreview") or "")
        html_content = content if content_type == "html" else ""
        return {
            "provider": self.name,
            "mailbox": mailbox["address"],
            "message_id": str(item.get("id") or ""),
            "subject": str(item.get("subject") or ""),
            "sender": self._graph_sender(item),
            "recipients": self._graph_recipients(item),
            "text_content": text_content,
            "html_content": html_content,
            "received_at": _parse_received_at(item.get("receivedDateTime")),
        }

    def _graph_messages(self, mailbox: dict[str, Any], access_token: str) -> list[dict[str, Any]]:
        return [self._normalize_graph_item(mailbox, item) for item in self._read_graph(access_token)]

    def _imap_messages(self, mailbox: dict[str, Any], access_token: str) -> list[dict[str, Any]]:
        login_address = str(
            mailbox.get("login_address") or mailbox.get("base_address") or mailbox["address"]
        )
        auth_string = f"user={login_address}\x01auth=Bearer {access_token}\x01\x01"
        imap = imaplib.IMAP4_SSL(self.imap_host, timeout=self.conf["request_timeout"])
        try:
            imap.authenticate("XOAUTH2", lambda _: auth_string.encode("utf-8"))
            status, _ = imap.select("INBOX", readonly=True)
            if status != "OK":
                raise RuntimeError("OutlookToken IMAP select INBOX failed")
            status, data = imap.uid("search", None, "ALL")
            if status != "OK" or not data or not data[0]:
                return []
            uids = data[0].split()[-self.message_limit :]
            uid_set = ",".join(uid.decode("ascii") for uid in uids)
            status, fetched = imap.uid("fetch", uid_set, "(RFC822)")
            if status != "OK":
                return []
            raw_payloads = [
                part[1]
                for part in fetched
                if isinstance(part, tuple) and isinstance(part[1], bytes)
            ]
            return [
                self._parse_imap_message(mailbox, raw_payload)
                for raw_payload in reversed(raw_payloads)
            ]
        finally:
            try:
                imap.logout()
            except Exception:
                pass

    def _parse_imap_message(self, mailbox: dict[str, Any], raw: bytes) -> dict[str, Any]:
        message = message_from_bytes(raw, policy=policy.default)
        try:
            received = _parse_received_at(parsedate_to_datetime(str(message.get("Date") or "")))
        except Exception:
            received = None
        plain: list[str] = []
        html: list[str] = []
        for part in message.walk() if message.is_multipart() else [message]:
            if part.get_content_maintype() == "multipart":
                continue
            try:
                payload = part.get_content()
            except Exception:
                continue
            if not payload:
                continue
            if part.get_content_type() == "text/html":
                html.append(str(payload))
            else:
                plain.append(str(payload))

        def _decode(value: str | None) -> str:
            if not value:
                return ""
            try:
                return str(make_header(decode_header(value)))
            except Exception:
                return value

        recipients = []
        for header in ("To", "Cc", "Delivered-To", "X-Original-To"):
            value = _decode(str(message.get(header) or ""))
            recipients.extend(
                addr.lower()
                for addr in re.findall(
                    r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}", value
                )
            )

        return {
            "provider": self.name,
            "mailbox": mailbox["address"],
            "message_id": _decode(str(message.get("Message-ID") or "")),
            "subject": _decode(str(message.get("Subject") or "")),
            "sender": _decode(str(message.get("From") or "")),
            "recipients": recipients,
            "text_content": "\n".join(plain).strip(),
            "html_content": "\n".join(html).strip(),
            "received_at": received,
        }

    def fetch_recent_messages(self, mailbox: dict[str, Any]) -> list[dict[str, Any]]:
        client_id = str(mailbox.get("client_id") or "").strip()
        refresh_token = str(mailbox.get("refresh_token") or "").strip()
        if not client_id or not refresh_token:
            raise RuntimeError("OutlookToken mailbox missing client_id or refresh_token")
        errors: list[str] = []
        try_graph = self.mode in {"graph", "auto"}
        try_imap = self.mode in {"imap", "auto", "graph"}
        if try_graph:
            try:
                access_token = self._cached_access_token(
                    mailbox, client_id, refresh_token, OUTLOOK_GRAPH_SCOPE
                )
                return self._graph_messages(mailbox, access_token)
            except Exception as error:
                errors.append(f"graph: {error}")
                if self.mode == "graph":
                    logger.warning(
                        "[%s] Graph 失败，改用 IMAP: %s",
                        self.name,
                        str(error)[:200],
                    )
        if try_imap:
            try:
                access_token = self._cached_access_token(
                    mailbox, client_id, refresh_token, OUTLOOK_IMAP_SCOPE
                )
                return self._imap_messages(mailbox, access_token)
            except Exception as error:
                errors.append(f"imap: {error}")
                if self.mode == "imap":
                    raise
        if errors:
            raise RuntimeError("; ".join(errors))
        return []

    def wait_for_code(
        self,
        mailbox: dict[str, Any],
        stop_check=None,
    ) -> str | None:
        seen_value = mailbox.setdefault("_seen_code_message_refs", [])
        if not isinstance(seen_value, list):
            seen_value = []
            mailbox["_seen_code_message_refs"] = seen_value
        seen_refs = {str(item) for item in seen_value}

        deadline = time.monotonic() + self.conf["wait_timeout"]
        attempt = 0
        while time.monotonic() < deadline:
            if callable(stop_check) and stop_check():
                logger.info("[%s] 已停止，中止等待验证码 %s", self.name, mailbox.get("address", "?"))
                return None
            attempt += 1
            try:
                messages = self.fetch_recent_messages(mailbox)
            except Exception as error:
                logger.warning(
                    "[%s] 轮询验证码 #%d 失败 %s: %s",
                    self.name,
                    attempt,
                    mailbox.get("address", "?"),
                    error,
                )
                for _ in range(max(1, int(max(0.2, self.conf["wait_interval"]) * 5))):
                    if callable(stop_check) and stop_check():
                        return None
                    time.sleep(0.2)
                continue
            target_address = str(mailbox.get("address") or "").strip().lower()
            for message in messages:
                if _message_before_code_boundary(mailbox, message):
                    continue
                recipients = [
                    str(r or "").strip().lower() for r in (message.get("recipients") or [])
                ]
                if target_address and recipients and target_address not in recipients:
                    continue
                ref = _message_tracking_ref(message)
                if ref in seen_refs:
                    continue
                code = _extract_code(message)
                if code:
                    seen_value.append(ref)
                    return code
                seen_refs.add(ref)
            for _ in range(max(1, int(max(0.2, self.conf["wait_interval"]) * 5))):
                if callable(stop_check) and stop_check():
                    return None
                time.sleep(0.2)
        return None


class ICloudApiProvider:
    """iCloud Hide My Email OTP via https://mail-api.example.invalid

    Credential line: email----api_key
    API:
      GET  /api/v1/code/wait?email=...&key=...&timeout=60&interval=2&sync=1&max_age_seconds=600
      GET  /api/v1/messages?email=...&key=...
    """

    name = "icloud_api"

    def __init__(self, entry: dict, conf: dict):
        self.conf = conf
        try:
            self.pickup_parser = PickupResponseParser(entry)
        except PickupResponseError as error:
            raise ICloudApiError(str(error)) from None
        self.provider_ref = str(entry.get("provider_ref") or "")
        self.label = str(entry.get("label") or self.provider_ref or "iCloud Pool")
        self.pool = parse_icloud_credentials(
            str(entry.get("mailboxes") or entry.get("pool") or "")
        )
        base = str(
            entry.get("api_base")
            or entry.get("base_url")
            or ICLOUD_API_DEFAULT_BASE
        ).strip().rstrip("/")
        self.api_base = base or ICLOUD_API_DEFAULT_BASE
        self.session = _http_session()

    def close(self) -> None:
        self.session.close()

    @staticmethod
    def is_pickup_url(mailbox: dict[str, Any]) -> bool:
        """A full pickup URL occupies the same field as a legacy API key."""
        return str(mailbox.get("api_key") or "").strip().lower().startswith(
            ("http://", "https://")
        )

    def request_pickup(
        self, mailbox: dict[str, Any], *, timeout: float = 10.0
    ) -> dict[str, Any]:
        with mailbox_code_transaction(mailbox, blocking=False):
            return self._request_pickup(mailbox, timeout=timeout)

    def _request_pickup(
        self, mailbox: dict[str, Any], *, timeout: float = 10.0
    ) -> dict[str, Any]:
        """GET a private pickup URL once and return a bounded, common payload.

        The URL itself is the credential. Never send it to the legacy API,
        append query parameters, follow redirects, or include it in errors.
        A recognized inbox HTML page may use its fixed same-origin JSON route.
        """
        mailbox.pop("_pickup_response_shape", None)
        mailbox.pop("_pickup_wait_error", None)
        mailbox.pop("_pickup_error_code", None)
        url = str(mailbox.get("api_key") or "").strip()
        try:
            parsed = urlparse(url)
            if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
                raise ValueError()
            if parsed.port is not None and not 0 < parsed.port < 65536:
                raise ValueError()
            budget = min(
                float(timeout),
                max(float(self.conf.get("request_timeout") or 30),
                    PRIVATE_PICKUP_READ_TIMEOUT_SECONDS),
            )
            if not math.isfinite(budget) or budget <= 0:
                raise ValueError()
        except (TypeError, ValueError):
            raise ICloudApiError("取件地址或请求时限格式错误（错误代码=PICKUP_CONFIG_INVALID）") from None

        started = time.monotonic()

        def fetch(request_url: str, remaining: float):
            connect_timeout = min(5.0, remaining / 8)
            try:
                response = self.session.get(
                    request_url,
                    headers={
                        "Accept": "application/json, text/plain",
                        "User-Agent": str(self.conf.get("user_agent") or ""),
                    },
                    timeout=(connect_timeout, remaining - connect_timeout),
                    allow_redirects=False,
                )
            except requests.exceptions.ReadTimeout:
                _record_pickup_source_result(url, transient_error=True)
                raise ICloudApiError("取件服务读取超时（错误代码=PICKUP_READ_TIMEOUT）") from None
            except requests.exceptions.ConnectTimeout:
                _record_pickup_source_result(url, transient_error=True)
                raise ICloudApiError("取件服务连接超时（错误代码=PICKUP_CONNECT_TIMEOUT）") from None
            except Exception:
                _record_pickup_source_result(url, transient_error=True)
                raise ICloudApiError("取件服务请求失败（错误代码=PICKUP_REQUEST_FAILED），请稍后重试") from None
            status = int(getattr(response, "status_code", 0) or 0)
            if status != 200:
                try:
                    error_code = _pickup_public_error_code(response.json())
                except (ValueError, TypeError, AttributeError):
                    error_code = ""
                code_detail = f"，错误代码={error_code}" if error_code else ""
                if status == 429:
                    _record_pickup_source_result(url, rate_limited=True)
                    raise PickupRateLimitedError(
                        f"pickup_rate_limited: 取件服务 HTTP 429{code_detail}，暂停本轮请求并保留待复查"
                    )
                if status in ICLOUD_TRANSIENT_HTTP_STATUSES:
                    _record_pickup_source_result(url, transient_error=True)
                raise ICloudApiError(f"取件服务 HTTP {status}{code_detail}")
            try:
                return response.json(), True
            except Exception:
                return str(getattr(response, "text", "") or ""), False

        route_source = hashlib.sha256(url.encode("utf-8")).hexdigest()
        cached_json = (
            self.pickup_parser.mode == "compatible"
            and parsed.path.startswith("/messages/")
            and mailbox.get("_pickup_json_route_source") == route_source
        )
        request_url = parsed._replace(path="/json/" + parsed.path[len("/messages/"):]).geturl() if cached_json else url
        raw, is_json = fetch(request_url, budget)
        try:
            fallback = pickup_json_fallback_url(url, raw) if not cached_json and not is_json and self.pickup_parser.mode == "compatible" else ""
            if fallback:
                remaining = budget - (time.monotonic() - started)
                if remaining <= 0:
                    raise ICloudApiError("取件服务请求超时（错误代码=PICKUP_REQUEST_TIMEOUT），请稍后重试")
                raw, is_json = fetch(fallback, remaining)
            successful_json = is_json and isinstance(raw, dict)
            mailbox["_pickup_response_shape"] = _pickup_recipient_shape(raw)
            raw = self.pickup_parser.parse(raw, is_json=is_json)
        except PickupResponseError as error:
            raise ICloudApiError(f"{error}（错误代码=PICKUP_RESPONSE_INVALID）") from None

        expected = str(mailbox.get("address") or "").strip().lower()
        actual_addresses = pickup_recipient_addresses(raw.get("email"))
        if raw.get("email") and len(actual_addresses) != 1:
            raise ICloudApiError("取件服务返回的邮箱归属格式不支持（错误代码=PICKUP_RECIPIENT_INVALID）")
        actual = actual_addresses[0] if actual_addresses else ""
        if actual and base_mailbox_address(actual) != base_mailbox_address(expected):
            raise ICloudApiError("取件服务返回的邮箱与当前账号不一致（错误代码=PICKUP_RECIPIENT_MISMATCH）")
        if raw.get("ok") is False and raw.get("retryable") is not True:
            error_code = _pickup_public_error_code(raw) or "PICKUP_SERVICE_REJECTED"
            raise ICloudApiError(f"取件服务暂不可用（错误代码={error_code}），请检查取件配置")
        if fallback and successful_json:
            # Cache only the fact that this exact configured URL advertised a
            # working JSON route. Never store or follow an upstream-provided URL.
            mailbox["_pickup_json_route_source"] = route_source
        # Only fixed descriptions enter task logs; upstream text may contain
        # private URLs. An empty successful poll still has a useful reason.
        wait_errors = {
            "already_delivered": "取件服务表示此前邮件已交付，尚未返回本次新验证码",
            "upstream_retry": "取件服务上游暂时不可用，正在重试",
        }
        error_code = _pickup_public_error_code(raw)
        mailbox["_pickup_error_code"] = error_code
        wait_error = wait_errors.get(str(raw.get("wait_reason") or ""), "")
        if error_code:
            wait_error = f"{wait_error or '取件服务暂时异常'}（错误代码={error_code}）"
        mailbox["_pickup_wait_error"] = wait_error

        def code_value(value: Any) -> str:
            value = str(value or "").strip()
            return value if re.fullmatch(r"\d{6}", value) else ""

        def received_at(value: Any) -> str:
            # Pickup services use Unix seconds; tolerate milliseconds and
            # the ISO/RFC timestamps used by other supported mail services.
            if isinstance(value, str) and re.fullmatch(r"\d{10}(?:\d{3})?(?:\.\d+)?", value.strip()):
                value = float(value)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                if value <= 0:
                    return ""
                if value > 1e11:
                    value /= 1000
            stamp = _parse_received_at(value)
            return stamp.astimezone(timezone.utc).isoformat() if stamp else ""

        def text_value(value: Any, limit: int) -> str:
            return str(value)[:limit] if isinstance(value, (str, int, float)) else ""

        def visible_text(value: str) -> str:
            try:
                return pickup_visible_text(value)
            except PickupResponseError:
                return ""

        messages: list[dict[str, Any]] = []
        rows = raw.get("messages") or []
        if not isinstance(rows, list):
            raise ICloudApiError("取件服务邮件列表格式不支持（错误代码=PICKUP_MESSAGES_INVALID）")
        for item in rows[:100]:
            if not isinstance(item, dict):
                continue
            explicit_to = item.get("to") or item.get("recipients") or item.get("recipient")
            recipient = explicit_to or item.get("email") or (
                expected if expected == base_mailbox_address(expected) else ""
            )
            recipients = pickup_recipient_addresses(recipient)
            code = code_value(item.get("code") or item.get("otp") or item.get("verification_code"))
            subject = text_value(item.get("subject") or item.get("title"), 1000)
            preview = text_value(item.get("preview") or item.get("body_text") or item.get("text") or item.get("text_content") or item.get("content") or item.get("body"), 200000)
            html_body = text_value(item.get("html") or item.get("html_content") or item.get("body_html"), 300000)
            if re.search(r"</?[a-z][^>]*>|<!doctype", preview[:2000], re.I):
                preview = visible_text(preview)
            if not preview and html_body:
                preview = visible_text(html_body)
            messages.append({
                "id": text_value(item.get("id") or item.get("message_id"), 500),
                "subject": subject,
                "from": text_value(item.get("from") or item.get("sender"), 1000),
                "to": recipients,
                "_recipient_explicit": bool(explicit_to),
                "received_at": received_at(item.get("received_at") or item.get("receivedAt") or item.get("date") or item.get("timestamp") or item.get("arrived_at") or item.get("latest_arrived_at")),
                "code": code,
                "preview": preview[:260],
                "text": preview,
                "html": html_body,
            })
            if item.get("_pickup_recipient_scope_only") is True:
                messages[-1]["_recipient_scope_only"] = True
        code = code_value(raw.get("code")) or code_value(raw.get("latest_code"))
        stamp = received_at(raw.get("latest_arrived_at") or raw.get("received_at") or raw.get("receivedAt") or raw.get("date") or raw.get("timestamp"))
        # The single-code API has no separate raw-message endpoint. Present a
        # normal preview row so the panel can use this same request method.
        if code and not any(item["code"] == code for item in messages):
            messages.insert(0, {
                "id": "", "subject": "验证码", "from": "",
                "to": pickup_recipient_addresses(actual) or ([expected] if expected == base_mailbox_address(expected) else []),
                "received_at": stamp, "code": code, "preview": "", "text": "", "html": "",
            })
            if not actual and expected != base_mailbox_address(expected):
                messages[0]["_recipient_scope_only"] = True
        messages.sort(key=lambda item: item["received_at"] or "", reverse=True)
        # HTTP 200 only means the pickup gateway answered.  Its own upstream
        # may still be unreachable, so this must count toward the source-wide
        # circuit breaker instead of refreshing the healthy preflight cache.
        upstream_unavailable = error_code in {
            "UPSTREAM_UNREACHABLE", "UPSTREAM_TIMEOUT", "UPSTREAM_ERROR",
            "SERVICE_UNAVAILABLE",
        } or str(raw.get("wait_reason") or "") == "upstream_retry"
        _record_pickup_source_result(
            url,
            transient_error=upstream_unavailable,
            success=not upstream_unavailable,
        )
        return {"ok": True, "email": actual or expected, "code": code, "received_at": stamp, "messages": messages}

    def _wait_for_pickup_code(self, mailbox: dict[str, Any], stop_check=None) -> str | None:
        seen_codes = mailbox.setdefault("_seen_otp_codes", [])
        if not isinstance(seen_codes, list):
            seen_codes = []
            mailbox["_seen_otp_codes"] = seen_codes
        deadline = time.monotonic() + max(0.0, float(self.conf["wait_timeout"]))
        interval = max(0.2, float(self.conf.get("wait_interval") or 3))
        if self.is_pickup_url(mailbox):
            interval = max(3.0, min(5.0, interval))
        mailbox.pop("_last_code_wait_error", None)
        mailbox["_icloud_messages_cache_reads"] = 0
        mailbox["_code_wait_attempts"] = 0
        mailbox.pop("_pickup_logged_error", None)
        stats = {key: 0 for key in ("empty_polls", "clean_empty_polls", "upstream_issue_polls",
                                   "request_errors", "matched_messages", "mismatch_messages",
                                   "missing_messages", "scope_messages")}
        shapes: set[str] = set()
        recipient_metadata_pending = False
        stable_scope_code = ""
        stable_scope_polls = 0
        service_issue_code = ""

        def log_pickup_issue(message: str) -> None:
            if mailbox.get("_pickup_logged_error") == message:
                return
            mailbox["_pickup_logged_error"] = message
            sink = PICKUP_DIAGNOSTIC_SINK.get()
            if callable(sink):
                try:
                    sink(f"[iCloud] {message}")
                except Exception:
                    pass

        def log_diagnostics() -> None:
            # These are local counts and a fixed-schema description, not any
            # upstream field values, mail contents, pickup URLs or OTPs.
            message = (
                f"[iCloud] 取码诊断 · 轮询={mailbox['_code_wait_attempts']} · "
                f"空响应={stats['empty_polls']} · 请求异常={stats['request_errors']} · "
                f"匹配记录={stats['matched_messages']} · 其他收件人={stats['mismatch_messages']} · "
                f"无收件人={stats['missing_messages']} · 仅邮箱归属={stats['scope_messages']} · "
                f"字段={';'.join(sorted(shapes)) or 'none'}"
            )
            sink = PICKUP_DIAGNOSTIC_SINK.get()
            if callable(sink):
                try:
                    sink(message)
                    return
                except Exception:
                    # Diagnostics must never change OTP acceptance or turn a
                    # successfully read code into a registration failure.
                    pass
            logger.warning("%s", message)

        def timed_out() -> None:
            if (
                mailbox.get("_pickup_transaction_infra_seen") is True
                or stats["request_errors"] > 0
                or stats["upstream_issue_polls"] > 0
                or mailbox.get("_pickup_supplier_unavailable_seen") is True
            ):
                # A successful empty response followed by a read timeout does
                # not prove that no OTP arrived during the full wait window.
                # Keep the account when any supplier request was unreliable.
                mailbox["_last_code_wait_error"] = (
                    "pickup_service_unavailable: 取件服务本轮读取不稳定，无法确认是否收到新验证码"
                    f"（错误代码={service_issue_code or mailbox.get('_pickup_last_upstream_error_code') or 'PICKUP_REQUEST_FAILED'}）"
                )
            elif stats["mismatch_messages"]:
                mailbox["_last_code_wait_error"] = (
                    "未找到发给当前邮箱地址的验证码（等待期间曾跳过其他收件人="
                    f"{stats['mismatch_messages']}条记录；空响应={stats['empty_polls']}次）"
                )
            elif stats["scope_messages"] or stats["missing_messages"]:
                mailbox["_last_code_wait_error"] = (
                    "取件响应缺少真实收件人（等待期间仅邮箱归属="
                    f"{stats['scope_messages']}条记录；无收件人={stats['missing_messages']}条记录；"
                    f"空响应={stats['empty_polls']}次）"
                )
            log_diagnostics()
            if recipient_metadata_pending:
                raise PickupRecipientMetadataError(
                    "pickup_recipient_metadata_required: 等待完整邮件已到时限，仍未取得当前别名的真实收件人信息"
                )

        def fresh_candidate(code, subject, received):
            return (
                bool(re.fullmatch(r"\d{6}", code)) and code not in seen_codes
                and not any(marker in subject.lower() for marker in ("new sign-in", "new login", "security alert"))
                and not (received is not None and _message_before_code_boundary(mailbox, {"received_at": received}))
            )

        while time.monotonic() < deadline:
            if callable(stop_check) and stop_check():
                return None
            mailbox["_code_wait_attempts"] += 1
            mailbox.pop("_last_code_wait_error", None)
            request_failed = False
            try:
                data = self.request_pickup(mailbox, timeout=deadline - time.monotonic())
            except PickupRateLimitedError as error:
                stats["request_errors"] += 1
                log_pickup_issue(f"取件服务限流：{error}")
                log_diagnostics()
                raise
            except ICloudApiError as error:
                # request_pickup errors are deliberately fixed, secret-free
                # strings. Do not log response bodies or the original error.
                mailbox["_last_code_wait_error"] = str(error)
                stats["request_errors"] += 1
                mailbox["_pickup_request_errors"] = int(
                    mailbox.get("_pickup_request_errors") or 0
                ) + 1
                mailbox["_pickup_transaction_infra_seen"] = True
                request_failed = True
                logger.warning("[iCloud] 取件服务取码暂时失败: %s", error)
                log_pickup_issue(f"取件服务取码异常：{error}")
                data = {"messages": []}
            shape = mailbox.get("_pickup_response_shape")
            if shape and len(shapes) < 5:
                shapes.add(shape)
            if callable(stop_check) and stop_check():
                return None
            if time.monotonic() >= deadline:
                timed_out()
                return None
            if not request_failed and not data.get("messages"):
                stats["empty_polls"] += 1
                upstream_code = str(mailbox.get("_pickup_error_code") or "")
                if upstream_code in {
                    "UPSTREAM_UNREACHABLE", "UPSTREAM_TIMEOUT", "UPSTREAM_ERROR",
                    "SERVICE_UNAVAILABLE",
                }:
                    stats["upstream_issue_polls"] += 1
                    service_issue_code = upstream_code
                    mailbox["_pickup_transaction_infra_seen"] = True
                    mailbox["_pickup_supplier_unavailable_seen"] = True
                    mailbox["_pickup_last_upstream_error_code"] = upstream_code
                else:
                    stats["clean_empty_polls"] += 1
                    mailbox["_pickup_supplier_unavailable_seen"] = False
                    mailbox.pop("_pickup_last_upstream_error_code", None)
            elif not request_failed:
                mailbox["_pickup_supplier_unavailable_seen"] = False
                mailbox.pop("_pickup_last_upstream_error_code", None)
            if not request_failed:
                mailbox["_pickup_successful_polls"] = int(
                    mailbox.get("_pickup_successful_polls") or 0
                ) + 1
            candidates = []
            unverified_recipients = []
            for message in data.get("messages", []):
                normalized = {
                    "code": message.get("code"), "subject": message.get("subject"),
                    "received_at": message.get("received_at"),
                    "text": "" if (self.pickup_parser.regex or self.pickup_parser.paths) else message.get("text"),
                }
                target = str(mailbox.get("address") or "").strip().lower()
                if message.get("_recipient_scope_only") and target != base_mailbox_address(target):
                    stats["scope_messages"] += 1
                    unverified_recipients.extend(_icloud_payload_code_candidates({"messages": [normalized]}))
                    continue
                addresses = set(pickup_recipient_addresses(message.get("to")))
                if (addresses and target not in addresses) or (
                    not addresses and target != base_mailbox_address(target)
                ):
                    stats["mismatch_messages" if addresses else "missing_messages"] += 1
                    mailbox["_last_code_wait_error"] = "未找到发给当前邮箱地址的验证码，已跳过其他收件人"
                    continue
                stats["matched_messages"] += 1
                candidates.extend(_icloud_payload_code_candidates({"messages": [normalized]}))
            for code, subject, received in candidates:
                if not fresh_candidate(code, subject, received):
                    continue
                seen_codes.append(code)
                mailbox.pop("_last_code_wait_error", None)
                log_diagnostics()
                logger.info("[iCloud] 已取得新验证码")
                return code
            scope_candidates = {
                code: (code, subject, received)
                for code, subject, received in unverified_recipients
                if fresh_candidate(code, subject, received)
            }
            fresh_scope = {
                code: candidate
                for code, candidate in scope_candidates.items()
                if candidate[2] is not None
                and _mailbox_code_boundary(mailbox) is not None
            }
            if len(fresh_scope) == 1:
                scope_code = next(iter(fresh_scope))
                if scope_code == stable_scope_code:
                    stable_scope_polls += 1
                else:
                    stable_scope_code = scope_code
                    stable_scope_polls = 1
            else:
                stable_scope_code = ""
                stable_scope_polls = 0
            if scope_candidates:
                # Some bridges publish the code before the full message/To.
                # Keep polling within this transaction without accepting an
                # unverified recipient or ending the task on the first poll.
                # A missing timestamp must retain this explicit diagnosis,
                # even though it can never qualify for the scoped fallback.
                recipient_metadata_pending = True
                mailbox["_last_code_wait_error"] = "候选验证码尚缺真实收件人或本轮到达时间，正在等待完整邮件记录"
            if (
                stable_scope_polls >= 2
                and mailbox.get("_allow_serialized_scope_code") is True
                and _mailbox_code_transaction_held(mailbox)
                and stats["mismatch_messages"] == 0
            ):
                # A few pickup bridges expose only one mailbox-scoped code and
                # never publish the alias's To header.  New registration may
                # accept that stable code only while it exclusively owns the
                # pickup credential AND a server timestamp proves arrival in
                # this OTP transaction. Repeated reads alone cannot establish
                # freshness of an old message with no timestamp.
                seen_codes.append(stable_scope_code)
                mailbox.pop("_last_code_wait_error", None)
                log_diagnostics()
                logger.info("[iCloud] 独占取件事务已取得稳定的新注册验证码")
                return stable_scope_code
            if not candidates and mailbox.get("_pickup_wait_error"):
                mailbox["_last_code_wait_error"] = mailbox["_pickup_wait_error"]
                log_pickup_issue(
                    f"{mailbox['_pickup_wait_error']}；{interval:g} 秒后刷新收件"
                )
            # Full pickup URLs usually return immediately with empty JSON.
            # Poll once per interval; there is no second /messages fallback.
            pause_until = min(deadline, time.monotonic() + interval)
            while True:
                if callable(stop_check) and stop_check():
                    return None
                remaining = pause_until - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(0.2, remaining))
        timed_out()
        return None

    def create_mailbox(
        self,
        username: str | None = None,
        *,
        allow_used: bool = False,
        allow_quarantined_existing: bool = False,
    ) -> dict[str, Any]:
        if not self.pool:
            raise RuntimeError(
                "iCloud pool is empty. "
                "Import email----api_key lines (Hide My Email API key)."
            )
        requested_email = str(username or "").strip().lower()
        tried: set[str] = set()
        while True:
            pickup_health = pickup_health_snapshot()
            with _mailbox_state_lock:
                with _with_state_file_lock():
                    store = _load_state_unlocked()
                    allowed_reserved_address = (
                        requested_email
                        if requested_email
                        and requested_email == str(
                            (getattr(self, "conf", {}) or {}).get("retry_reserved_email") or ""
                        ).strip().lower()
                        else ""
                    )
                    reserved_bases = _mailbox_live_reservation_bases(
                        store,
                        allow_reserved_address=allowed_reserved_address,
                    )

                    def candidate_available(item: dict[str, str]) -> bool:
                        credential_email = item["email"].strip().lower()
                        slot = _requested_mailbox_slot(requested_email, credential_email)
                        if not slot or credential_email in tried:
                            return False
                        entry = store.get(slot)
                        retry_reserved = (
                            str((entry or {}).get("state") or "").lower() == AUTO_RETRY_RESERVED_STATE
                            and slot == requested_email
                            and slot == str(self.conf.get("retry_reserved_email") or "").strip().lower()
                        )
                        health_row = pickup_health.get(
                            pickup_health_key(slot, self.name, self.provider_ref), {}
                        )
                        forced_existing_retry = bool(
                            allow_used
                            and allow_quarantined_existing
                            and requested_email
                            and slot == requested_email
                            and health_row.get("reason_code") == "code_wait_timeout"
                        )
                        if not forced_existing_retry and (not allow_used or (
                            health_row.get("reason_code") == "code_wait_timeout"
                        )) and not retry_reserved and pickup_health_quarantined(
                            slot, self.name, self.provider_ref,
                            snapshot=pickup_health, credential=item["api_key"],
                        ):
                            return False
                        if (entry or {}).get("deleted"):
                            return False
                        available = retry_reserved or _entry_available(entry) or (
                            allow_used
                            and str((entry or {}).get("state") or "").lower() == "used"
                        )
                        return available and not _mailbox_base_has_live_reservation(
                            store,
                            slot,
                            allow_reserved_address=slot if retry_reserved else "",
                            reserved_bases=reserved_bases,
                        )

                    credential = next(
                        (
                            item
                            for item in self.pool
                            if candidate_available(item)
                        ),
                        None,
                    )
                    if credential is None:
                        scope = f" for {requested_email}" if requested_email else ""
                        reasons: dict[str, int] = {}
                        for item in self.pool:
                            credential_email = item["email"].strip().lower()
                            slot = _requested_mailbox_slot(requested_email, credential_email)
                            st = store.get(slot or credential_email) or {}
                            quarantined = (not allow_used or pickup_health.get(
                                pickup_health_key(slot or credential_email, self.name, self.provider_ref), {}
                            ).get("reason_code") == "code_wait_timeout") and pickup_health_quarantined(
                                slot or credential_email, self.name, self.provider_ref,
                                snapshot=pickup_health, credential=item["api_key"],
                            )
                            key = "pickup_timeout" if quarantined else str(st.get("state") or "available")
                            reasons[key] = reasons.get(key, 0) + 1
                        detail = ", ".join(f"{k}={v}" for k, v in sorted(reasons.items()))
                        reason = (
                            "iCloud mailbox slot unavailable"
                            if requested_email
                            else "iCloud pool exhausted"
                        )
                        recovery_hint = (
                            "匹配的邮箱槽位处于「收码超时」隔离，请确认实际收信状态。"
                            if reasons.get("pickup_timeout")
                            else "请核对目标邮箱的配置和槽位状态。"
                        )
                        raise RuntimeError(
                            f"[{self.label}] {reason}{scope} "
                            f"({len(self.pool)} total, tried {len(tried)}; {detail or 'none'}). "
                            f"{recovery_hint}"
                        )
                    email_lower = credential["email"].strip().lower()
                    slot_address = _requested_mailbox_slot(requested_email, email_lower)
                    store[slot_address] = {
                        "state": "in_use",
                        "reason": "",
                        "updated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S%z"),
                    }
                    _save_state_unlocked(store)

            tried.add(email_lower)
            login_email = base_mailbox_address(credential["email"])
            return {
                "provider": self.name,
                "provider_ref": self.provider_ref,
                "address": slot_address,
                "login_address": login_email,
                "base_address": login_email,
                "label": self.label,
                "password": "",  # ChatGPT password is generated by register_gpt
                "api_key": credential["api_key"],
                "api_base": self.api_base,
            }

    def _after_epoch(self, mailbox: dict[str, Any]) -> int | None:
        boundary = _mailbox_code_boundary(mailbox)
        if isinstance(boundary, datetime):
            if not boundary.tzinfo:
                boundary = boundary.replace(tzinfo=timezone.utc)
            return max(0, int(boundary.timestamp()) - 2)
        return None

    def _request_code(
        self,
        mailbox: dict[str, Any],
        *,
        timeout: int,
        exclude: list[str],
    ) -> dict[str, Any]:
        api_key = str(mailbox.get("api_key") or "").strip()
        email = str(mailbox.get("address") or "").strip()
        if not api_key:
            raise ICloudApiError("iCloud mailbox missing api_key")
        base = str(mailbox.get("api_base") or self.api_base).rstrip("/")
        api_timeout = max(
            1,
            min(ICLOUD_WAIT_REQUEST_MAX_SECONDS, int(timeout)),
        )
        now = time.monotonic()
        try:
            last_sync = float(mailbox.get("_icloud_wait_last_sync_monotonic") or 0)
        except (TypeError, ValueError):
            last_sync = 0.0
        try:
            resync_interval = float(
                self.conf.get("icloud_resync_interval")
                or ICLOUD_RESYNC_INTERVAL_SECONDS
            )
        except (TypeError, ValueError):
            resync_interval = ICLOUD_RESYNC_INTERVAL_SECONDS
        resync_interval = max(5.0, min(60.0, resync_interval))
        should_sync = last_sync <= 0 or now - last_sync >= resync_interval
        params: dict[str, Any] = {
            "key": api_key,
            "timeout": api_timeout,
            "interval": max(2, min(15, int(self.conf.get("wait_interval") or 3))),
            "sync": 1 if should_sync else 0,
            "max_age_seconds": ICLOUD_WAIT_MAX_AGE_SECONDS,
        }
        if email:
            params["email"] = email
        if exclude:
            params["exclude"] = ",".join(exclude)
        after = self._after_epoch(mailbox)
        if after is not None:
            params["after"] = after

        if should_sync:
            mailbox["_icloud_wait_last_sync_monotonic"] = now
        url = f"{base}/api/v1/code/wait"
        # A Cloudflare 504 is the gateway timing out while the mailbox API is
        # still polling. Retry the same poll briefly, then let wait_for_code
        # fall back to /messages without quarantining the mailbox.
        http_timeout = max(
            float(self.conf["request_timeout"]),
            float(api_timeout) + 15.0,
        )
        resp = None
        last_error: Exception | None = None
        for request_attempt in range(ICLOUD_WAIT_HTTP_RETRIES):
            try:
                resp = self.session.get(
                    url,
                    params=params,
                    headers={
                        "Accept": "application/json",
                        "User-Agent": self.conf["user_agent"],
                    },
                    timeout=http_timeout,
                )
                status = int(getattr(resp, "status_code", 0) or 0)
                if status not in ICLOUD_TRANSIENT_HTTP_STATUSES:
                    break
                if request_attempt + 1 < ICLOUD_WAIT_HTTP_RETRIES:
                    # Do not repeat another full long poll after the gateway
                    # already timed out. A short second poll reaches the cache
                    # quickly and keeps the registration deadline bounded.
                    params["timeout"] = min(15, api_timeout)
                    http_timeout = max(
                        float(self.conf["request_timeout"]),
                        float(params["timeout"]) + 15.0,
                    )
                    time.sleep(0.75 * (request_attempt + 1))
            except Exception as error:
                last_error = error
                if request_attempt + 1 >= ICLOUD_WAIT_HTTP_RETRIES:
                    raise ICloudApiError(
                        f"iCloud wait API request failed: {error}"
                    ) from error
                params["timeout"] = min(15, api_timeout)
                http_timeout = max(
                    float(self.conf["request_timeout"]),
                    float(params["timeout"]) + 15.0,
                )
                time.sleep(0.75 * (request_attempt + 1))
        if resp is None:
            raise ICloudApiError(
                f"iCloud wait API request failed: {last_error or 'empty response'}"
            )

        try:
            data = resp.json()
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}

        if resp.status_code != 200:
            detail = data.get("error") or data.get("message") or resp.text[:300]
            raise ICloudApiError(f"iCloud API HTTP {resp.status_code}: {detail}")

        # Some backends return 200 with ok=false for config errors
        if data.get("ok") is False:
            detail = data.get("error") or data.get("sync_error") or "unknown error"
            raise ICloudApiError(f"iCloud API error: {detail}")

        # sync_error with empty code — treat as soft failure for this poll
        sync_error = str(data.get("sync_error") or "").strip()
        code = str(data.get("code") or "").strip()
        if sync_error and not code and not _icloud_payload_code_candidates(data):
            # e.g. server missing App-specific password — surface clearly
            raise ICloudApiError(f"iCloud sync_error: {sync_error}")

        return data

    def _request_messages(
        self,
        mailbox: dict[str, Any],
        *,
        exclude: list[str],
    ) -> dict[str, Any]:
        """Read the provider cache when the long-poll response has no body."""
        api_key = str(mailbox.get("api_key") or "").strip()
        email = str(mailbox.get("address") or "").strip()
        base = str(mailbox.get("api_base") or self.api_base).rstrip("/")
        params: dict[str, Any] = {
            "key": api_key,
            "limit": max(1, min(20, int(self.conf.get("message_limit") or 10))),
        }
        if email:
            params["email"] = email
        if exclude:
            params["exclude"] = ",".join(exclude)
        after = self._after_epoch(mailbox)
        if after is not None:
            params["after"] = after
        try:
            resp = self.session.get(
                f"{base}/api/v1/messages",
                params=params,
                headers={
                    "Accept": "application/json",
                    "User-Agent": self.conf["user_agent"],
                },
                timeout=min(10.0, float(self.conf["request_timeout"])),
            )
        except Exception as error:
            raise ICloudApiError(f"iCloud messages request failed: {error}") from error
        try:
            data = resp.json()
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}
        if resp.status_code != 200:
            detail = data.get("error") or data.get("message") or resp.text[:300]
            raise ICloudApiError(f"iCloud messages HTTP {resp.status_code}: {detail}")
        if data.get("ok") is False:
            detail = data.get("error") or data.get("message") or "unknown error"
            raise ICloudApiError(f"iCloud messages API error: {detail}")
        return data

    def wait_for_code(
        self,
        mailbox: dict[str, Any],
        stop_check=None,
    ) -> str | None:
        if self.is_pickup_url(mailbox):
            return self._wait_for_pickup_code(mailbox, stop_check=stop_check)
        seen_codes = mailbox.setdefault("_seen_otp_codes", [])
        if not isinstance(seen_codes, list):
            seen_codes = []
            mailbox["_seen_otp_codes"] = seen_codes
        exclude = [str(c) for c in seen_codes if str(c).strip()]

        total_wait = float(self.conf["wait_timeout"])
        deadline = time.monotonic() + total_wait
        attempt = 0
        mailbox.pop("_icloud_wait_last_sync_monotonic", None)
        mailbox.pop("_last_code_wait_error", None)
        mailbox["_icloud_messages_cache_reads"] = 0
        mailbox["_code_wait_attempts"] = 0

        def read_messages_cache() -> dict[str, Any]:
            data = self._request_messages(mailbox, exclude=exclude)
            mailbox["_icloud_messages_cache_reads"] = int(
                mailbox.get("_icloud_messages_cache_reads") or 0
            ) + 1
            return data

        while time.monotonic() < deadline:
            if callable(stop_check) and stop_check():
                logger.info(
                    "[%s] 已停止，中止等待验证码 %s",
                    self.name,
                    mailbox.get("address", "?"),
                )
                return None

            remaining = max(1, int(deadline - time.monotonic()))
            # long-poll chunks so stop_check stays somewhat responsive
            chunk = min(
                max(5, int(self.conf.get("wait_chunk") or 30)),
                remaining,
                max(5, int(self.conf.get("wait_timeout") or 90)),
            )
            attempt += 1
            mailbox["_code_wait_attempts"] = attempt
            try:
                data = self._request_code(mailbox, timeout=chunk, exclude=exclude)
            except ICloudApiError as error:
                err_text = str(error)
                mailbox["_last_code_wait_error"] = err_text[:300]
                # hard config / key errors: re-raise so caller can mark mailbox
                hard = any(
                    m in err_text.lower()
                    for m in (
                        "api key",
                        "不正确",
                        "invalid key",
                        "unauthorized",
                        "401",
                        "403",
                        "app 专用密码",
                        "app-specific",
                        "填写 icloud",
                    )
                )
                logger.warning(
                    "[%s] 取码 #%d 失败 %s: %s",
                    self.name,
                    attempt,
                    mailbox.get("address", "?"),
                    err_text[:200],
                )
                if hard and attempt >= 2:
                    raise
                data = {}
                if not hard:
                    try:
                        data = read_messages_cache()
                    except Exception as cache_error:
                        logger.debug(
                            "[%s] /wait 失败后的 /messages 兜底读取失败 %s: %s",
                            self.name,
                            mailbox.get("address", "?"),
                            str(cache_error)[:200],
                        )
                if not _icloud_payload_code_candidates(data):
                    for _ in range(
                        max(1, int(max(0.2, self.conf["wait_interval"]) * 5))
                    ):
                        if callable(stop_check) and stop_check():
                            return None
                        time.sleep(0.2)
                    continue

            candidates = _icloud_payload_code_candidates(data)
            if not any(
                re.fullmatch(r"\d{6}", code)
                and code not in exclude
                and not any(
                    marker in subject.lower()
                    for marker in ("new sign-in", "new login", "security alert")
                )
                and not (
                    received_at is not None
                    and _message_before_code_boundary(
                        mailbox, {"received_at": received_at}
                    )
                )
                for code, subject, received_at in candidates
            ):
                try:
                    cached = read_messages_cache()
                    candidates.extend(_icloud_payload_code_candidates(cached))
                except Exception as error:
                    logger.debug(
                        "[%s] /messages 兜底读取失败 %s: %s",
                        self.name,
                        mailbox.get("address", "?"),
                        str(error)[:200],
                    )
            for code, subject, received_at in candidates:
                if received_at is not None and _message_before_code_boundary(
                    mailbox, {"received_at": received_at}
                ):
                    continue
                subject_lower = subject.lower()
                rejected_notice = any(
                    marker in subject_lower
                    for marker in ("new sign-in", "new login", "security alert")
                )
                if not re.fullmatch(r"\d{6}", code) or rejected_notice:
                    if code not in exclude:
                        seen_codes.append(code)
                        exclude.append(code)
                        reason = (
                            "非 6 位候选码"
                            if not re.fullmatch(r"\d{6}", code)
                            else "登录提醒邮件"
                        )
                        print(
                            f"  [iCloud] {mailbox.get('address', '?')} "
                            f"已忽略{reason}: {code}"
                            + (f" · {subject[:60]}" if subject else "")
                        )
                    continue
                if code not in exclude:
                    seen_codes.append(code)
                    mailbox.pop("_last_code_wait_error", None)
                    print(
                        f"  [iCloud] {mailbox.get('address', '?')} 已收到验证码"
                        + (f" · {subject[:60]}" if subject else "")
                    )
                    return code
            # already used — keep waiting with exclude
            # empty / timeout chunk — loop until total wait exhausted

        return None


class DomainApiProvider:
    """Freemail-compatible custom domain mailboxes.

    The provider logs in to a Freemail panel, creates a mailbox on demand, and
    polls that mailbox through the panel's JSON APIs.
    """

    name = "domain_api"

    def __init__(self, entry: dict, conf: dict):
        self.conf = conf
        self.provider_ref = str(entry.get("provider_ref") or "")
        self.label = str(entry.get("label") or self.provider_ref or "Domain Mail")
        self.api_base = (
            str(entry.get("api_base") or entry.get("base_url") or DOMAIN_API_DEFAULT_BASE)
            .strip()
            .rstrip("/")
            or DOMAIN_API_DEFAULT_BASE
        )
        self.username = str(entry.get("username") or "").strip()
        self.password = str(entry.get("password") or "").strip()
        self.default_domain = str(
            entry.get("default_domain") or entry.get("domain") or ""
        ).strip()
        try:
            self.domain_index = int(entry.get("domain_index"))
        except (TypeError, ValueError):
            self.domain_index = None
        self.local_length = max(
            8,
            min(
                30,
                int(entry.get("local_length") or DOMAIN_API_DEFAULT_LOCAL_LENGTH),
            ),
        )
        self.message_limit = max(1, int(entry.get("message_limit") or 10))
        self.session = _http_session()
        self._cache_entry = _domain_api_cache_entry(
            self.api_base,
            self.username,
            self.password,
        )
        self._cache_lock = self._cache_entry["lock"]
        self._load_cached_cookies()

    def close(self) -> None:
        self.session.close()

    def _load_cached_cookies(self) -> None:
        cookies = self._cache_entry.get("cookies")
        if cookies is not None:
            self.session.cookies.update(cookies)

    def _store_cached_cookies(self, *, logged_in: bool | None = None) -> None:
        self._cache_entry["cookies"] = self.session.cookies.copy()
        if logged_in is not None:
            self._cache_entry["logged_in"] = logged_in

    def _json_or_error(self, resp, *, action: str) -> Any:
        try:
            data = resp.json()
        except Exception:
            data = None
        if resp.status_code != 200:
            if isinstance(data, dict):
                detail = data.get("error") or data.get("message") or data
            else:
                detail = resp.text[:300]
            raise DomainApiError(f"Domain mail {action} HTTP {resp.status_code}: {detail}")
        return data

    def _login(self, *, force: bool = False) -> None:
        with self._cache_lock:
            if not force and self._cache_entry.get("logged_in"):
                self._load_cached_cookies()
                return
            if not self.username or not self.password:
                raise DomainApiError("Domain mail missing username or password")
            resp = self.session.post(
                f"{self.api_base}/api/login",
                json={"username": self.username, "password": self.password},
                headers={"Accept": "application/json", "User-Agent": self.conf["user_agent"]},
                timeout=self.conf["request_timeout"],
            )
            data = self._json_or_error(resp, action="login")
            if not isinstance(data, dict) or not data.get("success"):
                self._store_cached_cookies(logged_in=False)
                raise DomainApiError(
                    "Domain mail login failed: "
                    + str((data or {}).get("error") or (data or {}).get("message") or data)
                )
            self._store_cached_cookies(logged_in=True)

    def _request_json(self, method: str, path: str, *, action: str, **kwargs: Any) -> Any:
        self._login()
        headers = dict(kwargs.pop("headers", {}) or {})
        headers.setdefault("Accept", "application/json")
        headers.setdefault("User-Agent", self.conf["user_agent"])
        timeout = kwargs.pop("timeout", self.conf["request_timeout"])
        resp = self.session.request(
            method,
            f"{self.api_base}{path}",
            headers=headers,
            timeout=timeout,
            **kwargs,
        )
        if resp.status_code in {401, 403}:
            self._store_cached_cookies(logged_in=False)
            self._login(force=True)
            resp = self.session.request(
                method,
                f"{self.api_base}{path}",
                headers=headers,
                timeout=timeout,
                **kwargs,
            )
        if resp.status_code == 200:
            self._store_cached_cookies()
        return self._json_or_error(resp, action=action)

    def fetch_domains(self, *, force: bool = False) -> list[str]:
        cached = self._cache_entry.get("domains_cache")
        if cached is not None and not force:
            return list(cached)
        data = self._request_json("GET", "/api/domains", action="domains")
        if not isinstance(data, list):
            raise DomainApiError("Domain mail domains response is not a list")
        domains = [str(item or "").strip() for item in data if str(item or "").strip()]
        if not domains:
            raise DomainApiError("Domain mail returned an empty domain list")
        self._cache_entry["domains_cache"] = list(domains)
        return list(domains)

    def _select_domain(self, requested_domain: str = "") -> tuple[int, str]:
        domains = self.fetch_domains()
        wanted = str(requested_domain or self.default_domain or "").strip().lower()
        if wanted:
            for index, domain in enumerate(domains):
                if domain.lower() == wanted:
                    return index, domain
            raise DomainApiError(f"Domain mail domain not available: {wanted}")
        if self.domain_index is not None and 0 <= self.domain_index < len(domains):
            return self.domain_index, domains[self.domain_index]
        return 0, domains[0]

    def _reserve_address(self, address: str, *, allow_used: bool = False) -> None:
        target = str(address or "").strip().lower()
        if not target:
            raise RuntimeError("Domain mail returned an empty address")
        with _mailbox_state_lock:
            with _with_state_file_lock():
                store = _load_state_unlocked()
                entry = store.get(target)
                if not (
                    _entry_available(entry)
                    or (
                        allow_used
                        and str((entry or {}).get("state") or "").lower() == "used"
                    )
                ):
                    state = str((entry or {}).get("state") or "unavailable")
                    raise RuntimeError(f"[{self.label}] Domain mailbox unavailable: {target} ({state})")
                store[target] = {
                    "state": "in_use",
                    "reason": "",
                    "updated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S%z"),
                }
                _save_state_unlocked(store)

    def _mailbox_info(self, address: str) -> dict[str, Any] | None:
        try:
            data = self._request_json(
                "GET",
                "/api/mailbox/info",
                action="mailbox info",
                params={"address": address},
                timeout=min(float(self.conf["request_timeout"]), 10.0),
            )
        except Exception:
            return None
        return data if isinstance(data, dict) and data.get("address") else None

    def _create_custom(self, local: str, domain_index: int, address: str) -> dict[str, Any]:
        try:
            data = self._request_json(
                "POST",
                "/api/create",
                action="create mailbox",
                json={"local": local, "domainIndex": domain_index},
            )
        except DomainApiError:
            info = self._mailbox_info(address)
            if info:
                return info
            raise
        if not isinstance(data, dict) or not str(data.get("email") or "").strip():
            raise DomainApiError(f"Domain mail create response missing email: {data}")
        return data

    def _generate_mailbox(self, domain_index: int) -> dict[str, Any]:
        data = self._request_json(
            "GET",
            "/api/generate",
            action="generate mailbox",
            params={"length": self.local_length, "domainIndex": domain_index},
        )
        if not isinstance(data, dict) or not str(data.get("email") or "").strip():
            raise DomainApiError(f"Domain mail generate response missing email: {data}")
        return data

    def create_mailbox(
        self,
        username: str | None = None,
        *,
        allow_used: bool = False,
    ) -> dict[str, Any]:
        requested = str(username or "").strip().lower()
        remote: dict[str, Any]
        if requested:
            if "@" in requested:
                local, requested_domain = requested.rsplit("@", 1)
            else:
                local, requested_domain = requested, ""
            if not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", local or ""):
                raise RuntimeError(f"Domain mailbox local part is invalid: {local}")
            domain_index, domain = self._select_domain(requested_domain)
            address = f"{local}@{domain}".lower()
            self._reserve_address(address, allow_used=allow_used)
            try:
                remote = self._create_custom(local, domain_index, address)
            except Exception:
                _release_state(address, any_state=True)
                raise
        else:
            domain_index, _domain = self._select_domain()
            last_error = ""
            for _attempt in range(5):
                remote = self._generate_mailbox(domain_index)
                address = str(remote.get("email") or "").strip().lower()
                try:
                    self._reserve_address(address, allow_used=allow_used)
                    break
                except RuntimeError as error:
                    last_error = str(error)
                    continue
            else:
                raise RuntimeError(last_error or "Domain mail generated no usable address")

        email = str(remote.get("email") or remote.get("address") or address).strip().lower()
        return {
            "provider": self.name,
            "provider_ref": self.provider_ref,
            "address": email,
            "login_address": email,
            "base_address": email,
            "label": self.label,
            "api_base": self.api_base,
            "remote_id": str(remote.get("id") or ""),
            "domain": email.rsplit("@", 1)[1] if "@" in email else "",
        }

    @staticmethod
    def _recipients(item: dict[str, Any], fallback: str) -> list[str]:
        raw = item.get("recipients")
        if raw in (None, ""):
            raw = item.get("to_addrs") or item.get("to") or item.get("recipient")
        if isinstance(raw, list):
            values = [str(value or "").strip().lower() for value in raw]
        else:
            text = str(raw or "")
            values = [
                value.strip().lower()
                for value in re.split(r"[,;\s]+", text)
                if value.strip()
            ]
            if not values:
                values = [
                    value.lower()
                    for value in re.findall(
                        r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}",
                        text,
                    )
                ]
        return [value for value in values if "@" in value] or [fallback.lower()]

    def _email_detail(self, message_id: Any) -> dict[str, Any]:
        if not str(message_id or "").strip():
            return {}
        try:
            data = self._request_json(
                "GET",
                f"/api/email/{message_id}",
                action="email detail",
                timeout=min(float(self.conf["request_timeout"]), 10.0),
            )
        except Exception:
            return {}
        return data if isinstance(data, dict) else {}

    def _normalize_message(self, mailbox: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
        address = str(mailbox.get("address") or "").strip().lower()
        message_id = str(item.get("id") or item.get("message_id") or "")
        code = str(item.get("verification_code") or item.get("code") or "").strip()
        text = str(
            item.get("content")
            or item.get("text_content")
            or item.get("body_text")
            or item.get("preview")
            or ""
        )
        if code and code not in text:
            text = f"Verification code: {code}\n{text}".strip()
        return {
            "provider": self.name,
            "mailbox": address,
            "message_id": message_id,
            "subject": str(item.get("subject") or ""),
            "sender": str(item.get("sender") or item.get("from") or ""),
            "recipients": self._recipients(item, address),
            "text_content": text,
            "html_content": str(item.get("html_content") or item.get("body_html") or ""),
            "received_at": _parse_received_at(
                item.get("received_at") or item.get("created_at") or item.get("date")
            ),
        }

    def fetch_recent_messages(self, mailbox: dict[str, Any]) -> list[dict[str, Any]]:
        address = str(mailbox.get("address") or "").strip()
        if not address:
            raise RuntimeError("Domain mailbox missing address")
        data = self._request_json(
            "GET",
            "/api/emails",
            action="emails",
            params={"mailbox": address},
            timeout=min(float(self.conf["request_timeout"]), 10.0),
        )
        if isinstance(data, dict):
            rows = data.get("list") or data.get("items") or data.get("emails") or []
        else:
            rows = data
        if not isinstance(rows, list):
            rows = []
        messages: list[dict[str, Any]] = []
        for raw in rows[: self.message_limit]:
            if not isinstance(raw, dict):
                continue
            item = dict(raw)
            if item.get("id") and not any(
                item.get(key)
                for key in ("content", "text_content", "html_content", "body_text", "body_html")
            ):
                detail = self._email_detail(item.get("id"))
                if detail:
                    item.update({k: v for k, v in detail.items() if v not in (None, "")})
            messages.append(self._normalize_message(mailbox, item))
        return messages

    def list_mailboxes(self, *, limit: int = 200) -> list[dict[str, Any]]:
        size = max(1, min(int(limit or 200), 2000))
        data = self._request_json(
            "GET",
            "/api/mailboxes",
            action="mailboxes",
            params={"page": 1, "size": size},
            timeout=min(float(self.conf["request_timeout"]), 10.0),
        )
        rows = data.get("list") if isinstance(data, dict) else data
        return [item for item in rows if isinstance(item, dict)] if isinstance(rows, list) else []

    def delete_mailbox(self, address: str) -> bool:
        self._request_json(
            "DELETE",
            "/api/mailboxes",
            action="delete mailbox",
            params={"address": address},
            timeout=min(float(self.conf["request_timeout"]), 10.0),
        )
        return True

    def wait_for_code(
        self,
        mailbox: dict[str, Any],
        stop_check=None,
    ) -> str | None:
        seen_value = mailbox.setdefault("_seen_code_message_refs", [])
        if not isinstance(seen_value, list):
            seen_value = []
            mailbox["_seen_code_message_refs"] = seen_value
        seen_refs = {str(item) for item in seen_value}

        deadline = time.monotonic() + self.conf["wait_timeout"]
        attempt = 0
        while time.monotonic() < deadline:
            if callable(stop_check) and stop_check():
                logger.info("[%s] 已停止，中止等待验证码 %s", self.name, mailbox.get("address", "?"))
                return None
            attempt += 1
            try:
                messages = self.fetch_recent_messages(mailbox)
            except Exception as error:
                mailbox["_last_code_wait_error"] = str(error)[:300]
                logger.warning(
                    "[%s] 轮询验证码 #%d 失败 %s: %s",
                    self.name,
                    attempt,
                    mailbox.get("address", "?"),
                    error,
                )
                messages = []
            target_address = str(mailbox.get("address") or "").strip().lower()
            for message in messages:
                if _message_before_code_boundary(mailbox, message):
                    continue
                recipients = [
                    str(r or "").strip().lower() for r in (message.get("recipients") or [])
                ]
                if target_address and recipients and target_address not in recipients:
                    continue
                ref = _message_tracking_ref(message)
                if ref in seen_refs:
                    continue
                code = _extract_code(message)
                if code:
                    seen_value.append(ref)
                    mailbox.pop("_last_code_wait_error", None)
                    print(f"  [域名邮箱] {mailbox.get('address', '?')} 已收到验证码")
                    return code
                seen_refs.add(ref)
            for _ in range(max(1, int(max(0.2, self.conf["wait_interval"]) * 5))):
                if callable(stop_check) and stop_check():
                    return None
                time.sleep(0.2)
        return None


class MaddyWebuiProvider:
    """Maddy WebUI automation provider.

    API base normally points at https://192.0.2.10/api with
    Host: mail-admin.example.invalid and uses MADDY_WEBUI_API_KEY with
    X-API-Key. Older api_token / Bearer setups are still accepted.
    """

    name = "maddy_webui"

    def __init__(self, entry: dict, conf: dict):
        self.conf = conf
        self.provider_ref = str(entry.get("provider_ref") or "")
        self.label = str(entry.get("label") or self.provider_ref or "Maddy WebUI")
        self.api_base = self._normalize_api_base(
            str(entry.get("api_base") or entry.get("base_url") or MADDY_WEBUI_DEFAULT_BASE)
        )
        self.api_host = self._resolve_api_host(entry, self.api_base)
        verify_raw = entry.get("verify_tls")
        if verify_raw is None:
            self.verify_tls = self._default_verify_tls(self.api_base, self.api_host)
        else:
            self.verify_tls = self._parse_bool(verify_raw)
        self.api_token = self._resolve_api_token(entry)
        self.api_key = self.api_token
        self.blocked_domains = _maddy_blocked_domains(entry)
        self.domains = [
            domain
            for domain in self._parse_domains(entry.get("domains"))
            if domain not in self.blocked_domains
        ]
        self.default_domain = self._first_allowed_domain(
            str(entry.get("default_domain") or entry.get("domain") or "").strip().lower(),
            self.domains,
        )
        self.local_length = max(
            8,
            min(
                30,
                int(entry.get("local_length") or MADDY_WEBUI_DEFAULT_LOCAL_LENGTH),
            ),
        )
        self.message_limit = max(1, int(entry.get("message_limit") or 10))
        self.mailbox_password = str(
            entry.get("mailbox_password") or entry.get("account_password") or ""
        ).strip()
        self.session = _http_session()
        self._domain_info_cache: dict[str, Any] | None = None

    @staticmethod
    def _normalize_api_base(raw: str) -> str:
        base = str(raw or "").strip().rstrip("/") or MADDY_WEBUI_DEFAULT_BASE
        if str(urlparse(base).hostname or "").strip().lower() == MADDY_WEBUI_DEFAULT_HOST:
            base = MADDY_WEBUI_DEFAULT_BASE
        if not base.endswith("/api"):
            base = f"{base}/api"
        return base

    @staticmethod
    def _parse_bool(raw: Any) -> bool:
        if isinstance(raw, bool):
            return raw
        value = str(raw or "").strip().lower()
        if value in {"1", "true", "yes", "y", "on"}:
            return True
        if value in {"0", "false", "no", "n", "off"}:
            return False
        return bool(raw)

    @staticmethod
    def _host_from_base(base: str) -> str:
        return str(urlparse(str(base or "")).hostname or "").strip().lower()

    @classmethod
    def _resolve_api_host(cls, entry: dict, api_base: str) -> str:
        override = str(entry.get("api_host") or entry.get("host") or "").strip().lower()
        if override:
            return override
        base_host = cls._host_from_base(api_base)
        if not base_host:
            return ""
        try:
            ipaddress.ip_address(base_host)
        except ValueError:
            return base_host
        return MADDY_WEBUI_DEFAULT_HOST

    @classmethod
    def _default_verify_tls(cls, api_base: str, api_host: str) -> bool:
        base_host = cls._host_from_base(api_base)
        if not base_host:
            return True
        try:
            ipaddress.ip_address(base_host)
        except ValueError:
            return True
        return False

    @staticmethod
    def _normalize_api_token(raw: Any) -> str:
        token = str(raw or "").strip()
        if not token:
            return ""
        if token in {
            "MADDY_WEBUI_API_KEY",
            "${MADDY_WEBUI_API_KEY}",
            "MADDY_WEBUI_API_TOKEN",
            "${MADDY_WEBUI_API_TOKEN}",
        }:
            return ""
        if token.startswith("<") and token.endswith(">"):
            return ""
        return token

    @classmethod
    def _resolve_api_token(cls, entry: dict) -> str:
        env_name = str(entry.get("api_token_env") or "").strip()
        key_env_name = str(entry.get("api_key_env") or "").strip()
        candidates = [
            entry.get("api_key"),
            entry.get("key"),
            entry.get("api_token"),
            entry.get("token"),
            os.environ.get(key_env_name) if key_env_name else "",
            os.environ.get(env_name) if env_name else "",
            os.environ.get("MADDY_WEBUI_API_KEY"),
            os.environ.get("MADDY_WEBUI_API_TOKEN"),
        ]
        for raw in candidates:
            token = cls._normalize_api_token(raw)
            if token:
                return token
        return ""

    @staticmethod
    def _parse_domains(raw: Any) -> list[str]:
        return _normalize_domain_values(raw)

    def _first_allowed_domain(self, preferred: str, domains: list[str] | None = None) -> str:
        wanted = str(preferred or "").strip().lower()
        if wanted and wanted not in self.blocked_domains:
            return wanted
        for domain in domains or []:
            if domain and domain not in self.blocked_domains:
                return domain
        return ""

    def _domain_info_from_response(self, data: Any) -> dict[str, Any]:
        if isinstance(data, dict):
            raw_domains = (
                data.get("domains")
                or data.get("items")
                or data.get("list")
                or data.get("data")
                or []
            )
            primary_domain = str(
                data.get("primaryDomain")
                or data.get("primary_domain")
                or data.get("defaultDomain")
                or data.get("default_domain")
                or ""
            ).strip().lower()
        elif isinstance(data, list):
            raw_domains = data
            primary_domain = ""
        else:
            raise MaddyWebuiError("Maddy WebUI domains response is not an object/list")

        domains = self._parse_domains(raw_domains)
        if primary_domain and primary_domain not in self.blocked_domains:
            domains = self._parse_domains([primary_domain, *domains])
        domains = [domain for domain in domains if domain not in self.blocked_domains]
        if not domains:
            raise MaddyWebuiError("Maddy WebUI returned an empty domain list")
        resolved_primary = self._first_allowed_domain(primary_domain, domains)
        if resolved_primary and resolved_primary not in domains:
            domains = [resolved_primary, *domains]
        return {
            "primary_domain": resolved_primary or domains[0],
            "domains": domains,
            "count": len(domains),
        }

    def fetch_domain_info(self, *, force: bool = False) -> dict[str, Any]:
        cached = self._domain_info_cache
        if cached is not None and not force:
            return {
                "primary_domain": str(cached.get("primary_domain") or ""),
                "domains": list(cached.get("domains") or []),
                "count": int(cached.get("count") or 0),
            }
        data = self._request_json(
            "GET",
            "/automation/domains",
            action="domains",
            timeout=min(float(self.conf.get("request_timeout") or 30), 10.0),
        )
        info = self._domain_info_from_response(data)
        self._domain_info_cache = {
            "primary_domain": str(info.get("primary_domain") or ""),
            "domains": list(info.get("domains") or []),
            "count": int(info.get("count") or 0),
        }
        return {
            "primary_domain": str(info.get("primary_domain") or ""),
            "domains": list(info.get("domains") or []),
            "count": int(info.get("count") or 0),
        }

    def fetch_domains(self, *, force: bool = False) -> list[str]:
        return list(self.fetch_domain_info(force=force).get("domains") or [])

    def close(self) -> None:
        self.session.close()

    def _headers(self) -> dict[str, str]:
        if not self.api_token:
            raise MaddyWebuiError(
                "Maddy WebUI API key missing; set mail.providers[].api_key "
                "or process env MADDY_WEBUI_API_KEY"
            )
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "X-API-Key": self.api_token,
            "Authorization": f"Bearer {self.api_token}",
            "User-Agent": self.conf["user_agent"],
        }
        if self.api_host:
            headers["Host"] = self.api_host
        return headers

    def _json_or_error(self, resp, *, action: str, empty_404: bool = False) -> Any:
        try:
            data = resp.json()
        except Exception:
            data = None
        if empty_404 and resp.status_code == 404:
            return []
        if not (200 <= int(resp.status_code) < 300):
            if isinstance(data, dict):
                detail = data.get("error") or data.get("message") or data
            else:
                detail = resp.text[:300]
            raise MaddyWebuiError(
                f"Maddy WebUI {action} HTTP {resp.status_code}: {detail}"
            )
        return data

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        action: str,
        empty_404: bool = False,
        **kwargs: Any,
    ) -> Any:
        headers = dict(kwargs.pop("headers", {}) or {})
        for key, value in self._headers().items():
            headers.setdefault(key, value)
        timeout = kwargs.pop("timeout", self.conf["request_timeout"])
        verify = kwargs.pop("verify", self.verify_tls)
        request_kwargs = dict(
            headers=headers,
            timeout=timeout,
            verify=verify,
            **kwargs,
        )
        if verify is False:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", InsecureRequestWarning)
                resp = self.session.request(method, f"{self.api_base}{path}", **request_kwargs)
        else:
            resp = self.session.request(method, f"{self.api_base}{path}", **request_kwargs)
        return self._json_or_error(resp, action=action, empty_404=empty_404)

    def _configured_domains(self) -> list[str]:
        return [
            domain
            for domain in self._parse_domains([self.default_domain, *self.domains])
            if domain not in self.blocked_domains
        ]

    def _select_domain(self, requested_domain: str = "") -> str:
        requested = str(requested_domain or "").strip().lower()
        configured = self._configured_domains()
        if requested:
            if requested in self.blocked_domains:
                raise MaddyWebuiError(f"Maddy WebUI domain blocked: {requested}")
            if not configured or requested not in configured:
                try:
                    remote_domains = set(self.fetch_domains())
                except Exception as error:
                    if configured:
                        raise MaddyWebuiError(
                            f"Maddy WebUI domain not configured: {requested}"
                        ) from error
                    raise
                if requested not in remote_domains:
                    raise MaddyWebuiError(
                        f"Maddy WebUI domain not available: {requested}"
                    )
            return requested
        if configured:
            return configured[0]
        info = self.fetch_domain_info()
        primary_domain = str(info.get("primary_domain") or "").strip().lower()
        domains = self._parse_domains(info.get("domains"))
        if primary_domain:
            return primary_domain
        if domains:
            return domains[0]
        raise MaddyWebuiError("Maddy WebUI missing default_domain/domains")

    @staticmethod
    def _random_local(length: int) -> str:
        alphabet = string.ascii_lowercase + string.digits
        return "".join(secrets.choice(alphabet) for _ in range(max(8, length)))

    def _new_mailbox_password(self) -> str:
        if len(self.mailbox_password) >= 8:
            return self.mailbox_password
        alphabet = string.ascii_letters + string.digits
        return "".join(secrets.choice(alphabet) for _ in range(18))

    def _reserve_address(self, address: str, *, allow_used: bool = False) -> None:
        target = str(address or "").strip().lower()
        if not target:
            raise RuntimeError("Maddy WebUI returned an empty address")
        domain = target.rsplit("@", 1)[1] if "@" in target else ""
        with _mailbox_state_lock:
            with _with_state_file_lock():
                store = _load_state_unlocked()
                entry = store.get(target)
                if not (
                    _entry_available(entry)
                    or (
                        allow_used
                        and str((entry or {}).get("state") or "").lower() == "used"
                    )
                ):
                    state = str((entry or {}).get("state") or "unavailable")
                    raise RuntimeError(
                        f"[{self.label}] Maddy mailbox unavailable: {target} ({state})"
                    )
                store[target] = {
                    "state": "in_use",
                    "reason": "",
                    "updated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S%z"),
                    "provider": self.name,
                    "provider_ref": self.provider_ref,
                    "label": self.label,
                    "api_base": self.api_base,
                    "domain": domain,
                }
                _save_state_unlocked(store)

    def _mailbox_path(self, address: str) -> str:
        return quote(str(address or "").strip(), safe="")

    def _mailbox_exists(self, address: str) -> bool:
        try:
            data = self._request_json(
                "GET",
                f"/automation/mailboxes/{self._mailbox_path(address)}/folders",
                action="folders",
                empty_404=True,
                timeout=min(float(self.conf["request_timeout"]), 10.0),
            )
        except Exception:
            return False
        return isinstance(data, list)

    def _create_remote(self, address: str) -> dict[str, Any]:
        try:
            data = self._request_json(
                "POST",
                "/automation/mailboxes",
                action="create mailbox",
                json={"email": address, "password": self._new_mailbox_password()},
            )
        except MaddyWebuiError:
            if self._mailbox_exists(address):
                return {"email": address, "mailbox": True, "exists": True}
            raise
        if not isinstance(data, dict):
            raise MaddyWebuiError(f"Maddy WebUI create response is not an object: {data}")
        email = str(data.get("email") or address).strip().lower()
        if "@" not in email:
            raise MaddyWebuiError(f"Maddy WebUI create response missing email: {data}")
        data["email"] = email
        return data

    def create_mailbox(
        self,
        username: str | None = None,
        *,
        allow_used: bool = False,
    ) -> dict[str, Any]:
        requested = str(username or "").strip().lower()
        if requested:
            if "@" in requested:
                local, requested_domain = requested.rsplit("@", 1)
            else:
                local, requested_domain = requested, ""
            local = local.strip().lower()
            if not re.fullmatch(r"[a-z0-9._%+\-]{1,64}", local or "") or ".." in local:
                raise RuntimeError(f"Maddy mailbox local part is invalid: {local}")
            domain = self._select_domain(requested_domain)
            address = f"{local}@{domain}".lower()
            self._reserve_address(address, allow_used=allow_used)
            try:
                remote = self._create_remote(address)
            except Exception:
                _release_state(address, any_state=True)
                raise
        else:
            domain = self._select_domain()
            last_error = ""
            for _attempt in range(8):
                address = f"{self._random_local(self.local_length)}@{domain}".lower()
                try:
                    self._reserve_address(address, allow_used=allow_used)
                except RuntimeError as error:
                    last_error = str(error)
                    continue
                try:
                    remote = self._create_remote(address)
                    break
                except Exception as error:
                    last_error = str(error)
                    _release_state(address, any_state=True)
                    continue
            else:
                raise RuntimeError(last_error or "Maddy WebUI generated no usable address")

        email = str(remote.get("email") or address).strip().lower()
        return {
            "provider": self.name,
            "provider_ref": self.provider_ref,
            "address": email,
            "login_address": email,
            "base_address": email,
            "label": self.label,
            "api_base": self.api_base,
            "domain": email.rsplit("@", 1)[1] if "@" in email else "",
        }

    @staticmethod
    def _recipients(item: dict[str, Any], fallback: str) -> list[str]:
        raw = item.get("to") or item.get("recipients") or item.get("recipient")
        values: list[str] = []
        if isinstance(raw, list):
            text_values = [str(value or "") for value in raw]
        else:
            text_values = [str(raw or "")]
        for text in text_values:
            values.extend(
                value.lower()
                for value in re.findall(
                    r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}",
                    text,
                )
            )
        return values or [fallback.lower()]

    def _normalize_message(self, mailbox: dict[str, Any], item: dict[str, Any]) -> dict[str, Any]:
        address = str(mailbox.get("address") or "").strip().lower()
        uid = str(item.get("uid") or item.get("id") or item.get("message_id") or "")
        return {
            "provider": self.name,
            "mailbox": address,
            "message_id": uid,
            "subject": str(item.get("subject") or ""),
            "sender": str(item.get("from") or item.get("sender") or ""),
            "recipients": self._recipients(item, address),
            "text_content": str(
                item.get("text")
                or item.get("text_content")
                or item.get("body_text")
                or item.get("preview")
                or ""
            ),
            "html_content": str(item.get("html") or item.get("html_content") or ""),
            "received_at": _parse_received_at(
                item.get("date") or item.get("received_at") or item.get("created_at")
            ),
        }

    def _message_detail(self, address: str, uid: Any) -> dict[str, Any]:
        if not str(uid or "").strip():
            return {}
        data = self._request_json(
            "GET",
            f"/automation/mailboxes/{self._mailbox_path(address)}/messages/{uid}",
            action="message detail",
            params={"folder": "INBOX"},
            empty_404=True,
            timeout=min(float(self.conf["request_timeout"]), 10.0),
        )
        return data if isinstance(data, dict) else {}

    def fetch_recent_messages(self, mailbox: dict[str, Any]) -> list[dict[str, Any]]:
        address = str(mailbox.get("address") or "").strip()
        if not address:
            raise RuntimeError("Maddy mailbox missing address")
        data = self._request_json(
            "GET",
            f"/automation/mailboxes/{self._mailbox_path(address)}/messages",
            action="messages",
            params={"folder": "INBOX", "limit": self.message_limit},
            empty_404=True,
            timeout=min(float(self.conf["request_timeout"]), 10.0),
        )
        rows = data if isinstance(data, list) else []
        messages: list[dict[str, Any]] = []
        for raw in rows[: self.message_limit]:
            if not isinstance(raw, dict):
                continue
            item = dict(raw)
            if item.get("uid") and not (item.get("text") or item.get("html")):
                detail = self._message_detail(address, item.get("uid"))
                if detail:
                    item.update({k: v for k, v in detail.items() if v not in (None, "")})
            messages.append(self._normalize_message(mailbox, item))
        return messages

    def wait_for_code(
        self,
        mailbox: dict[str, Any],
        stop_check=None,
    ) -> str | None:
        seen_value = mailbox.setdefault("_seen_code_message_refs", [])
        if not isinstance(seen_value, list):
            seen_value = []
            mailbox["_seen_code_message_refs"] = seen_value
        seen_refs = {str(item) for item in seen_value}

        deadline = time.monotonic() + self.conf["wait_timeout"]
        attempt = 0
        while time.monotonic() < deadline:
            if callable(stop_check) and stop_check():
                logger.info("[%s] 已停止，中止等待验证码 %s", self.name, mailbox.get("address", "?"))
                return None
            attempt += 1
            try:
                messages = self.fetch_recent_messages(mailbox)
            except Exception as error:
                mailbox["_last_code_wait_error"] = str(error)[:300]
                logger.warning(
                    "[%s] 轮询验证码 #%d 失败 %s: %s",
                    self.name,
                    attempt,
                    mailbox.get("address", "?"),
                    error,
                )
                messages = []
            target_address = str(mailbox.get("address") or "").strip().lower()
            for message in messages:
                if _message_before_code_boundary(mailbox, message):
                    continue
                recipients = [
                    str(r or "").strip().lower() for r in (message.get("recipients") or [])
                ]
                if target_address and recipients and target_address not in recipients:
                    continue
                ref = _message_tracking_ref(message)
                if ref in seen_refs:
                    continue
                code = _extract_code(message)
                if code:
                    seen_value.append(ref)
                    mailbox.pop("_last_code_wait_error", None)
                    print(f"  [Maddy] {mailbox.get('address', '?')} 已收到验证码")
                    return code
                seen_refs.add(ref)
            for _ in range(max(1, int(max(0.2, self.conf["wait_interval"]) * 5))):
                if callable(stop_check) and stop_check():
                    return None
                time.sleep(0.2)
        return None


class FastmailApiProvider:
    """Fastmail alias pool via a mailcode-api service.

    The service owns the alias pool:
      POST /api/v1/accounts/{account}/pool/acquire  (admin key) -> {address, key}
      GET  /api/v1/code?account=&email=&key=&wait=N (alias key, server long poll)
      GET  /api/v1/messages?account=&email=&key=     (alias key, Graph-style items)
      GET  /api/v1/accounts                          (admin key, pool status)

    ``acquire`` marks the alias used server-side immediately; used aliases are
    deleted and refilled by the service ~10 minutes later, so addresses are
    single-use. Config: ``api_base`` + ``admin_key`` + ``accounts`` (master
    emails, one per line; passwords stay inside the mailcode-api service).
    """

    name = "fastmail_api"

    def __init__(self, entry: dict, conf: dict):
        self.conf = conf
        self.provider_ref = str(entry.get("provider_ref") or "")
        self.label = str(entry.get("label") or self.provider_ref or "Fastmail Pool")
        self.api_base = (
            str(entry.get("api_base") or entry.get("base_url") or FASTMAIL_API_DEFAULT_BASE)
            .strip()
            .rstrip("/")
            or FASTMAIL_API_DEFAULT_BASE
        )
        self.admin_key = self._resolve_admin_key(entry)
        self.accounts = parse_fastmail_accounts(
            str(entry.get("accounts") or entry.get("pool") or "")
        )
        try:
            self.capacity = max(
                0, min(1000, int(entry.get("capacity") or FASTMAIL_API_DEFAULT_CAPACITY))
            )
        except (TypeError, ValueError):
            self.capacity = FASTMAIL_API_DEFAULT_CAPACITY
        self.message_limit = max(1, int(entry.get("message_limit") or 10))
        self.session = _http_session()
        self._accounts_cache: tuple[float, list[dict[str, Any]]] | None = None
        self._alias_cache: dict[str, dict[str, str]] = {}

    @staticmethod
    def _normalize_admin_key(raw: Any) -> str:
        token = str(raw or "").strip()
        if not token:
            return ""
        if token in {
            "FASTMAIL_ADMIN_KEY",
            "${FASTMAIL_ADMIN_KEY}",
            "MAILCODE_ADMIN_KEY",
            "${MAILCODE_ADMIN_KEY}",
        }:
            return ""
        if token.startswith("<") and token.endswith(">"):
            return ""
        return token

    @classmethod
    def _resolve_admin_key(cls, entry: dict) -> str:
        env_name = str(entry.get("admin_key_env") or "").strip()
        candidates = [
            entry.get("admin_key"),
            entry.get("api_key"),
            entry.get("key"),
            entry.get("api_token"),
            os.environ.get(env_name) if env_name else "",
            os.environ.get("FASTMAIL_ADMIN_KEY"),
            os.environ.get("MAILCODE_ADMIN_KEY"),
        ]
        for raw in candidates:
            token = cls._normalize_admin_key(raw)
            if token:
                return token
        return ""

    def close(self) -> None:
        self.session.close()

    def _admin_headers(self) -> dict[str, str]:
        if not self.admin_key:
            raise FastmailApiError(
                "mailcode-api 管理密钥缺失：在 mail.providers[].admin_key "
                "或环境变量 FASTMAIL_ADMIN_KEY 填写"
            )
        return {
            "Accept": "application/json",
            "X-API-Key": self.admin_key,
            "User-Agent": self.conf["user_agent"],
        }

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        action: str,
        **kwargs: Any,
    ) -> Any:
        headers = dict(kwargs.pop("headers", {}) or {})
        for key, value in self._admin_headers().items():
            headers.setdefault(key, value)
        timeout = kwargs.pop("timeout", min(float(self.conf["request_timeout"]), 10.0))
        try:
            resp = self.session.request(
                method,
                f"{self.api_base}{path}",
                headers=headers,
                timeout=timeout,
                **kwargs,
            )
        except Exception as error:
            raise FastmailApiError(f"Fastmail {action} request failed: {error}") from error
        try:
            data = resp.json()
        except Exception:
            data = None
        if not (200 <= int(resp.status_code or 0) < 300):
            if isinstance(data, dict):
                detail = data.get("error") or data.get("message") or data
            else:
                detail = resp.text[:300]
            raise FastmailApiError(f"Fastmail {action} HTTP {resp.status_code}: {detail}")
        return data

    def fetch_accounts(self, *, force: bool = False) -> list[dict[str, Any]]:
        cached = self._accounts_cache
        if cached is not None and not force and time.monotonic() - cached[0] < 30.0:
            return list(cached[1])
        data = self._request_json("GET", "/api/v1/accounts", action="accounts")
        accounts = data.get("accounts") if isinstance(data, dict) else None
        rows = [row for row in accounts if isinstance(row, dict)] if isinstance(accounts, list) else []
        self._accounts_cache = (time.monotonic(), rows)
        return list(rows)

    def pool_summary(self, *, force: bool = False) -> dict[str, int]:
        """Return {available, total, accounts, error} with a short shared cache."""
        key = _fastmail_capacity_cache_key(self.api_base, self.admin_key)
        now = time.monotonic()
        with _FASTMAIL_CAPACITY_CACHE_LOCK:
            cached = _FASTMAIL_CAPACITY_CACHE.get(key)
            if cached is not None and not force and now - cached[0] < FASTMAIL_CAPACITY_CACHE_TTL:
                return dict(cached[1])
        summary = {"available": 0, "total": 0, "accounts": 0, "error": ""}
        try:
            rows = [row for row in self.fetch_accounts(force=force) if row.get("enabled", True)]
            summary["accounts"] = len(rows)
            summary["available"] = sum(int(row.get("availableCount") or 0) for row in rows)
            summary["total"] = sum(int(row.get("aliasCount") or 0) for row in rows)
        except Exception as error:
            summary["error"] = str(error)[:200]
        with _FASTMAIL_CAPACITY_CACHE_LOCK:
            _FASTMAIL_CAPACITY_CACHE[key] = (now, dict(summary))
        return dict(summary)

    def _candidate_accounts(self) -> tuple[list[str], bool]:
        """Master accounts for acquire, most-available first (ties rotate)."""
        try:
            rows = [row for row in self.fetch_accounts() if row.get("enabled", True)]
        except Exception:
            rows = []
        if rows:
            ordered = sorted(rows, key=lambda row: -int(row.get("availableCount") or 0))
            max_available = int(ordered[0].get("availableCount") or 0) if ordered else 0
            head = [
                index
                for index, row in enumerate(ordered)
                if int(row.get("availableCount") or 0) >= max_available > 0
            ]
            order: list[int] = list(range(len(ordered)))
            if len(head) > 1:
                with _FASTMAIL_ACQUIRE_ROTATION_LOCK:
                    global _FASTMAIL_ACQUIRE_ROTATION
                    offset = _FASTMAIL_ACQUIRE_ROTATION
                    _FASTMAIL_ACQUIRE_ROTATION += 1
                offset %= len(head)
                order = head[offset:] + head[:offset] + [
                    index for index in order if index not in set(head)
                ]
            emails = [
                str(ordered[index].get("email") or "").strip().lower()
                for index in order
                if str(ordered[index].get("email") or "").strip()
            ]
            usable = [
                email
                for index, email in zip(order, emails)
                if int(ordered[index].get("availableCount") or 0) > 0
            ]
            return usable, True
        return [account for account in self.accounts if account], False

    def _lookup_accounts(self) -> list[str]:
        emails: list[str] = []
        seen: set[str] = set()
        for email in self._candidate_accounts()[0] + list(self.accounts):
            if email and email not in seen:
                seen.add(email)
                emails.append(email)
        return emails

    def _acquire_alias(self, account: str) -> dict[str, str] | None:
        data = self._request_json(
            "POST",
            f"/api/v1/accounts/{quote(str(account), safe='')}/pool/acquire",
            action="acquire alias",
        )
        alias = data.get("alias") if isinstance(data, dict) else None
        if not isinstance(alias, dict):
            return None
        address = str(alias.get("address") or "").strip().lower()
        key = str(alias.get("key") or "").strip()
        if not address or not key:
            return None
        return {"address": address, "key": key}

    def find_alias(self, address: str) -> dict[str, str] | None:
        """Locate an alias on any master account and return its alias key."""
        target = str(address or "").strip().lower()
        if not target:
            return None
        cached = self._alias_cache.get(target)
        if cached is not None:
            return dict(cached)
        for account in self._lookup_accounts():
            try:
                data = self._request_json(
                    "GET",
                    f"/api/v1/accounts/{quote(str(account), safe='')}/aliases",
                    action="aliases",
                )
            except FastmailApiError:
                continue
            aliases = data.get("aliases") if isinstance(data, dict) else None
            if not isinstance(aliases, list):
                continue
            for item in aliases:
                if not isinstance(item, dict):
                    continue
                if str(item.get("address") or "").strip().lower() != target:
                    continue
                key = str(item.get("key") or "").strip()
                if not key:
                    continue
                found = {"address": target, "account": account, "key": key}
                self._alias_cache[target] = dict(found)
                return found
        return None

    def _state_entry(self, address: str) -> dict[str, Any]:
        target = str(address or "").strip().lower()
        if not target:
            return {}
        with _mailbox_state_lock:
            with _with_state_file_lock():
                store = _load_state_unlocked()
        entry = store.get(target)
        return entry if isinstance(entry, dict) else {}

    def _reserve_address(
        self,
        address: str,
        *,
        account: str,
        alias_key: str,
        allow_used: bool = False,
    ) -> None:
        target = str(address or "").strip().lower()
        if not target:
            raise RuntimeError("mailcode-api returned an empty alias address")
        with _mailbox_state_lock:
            with _with_state_file_lock():
                store = _load_state_unlocked()
                entry = store.get(target)
                if not (
                    _entry_available(entry)
                    or (
                        allow_used
                        and str((entry or {}).get("state") or "").lower() == "used"
                    )
                ):
                    state = str((entry or {}).get("state") or "unavailable")
                    raise RuntimeError(
                        f"[{self.label}] Fastmail mailbox unavailable: {target} ({state})"
                    )
                store[target] = {
                    "state": "in_use",
                    "reason": "",
                    "updated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S%z"),
                    "provider": self.name,
                    "provider_ref": self.provider_ref,
                    "label": self.label,
                    "api_base": self.api_base,
                    "account": str(account or ""),
                    "key": str(alias_key or ""),
                }
                _save_state_unlocked(store)

    def _mailbox_payload(
        self, address: str, account: str, alias_key: str
    ) -> dict[str, Any]:
        return {
            "provider": self.name,
            "provider_ref": self.provider_ref,
            "address": address,
            "login_address": address,
            "base_address": address,
            "label": self.label,
            "password": "",  # ChatGPT password is generated by the register flow
            "api_base": self.api_base,
            "account": str(account or ""),
            "alias_key": str(alias_key or ""),
        }

    def create_mailbox(
        self,
        username: str | None = None,
        *,
        allow_used: bool = False,
    ) -> dict[str, Any]:
        requested = str(username or "").strip().lower()
        if requested:
            found = self.find_alias(requested)
            if not found:
                raise RuntimeError(
                    f"[{self.label}] Fastmail 别名不在服务端池中（可能已被回收）: {requested}"
                )
            self._reserve_address(
                found["address"],
                account=found["account"],
                alias_key=found["key"],
                allow_used=allow_used,
            )
            return self._mailbox_payload(found["address"], found["account"], found["key"])

        candidates, remote = self._candidate_accounts()
        if remote and not candidates:
            summary = self.pool_summary()
            raise RuntimeError(
                f"[{self.label}] Fastmail pool exhausted "
                f"(accounts={summary.get('accounts')}, "
                f"available={summary.get('available')}/{summary.get('total')}). "
                f"请在 mailcode-api 面板执行 pool/refill 或增大 poolSize。"
            )
        last_error = ""
        for account in candidates:
            try:
                alias = self._acquire_alias(account)
            except FastmailApiError as error:
                last_error = str(error)
                continue
            if not alias:
                continue
            try:
                self._reserve_address(
                    alias["address"],
                    account=account,
                    alias_key=alias["key"],
                    allow_used=allow_used,
                )
            except RuntimeError as error:
                # The alias is already burned server-side (marked used on
                # acquire); the service recycles it later. Try the next one.
                last_error = str(error)
                continue
            return self._mailbox_payload(alias["address"], account, alias["key"])
        if remote:
            summary = self.pool_summary()
            raise RuntimeError(
                f"[{self.label}] Fastmail pool exhausted "
                f"(accounts={summary.get('accounts')}, "
                f"available={summary.get('available')}/{summary.get('total')}). "
                f"请在 mailcode-api 面板执行 pool/refill 或增大 poolSize。"
            )
        raise RuntimeError(
            last_error
            or f"[{self.label}] Fastmail mailcode-api acquire failed"
        )

    def _request_code(
        self,
        account: str,
        address: str,
        alias_key: str,
        *,
        wait: int,
    ) -> dict[str, Any]:
        api_wait = max(0, min(FASTMAIL_WAIT_REQUEST_MAX_SECONDS, int(wait)))
        http_timeout = max(float(self.conf["request_timeout"]), float(api_wait) + 15.0)
        try:
            resp = self.session.get(
                f"{self.api_base}/api/v1/code",
                params={
                    "account": account,
                    "email": address,
                    "key": alias_key,
                    "wait": api_wait,
                },
                headers={
                    "Accept": "application/json",
                    "User-Agent": self.conf["user_agent"],
                },
                timeout=http_timeout,
            )
        except Exception as error:
            raise FastmailApiError(f"Fastmail code API request failed: {error}") from error
        try:
            data = resp.json()
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}
        status = int(resp.status_code or 0)
        if status == 404:
            detail = data.get("error") or resp.text[:200]
            raise FastmailApiError(f"Fastmail API invalid email or key: {detail}")
        if status != 200:
            if status in ICLOUD_TRANSIENT_HTTP_STATUSES:
                raise FastmailApiError(f"Fastmail API transient HTTP {status}")
            detail = data.get("error") or resp.text[:200]
            raise FastmailApiError(f"Fastmail API HTTP {status}: {detail}")
        return data

    def _alias_credentials(self, mailbox: dict[str, Any]) -> tuple[str, str, str]:
        address = str(mailbox.get("address") or "").strip().lower()
        account = str(mailbox.get("account") or "").strip()
        alias_key = str(mailbox.get("alias_key") or mailbox.get("key") or "").strip()
        if address and (not account or not alias_key):
            entry = self._state_entry(address)
            account = account or str(entry.get("account") or "").strip()
            alias_key = alias_key or str(entry.get("key") or entry.get("alias_key") or "").strip()
        if address and (not account or not alias_key):
            found = self.find_alias(address)
            if found:
                account = account or found["account"]
                alias_key = alias_key or found["key"]
        if not address or not account or not alias_key:
            raise FastmailApiError(
                f"Fastmail mailbox missing account/alias_key: {address or '?'}"
            )
        return address, account, alias_key

    def wait_for_code(
        self,
        mailbox: dict[str, Any],
        stop_check=None,
    ) -> str | None:
        address, account, alias_key = self._alias_credentials(mailbox)
        mailbox["account"] = account
        mailbox["alias_key"] = alias_key
        seen_codes = mailbox.setdefault("_seen_otp_codes", [])
        if not isinstance(seen_codes, list):
            seen_codes = []
            mailbox["_seen_otp_codes"] = seen_codes

        mailbox.pop("_last_code_wait_error", None)
        mailbox["_code_wait_attempts"] = 0
        deadline = time.monotonic() + float(self.conf["wait_timeout"])
        attempt = 0
        while time.monotonic() < deadline:
            if callable(stop_check) and stop_check():
                logger.info(
                    "[%s] 已停止，中止等待验证码 %s", self.name, address
                )
                return None
            remaining = max(1, deadline - time.monotonic())
            chunk = int(
                min(
                    max(5, int(self.conf.get("wait_chunk") or 30)),
                    remaining,
                    FASTMAIL_WAIT_REQUEST_MAX_SECONDS,
                )
            )
            attempt += 1
            mailbox["_code_wait_attempts"] = attempt
            try:
                data = self._request_code(account, address, alias_key, wait=chunk)
            except FastmailApiError as error:
                err_text = str(error)
                mailbox["_last_code_wait_error"] = err_text[:300]
                hard = any(
                    marker in err_text.lower()
                    for marker in ("invalid email or key", "admin key", "401", "403")
                )
                logger.warning(
                    "[%s] 取码 #%d 失败 %s: %s",
                    self.name,
                    attempt,
                    address,
                    err_text[:200],
                )
                if hard and attempt >= 2:
                    raise
                for _ in range(max(1, int(max(0.2, self.conf["wait_interval"]) * 5))):
                    if callable(stop_check) and stop_check():
                        return None
                    time.sleep(0.2)
                continue

            code = str(data.get("code") or "").strip()
            mail = data.get("mail") if isinstance(data.get("mail"), dict) else {}
            subject = str(mail.get("subject") or "")
            received_at = _parse_received_at(
                mail.get("received_at") or mail.get("receivedAt")
            )
            if code:
                subject_lower = subject.lower()
                if not re.fullmatch(r"\d{6}", code):
                    rejection = "非 6 位候选码"
                elif any(
                    marker in subject_lower
                    for marker in ("new sign-in", "new login", "security alert")
                ):
                    rejection = "登录提醒邮件"
                elif received_at is not None and _message_before_code_boundary(
                    mailbox, {"received_at": received_at}
                ):
                    rejection = "旧验证码"
                elif code in seen_codes:
                    rejection = "已忽略候选码"
                else:
                    mailbox.pop("_last_code_wait_error", None)
                    print(
                        f"  [Fastmail] {address} 已收到验证码"
                        + (f" · {subject[:60]}" if subject else "")
                    )
                    return code
                if code not in seen_codes:
                    seen_codes.append(code)
                print(
                    f"  [Fastmail] {address} 已忽略{rejection}: {code}"
                    + (f" · {subject[:60]}" if subject else "")
                )
                # The service keeps returning the newest code-bearing mail, so
                # pace the polling while a stale candidate shadows the inbox.
                for _ in range(max(1, int(max(0.2, self.conf["wait_interval"]) * 5))):
                    if callable(stop_check) and stop_check():
                        return None
                    time.sleep(0.2)
            # No code yet — the call already waited server-side; poll again.
        return None

    def fetch_recent_messages(self, mailbox: dict[str, Any]) -> list[dict[str, Any]]:
        address, account, alias_key = self._alias_credentials(mailbox)
        try:
            resp = self.session.get(
                f"{self.api_base}/api/v1/messages",
                params={
                    "account": account,
                    "email": address,
                    "key": alias_key,
                    "amount": self.message_limit,
                },
                headers={
                    "Accept": "application/json",
                    "User-Agent": self.conf["user_agent"],
                },
                timeout=max(5.0, min(float(self.conf["request_timeout"]), 20.0)),
            )
        except Exception as error:
            raise FastmailApiError(f"Fastmail messages request failed: {error}") from error
        try:
            data = resp.json()
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}
        status = int(resp.status_code or 0)
        if status == 404:
            raise FastmailApiError(
                f"Fastmail API invalid email or key: {data.get('error') or resp.text[:200]}"
            )
        if status != 200:
            raise FastmailApiError(
                f"Fastmail messages HTTP {status}: {data.get('error') or resp.text[:200]}"
            )
        payload = data.get("data") if isinstance(data.get("data"), dict) else {}
        items = payload.get("items") if isinstance(payload.get("items"), list) else None
        if items is None and isinstance(data.get("items"), list):
            items = data.get("items")
        messages: list[dict[str, Any]] = []
        for item in items or []:
            if not isinstance(item, dict):
                continue
            sender_obj = item.get("from") if isinstance(item.get("from"), dict) else {}
            email_obj = (
                sender_obj.get("emailAddress")
                if isinstance(sender_obj.get("emailAddress"), dict)
                else {}
            )
            sender_address = str(email_obj.get("address") or "").strip()
            sender_name = str(email_obj.get("name") or "").strip()
            if sender_address and sender_name:
                sender = f"{sender_name} <{sender_address}>"
            else:
                sender = sender_address or sender_name
            messages.append(
                {
                    "provider": self.name,
                    "mailbox": address,
                    "message_id": str(item.get("id") or ""),
                    "subject": str(item.get("subject") or ""),
                    "sender": sender,
                    "recipients": [address],
                    "text_content": str(item.get("bodyPreview") or item.get("preview") or ""),
                    "html_content": "",
                    "received_at": _parse_received_at(
                        item.get("receivedDateTime") or item.get("received_at")
                    ),
                }
            )
        return messages


def _make_config(mail_config: dict) -> dict:
    return {
        "request_timeout": float(mail_config.get("request_timeout") or 30),
        "wait_timeout": float(mail_config.get("wait_timeout") or 90),
        "wait_interval": float(mail_config.get("wait_interval") or 3),
        "wait_chunk": float(mail_config.get("wait_chunk") or 30),
        "icloud_resync_interval": float(
            mail_config.get("icloud_resync_interval")
            or ICLOUD_RESYNC_INTERVAL_SECONDS
        ),
        "user_agent": str(
            mail_config.get("user_agent")
            or "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        ),
        "retry_reserved_email": str(mail_config.get("_retry_reserved_email") or "").strip().lower(),
    }


def _iter_provider_entries(
    mail_config: dict,
    *,
    provider_type: str | None = None,
    include_retired: bool = False,
) -> list[dict[str, Any]]:
    providers = (
        mail_config.get("providers")
        if isinstance(mail_config.get("providers"), list)
        else []
    )
    want = normalize_provider_type(str(provider_type or "").strip()) if provider_type else ""
    # short aliases from UI / CLI
    if want in {"outlook", "ms", "microsoft"}:
        want = "outlook_token"
    elif want in {"icloud", "apple", "hme", "hide_my_email"}:
        want = "icloud_api"
    elif want in {"fastmail", "mailcode"}:
        want = "fastmail_api"
    elif want in {"auto", "any", "all", ""}:
        want = ""

    entries: list[dict[str, Any]] = []
    for i, item in enumerate(providers):
        if not isinstance(item, dict):
            continue
        if not item.get("enable", True):
            continue
        if item.get("registration_retired") and not include_retired:
            continue
        ptype = normalize_provider_type(str(item.get("type") or ""))
        if ptype not in CANONICAL_PROVIDER_TYPES:
            continue
        if want and ptype != want:
            continue
        entries.append(
            dict(item, type=ptype, provider_ref=f"{ptype}#{i + 1}")
        )
    return sorted(entries, key=lambda entry: bool(entry.get("registration_retired")))


def _build_provider(entry: dict, conf: dict):
    ptype = normalize_provider_type(str(entry.get("type") or ""))
    if ptype == "icloud_api":
        return ICloudApiProvider(entry, conf)
    if ptype == "outlook_token":
        return OutlookTokenProvider(entry, conf)
    if ptype == "domain_api":
        return DomainApiProvider(entry, conf)
    if ptype == "maddy_webui":
        return MaddyWebuiProvider(entry, conf)
    if ptype == "fastmail_api":
        return FastmailApiProvider(entry, conf)
    raise RuntimeError(f"Unsupported mail provider type: {entry.get('type')}")


def _known_mailbox_bindings() -> dict[str, str]:
    """Collect addresses that already represent an account, including split slots."""
    try:
        from common.account_store import account_email_set

        known: dict[str, str] = {
            email: "registered_account" for email in account_email_set()
        }
    except Exception:
        known = {}

    def add_records(path: Path, *, nested_record: bool, reason: str) -> None:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return
        if not isinstance(payload, list):
            return
        for row in payload:
            source = row.get("record") if nested_record and isinstance(row, dict) else row
            if not isinstance(source, dict):
                continue
            email = str(source.get("email") or "").strip().lower()
            if email:
                known[email] = reason

    add_records(ACCOUNT_TRASH_FILE, nested_record=True, reason="known_deactivated")
    add_records(CDKS_FILE, nested_record=False, reason="cdk_bound")
    return known


def reconcile_registered_mailbox_states(
    mail_config: dict,
    *,
    provider_type: str | None = None,
    _known: dict[str, str] | None = None,
) -> int:
    """Quarantine primary and split addresses already bound to an account or CDK."""
    known = _known if isinstance(_known, dict) else _known_mailbox_bindings()
    if not known:
        return 0

    configured: set[str] = set()
    for entry in _iter_provider_entries(mail_config, provider_type=provider_type):
        ptype = normalize_provider_type(str(entry.get("type") or ""))
        lines = str(entry.get("mailboxes") or entry.get("pool") or "")
        if ptype == "icloud_api":
            pool = parse_icloud_credentials(lines)
        elif ptype in {"domain_api", "maddy_webui"}:
            pool = parse_domain_mailboxes(lines)
        else:
            pool = parse_outlook_credentials(lines)
        configured.update(
            str(item.get("email") or "").strip().lower()
            for item in pool
            if str(item.get("email") or "").strip()
        )
    targets = {
        email
        for email in known
        if email in configured
        or (
            is_split_mailbox_address(email)
            and base_mailbox_address(email) in configured
        )
    }
    if not targets:
        return 0

    with _mailbox_state_lock:
        with _with_state_file_lock():
            store = _load_state_unlocked()
            changed = 0
            for email in targets:
                entry = store.get(email)
                current = str((entry or {}).get("state") or "").strip().lower()
                if current in {
                    "used", "token_invalid", "in_use", "cooldown"
                }:
                    continue
                store[email] = {
                    "state": "used",
                    "reason": known[email],
                    "updated_at": datetime.now(BJ_TZ).strftime(
                        "%Y-%m-%d %H:%M:%S%z"
                    ),
                }
                changed += 1
            if changed:
                _save_state_unlocked(store)
            return changed



def count_pool_capacity(
    mail_config: dict,
    *,
    provider_type: str | None = None,
    fixed_email: str | None = None,
    fixed_alias_count: int | None = None,
) -> dict[str, Any]:
    """Return primary and split-alias registration slots per mailbox.

    ``total`` remains the physical mailbox count. ``available`` and
    ``total_slots`` describe registration slots and include split aliases. A
    registered ``fixed_email`` gets the requested number of fresh aliases;
    normal pool capacity keeps the single-alias default.
    """
    from common.mailbox_groups import assert_mailbox_in_scope

    fixed_static_types = assert_mailbox_in_scope(mail_config, str(fixed_email or ""), provider_type)
    entries = _iter_provider_entries(mail_config, provider_type=provider_type)
    if fixed_static_types:
        entries = [entry for entry in entries if entry["type"] in fixed_static_types]
    known = _known_mailbox_bindings()
    requested = str(fixed_email or "").strip().lower()
    retry_reserved_email = str(mail_config.get("_retry_reserved_email") or "").strip().lower()
    requested_base = base_mailbox_address(requested) if requested else ""
    requested_is_split = is_split_mailbox_address(requested) if requested else False
    requested_alias_count = max(
        1,
        int(fixed_alias_count or SPLIT_SLOTS_PER_MAILBOX),
    )
    # Writers replace the state JSON atomically. Capacity is a read-only
    # snapshot and must not queue behind dozens of registration/recovery
    # writers holding the global state lock. Existing account bindings are
    # overlaid below, so skipping the persistence reconciliation here cannot
    # make a registered address schedulable.
    store = _load_state(lock=False)
    deleted = {email for email, item in store.items() if isinstance(item, dict) and item.get("deleted")}
    pickup_health = pickup_health_snapshot()
    stats = {
        "total": 0,
        "total_slots": 0,
        "available": 0,
        "primary_available": 0,
        "used": 0,
        "failed": 0,
        "in_use": 0,
        "token_invalid": 0,
        "cooldown": 0,
        "split_total": 0,
        "split_available": 0,
        "split_slot_available": 0,
        "split_used": 0,
        "split_failed": 0,
        "split_in_use": 0,
        "split_token_invalid": 0,
        "split_cooldown": 0,
        "pickup_timeout": 0,
        "pickup_timeout_primary": 0,
        "pickup_timeout_alias": 0,
        "fixed_email_mode": "",
        "emails": [],
    }
    primary_emails: list[str] = []
    split_emails: list[str] = []
    if requested in deleted:
        return stats
    health_addresses_by_base: dict[str, set[str]] = {}
    for health_entry in pickup_health.values():
        if not isinstance(health_entry, dict):
            continue
        address = str(health_entry.get("email") or "").strip().lower()
        if address:
            health_addresses_by_base.setdefault(base_mailbox_address(address), set()).add(address)
    counted_pickup_slots: set[tuple[str, str, str]] = set()

    def slot_quarantined(address: str, provider: dict, credential: dict) -> bool:
        ptype = normalize_provider_type(str(provider.get("type") or ""))
        return ptype == "icloud_api" and pickup_health_quarantined(
            address, ptype, str(provider.get("provider_ref") or ""),
            snapshot=pickup_health, credential=str(credential.get("api_key") or ""),
        )

    def count_pickup_slot(address: str, provider: dict, credential: dict) -> None:
        if address in deleted:
            return
        ptype = normalize_provider_type(str(provider.get("type") or ""))
        key = (ptype, str(provider.get("provider_ref") or ""), address)
        if key in counted_pickup_slots or not slot_quarantined(address, provider, credential):
            return
        counted_pickup_slots.add(key)
        stats["pickup_timeout"] = int(stats["pickup_timeout"]) + 1
        part = "pickup_timeout_alias" if is_split_mailbox_address(address) else "pickup_timeout_primary"
        stats[part] = int(stats[part]) + 1
    bound_aliases: dict[str, set[str]] = {}
    for email in known:
        if email not in deleted and is_split_mailbox_address(email):
            bound_aliases.setdefault(base_mailbox_address(email), set()).add(email)
    for email, state_entry in store.items():
        if (
            is_split_mailbox_address(email)
            and isinstance(state_entry, dict)
            and not state_entry.get("deleted")
            and str(state_entry.get("state") or "").strip().lower() == "used"
        ):
            bound_aliases.setdefault(base_mailbox_address(email), set()).add(email)

    def retry_reserved(entry: dict[str, Any] | None, address: str) -> bool:
        return bool(
            requested
            and requested == retry_reserved_email
            and str(address or "").strip().lower() == requested
            and str((entry or {}).get("state") or "").strip().lower() == AUTO_RETRY_RESERVED_STATE
        )

    def state_category(entry: dict[str, Any] | None, address: str = "") -> str:
        state = str((entry or {}).get("state") or "").strip().lower()
        if state == AUTO_RETRY_RESERVED_STATE:
            return "available" if retry_reserved(entry, address) else "in_use"
        if state in {"cooldown", "in_use"} and _entry_available(entry):
            return "available"
        return state if state in UNAVAILABLE_STATES | {"in_use", "cooldown"} else "available"

    seen: set[str] = set()
    for entry in entries:
        ptype = normalize_provider_type(str(entry.get("type") or ""))
        lines = str(entry.get("mailboxes") or entry.get("pool") or "")
        if ptype == "icloud_api":
            pool = parse_icloud_credentials(lines)
        elif ptype in {"domain_api", "maddy_webui"}:
            blocked_domains = _maddy_blocked_domains(entry) if ptype == "maddy_webui" else set()
            if requested:
                requested_domain = requested.rsplit("@", 1)[1] if "@" in requested else ""
                configured_domains = {
                    str(value or "").strip().lower()
                    for value in (
                        entry.get("default_domain"),
                        entry.get("domain"),
                    )
                    if str(value or "").strip()
                }
                configured_domains -= blocked_domains
                extra_domains = entry.get("domains")
                if isinstance(extra_domains, list):
                    configured_domains.update(
                        str(value or "").strip().lower()
                        for value in extra_domains
                        if str(value or "").strip()
                    )
                elif isinstance(extra_domains, str):
                    configured_domains.update(
                        value.strip().lower()
                        for value in re.split(r"[,;\s]+", extra_domains)
                        if value.strip()
                    )
                configured_domains -= blocked_domains
                if requested_domain and requested_domain in blocked_domains:
                    continue
                if (
                    configured_domains
                    and requested_domain
                    and requested_domain not in configured_domains
                ):
                    continue
                stats["total"] = int(stats["total"]) + 1
                stats["total_slots"] = int(stats["total_slots"]) + 1
                stats["fixed_email_mode"] = (
                    "exact_alias" if requested_is_split else "exact_primary"
                )
                entry_state = store.get(requested) if isinstance(store.get(requested), dict) else None
                category = state_category(entry_state, requested)
                if category == "available":
                    stats["primary_available"] = int(stats["primary_available"]) + 1
                    primary_emails.append(requested)
                else:
                    stats[category] = int(stats.get(category) or 0) + 1
                continue
            try:
                dynamic_capacity = int(
                    entry.get("capacity")
                    or entry.get("auto_create_limit")
                    or (
                        MADDY_WEBUI_DEFAULT_CAPACITY
                        if ptype == "maddy_webui"
                        else DOMAIN_API_DEFAULT_CAPACITY
                    )
                )
            except (TypeError, ValueError):
                dynamic_capacity = (
                    MADDY_WEBUI_DEFAULT_CAPACITY
                    if ptype == "maddy_webui"
                    else DOMAIN_API_DEFAULT_CAPACITY
                )
            dynamic_capacity = max(0, min(500, dynamic_capacity))
            stats["total"] = int(stats["total"]) + dynamic_capacity
            stats["total_slots"] = int(stats["total_slots"]) + dynamic_capacity
            stats["primary_available"] = int(stats["primary_available"]) + dynamic_capacity
            continue
        elif ptype == "fastmail_api":
            cached_rows = parse_domain_mailboxes(lines)
            if requested:
                # Claim the requested address only when this pool really owns
                # it: a cached alias row or a fastmail state entry.
                entry_state = (
                    store.get(requested) if isinstance(store.get(requested), dict) else None
                )
                owns = any(
                    item["email"].strip().lower() == requested for item in cached_rows
                ) or (
                    isinstance(entry_state, dict)
                    and normalize_provider_type(str(entry_state.get("provider") or ""))
                    == "fastmail_api"
                )
                if not owns:
                    continue
                stats["total"] = int(stats["total"]) + 1
                stats["total_slots"] = int(stats["total_slots"]) + 1
                stats["fixed_email_mode"] = (
                    "exact_alias" if requested_is_split else "exact_primary"
                )
                category = state_category(entry_state, requested)
                if category == "available":
                    stats["primary_available"] = int(stats["primary_available"]) + 1
                    primary_emails.append(requested)
                else:
                    stats[category] = int(stats.get(category) or 0) + 1
                continue
            try:
                fallback_capacity = max(
                    0, min(1000, int(entry.get("capacity") or FASTMAIL_API_DEFAULT_CAPACITY))
                )
            except (TypeError, ValueError):
                fallback_capacity = FASTMAIL_API_DEFAULT_CAPACITY
            conf = _make_config(mail_config)
            conf["request_timeout"] = min(float(conf.get("request_timeout") or 30), 6.0)
            fastmail_provider = FastmailApiProvider(entry, conf)
            try:
                summary = fastmail_provider.pool_summary()
            finally:
                fastmail_provider.close()
            if summary.get("error"):
                available = fallback_capacity
                total = fallback_capacity
            else:
                available = max(0, int(summary.get("available") or 0))
                total = max(available, int(summary.get("total") or 0))
            stats["total"] = int(stats["total"]) + total
            stats["total_slots"] = int(stats["total_slots"]) + total
            stats["primary_available"] = int(stats["primary_available"]) + available
            continue
        else:
            pool = parse_outlook_credentials(lines)
        for item in pool:
            email = item["email"].strip().lower()
            if not email or email in seen:
                continue
            base = base_mailbox_address(email)
            if requested and base != requested_base:
                continue
            seen.add(email)
            stats["total"] = int(stats["total"]) + 1
            base_entry = store.get(email) if isinstance(store.get(email), dict) else None
            base_category = state_category(base_entry, email)
            if email in known and base_category == "available":
                base_category = "used"

            registered_primary = email in known or base_category == "used"
            fixed_base_alias_mode = bool(
                requested and not requested_is_split and registered_primary
            )
            if fixed_base_alias_mode:
                stats["fixed_email_mode"] = "alias_batch"
            elif requested_is_split:
                stats["fixed_email_mode"] = "exact_alias"
            elif requested:
                stats["fixed_email_mode"] = "exact_primary"

            # Health quarantine is per full address. It does not replace the
            # existing registration state or inherit from a primary to aliases.
            health_addresses = health_addresses_by_base.get(base, set())
            if requested_is_split:
                health_addresses = {requested}
            elif requested and not fixed_base_alias_mode:
                health_addresses = {email}
            elif fixed_base_alias_mode:
                health_addresses = {address for address in health_addresses if address != email}
            for health_address in health_addresses:
                count_pickup_slot(health_address, entry, item)

            include_primary = email not in deleted and (not requested or (
                not requested_is_split and not fixed_base_alias_mode
            ))
            if include_primary:
                stats["total_slots"] = int(stats["total_slots"]) + 1
                if base_category == "available" and (
                    retry_reserved(base_entry, email) or not slot_quarantined(email, entry, item)
                ):
                    stats["primary_available"] = int(stats["primary_available"]) + 1
                    primary_emails.append(email)
                elif base_category != "available":
                    stats[base_category] = int(stats.get(base_category) or 0) + 1

            if requested and not requested_is_split and not fixed_base_alias_mode:
                continue

            if requested_is_split:
                alias_candidates = [requested]
                logical_alias_total = 1
                already_bound: set[str] = set()
            else:
                already_bound = bound_aliases.get(base, set())
                if fixed_base_alias_mode:
                    # A custom fixed-mailbox batch requests fresh aliases, not
                    # a lifetime cap. Scan deterministic slots past historical
                    # registrations and unavailable reservations until the
                    # requested number of currently usable aliases is found.
                    alias_candidates = []
                    projected_available = 0
                    slot = 1
                    scan_limit = (
                        requested_alias_count
                        + len(already_bound)
                        + len(store)
                        + len(health_addresses_by_base.get(base, set()))
                        + 16
                    )
                    while projected_available < requested_alias_count and slot <= scan_limit:
                        alias = split_mailbox_address(base, slot)
                        slot += 1
                        if alias in already_bound or alias in deleted:
                            continue
                        alias_candidates.append(alias)
                        alias_entry = (
                            store.get(alias)
                            if isinstance(store.get(alias), dict)
                            else None
                        )
                        alias_category = state_category(alias_entry, alias)
                        if alias_entry is None and base_category in {
                            "failed", "token_invalid", "in_use", "cooldown"
                        }:
                            alias_category = base_category
                        if alias_category == "available" and not slot_quarantined(alias, entry, item):
                            projected_available += 1
                    logical_alias_total = len(already_bound) + len(alias_candidates)
                else:
                    visible_aliases = [alias for alias in split_mailbox_addresses(base) if alias not in deleted]
                    logical_alias_total = len(visible_aliases)
                    remaining_slots = max(
                        0,
                        logical_alias_total
                        - min(logical_alias_total, len(already_bound)),
                    )
                    alias_candidates = [
                        alias
                        for alias in visible_aliases
                        if alias not in already_bound
                    ][:remaining_slots]

            stats["total_slots"] = int(stats["total_slots"]) + logical_alias_total
            stats["split_total"] = int(stats["split_total"]) + logical_alias_total
            stats["split_used"] = int(stats["split_used"]) + min(
                logical_alias_total,
                len(already_bound),
            )

            for split_address in alias_candidates:
                split_entry = (
                    store.get(split_address)
                    if isinstance(store.get(split_address), dict)
                    else None
                )
                split_category = state_category(split_entry, split_address)
                if split_entry is None and base_category in {
                    "failed", "token_invalid", "in_use", "cooldown"
                }:
                    split_category = base_category
                if split_category == "available" and (
                    retry_reserved(split_entry, split_address)
                    or not slot_quarantined(split_address, entry, item)
                ):
                    stats["split_available"] = int(stats["split_available"]) + 1
                    split_emails.append(split_address)
                elif split_category == "used":
                    stats["split_used"] = int(stats["split_used"]) + 1
                elif split_category != "available":
                    key = f"split_{split_category}"
                    stats[key] = int(stats.get(key) or 0) + 1

    stats["available"] = (
        int(stats["primary_available"]) + int(stats["split_available"])
    )
    # Slot capacity is independent from the current mailbox credential health.
    # The scheduler continues to use split_available/available (usable now),
    # while the dashboard can show the configured slot capacity.
    stats["split_slot_available"] = max(
        0,
        int(stats["split_total"]) - int(stats["split_used"]),
    )
    # Keep each physical inbox together. For one inbox consume its usable
    # aliases first, then its primary address, before moving to the next inbox.
    # A global aliases-first list starved every primary until all unrelated
    # aliases had been exhausted.
    if requested:
        ordered_emails = [*split_emails, *primary_emails]
    else:
        aliases_by_base: dict[str, list[str]] = {}
        for alias in split_emails:
            aliases_by_base.setdefault(base_mailbox_address(alias), []).append(alias)
        primaries_by_base = {
            base_mailbox_address(email): email for email in primary_emails
        }
        ordered_bases: list[str] = []
        for address in [*primary_emails, *split_emails]:
            base = base_mailbox_address(address)
            if base not in ordered_bases:
                ordered_bases.append(base)
        ordered_emails = [
            address
            for base in ordered_bases
            for address in [
                *aliases_by_base.get(base, []),
                *([primaries_by_base[base]] if base in primaries_by_base else []),
            ]
        ]

    # One pickup credential can serve many logical registration addresses but
    # can safely wait for only one OTP transaction at a time. Advertise only
    # the next address for each physical inbox (alias first, then primary).
    # Dynamic mailbox providers contribute capacity without explicit rows, so
    # preserve their aggregate count while serializing only the concrete pool.
    static_available_before = len(split_emails) + len(primary_emails)
    dynamic_available = max(0, int(stats["available"]) - static_available_before)
    schedulable: list[str] = []
    scheduled_bases: set[str] = set()
    allow_reserved = requested if requested == retry_reserved_email else ""
    reserved_bases = _mailbox_live_reservation_bases(
        store,
        allow_reserved_address=allow_reserved,
    )
    for address in ordered_emails:
        base = base_mailbox_address(address)
        if base in scheduled_bases:
            continue
        if _mailbox_base_has_live_reservation(
            store,
            address,
            allow_reserved_address=allow_reserved,
            reserved_bases=reserved_bases,
        ):
            continue
        scheduled_bases.add(base)
        schedulable.append(address)

    static_primary_available = sum(
        1 for address in schedulable if not is_split_mailbox_address(address)
    )
    static_split_available = len(schedulable) - static_primary_available
    stats["primary_available"] = max(
        0,
        int(stats["primary_available"]) - len(primary_emails),
    ) + static_primary_available
    stats["split_available"] = max(
        0,
        int(stats["split_available"]) - len(split_emails),
    ) + static_split_available
    stats["available"] = dynamic_available + len(schedulable)
    stats["emails"] = schedulable
    return stats


def create_mailbox(
    mail_config: dict,
    username: str | None = None,
    *,
    provider_type: str | None = None,
    allow_used: bool = False,
    allow_quarantined_existing: bool = False,
) -> dict:
    """Allocate one mailbox from configured providers.

    provider_type:
      - None / "auto" → all enabled providers
      - "outlook" / "outlook_token"
      - "icloud" / "icloud_api"
      - "domain" / "domain_api"
      - "maddy" / "maddy_webui"
      - "fastmail" / "fastmail_api"
    """
    from common.mailbox_groups import assert_mailbox_in_scope

    fixed_static_types = assert_mailbox_in_scope(mail_config, str(username or ""), provider_type)
    entries = _iter_provider_entries(mail_config, provider_type=provider_type, include_retired=allow_used)
    if fixed_static_types:
        entries = [entry for entry in entries if entry["type"] in fixed_static_types]
    if not entries:
        want = str(provider_type or "auto").strip() or "auto"
        raise RuntimeError(
            f"No mail provider found for type={want!r}. "
            f"Enable outlook_token, icloud_api, domain_api, maddy_webui, "
            f"or fastmail_api under mail.providers"
        )

    conf = _make_config(mail_config)
    requested = str(username or "").strip().lower()
    if not requested:
        reconcile_registered_mailbox_states(
            mail_config,
            provider_type=provider_type,
        )
    last_error = ""

    # If a specific email is requested, isolate the provider that owns it.
    # An iCloud alias cannot be fulfilled by an unrelated Outlook credential;
    # preserving this boundary keeps the reported exhaustion reason accurate.
    ordered = list(entries)
    if requested:
        matched = []
        others = []
        for entry in entries:
            ptype = normalize_provider_type(str(entry.get("type") or ""))
            if ptype == "outlook_token":
                pool = parse_outlook_credentials(
                    str(entry.get("mailboxes") or entry.get("pool") or "")
                )
            elif ptype == "icloud_api":
                pool = parse_icloud_credentials(
                    str(entry.get("mailboxes") or entry.get("pool") or "")
                )
            else:
                pool = [{"email": requested}]
            if any(
                base_mailbox_address(item["email"].strip().lower())
                == base_mailbox_address(requested)
                for item in pool
            ):
                matched.append(entry)
            else:
                others.append(entry)
        ordered = matched if matched else others

    for entry in ordered:
        provider = _build_provider(entry, conf)
        try:
            if normalize_provider_type(str(entry.get("type") or "")) == "icloud_api":
                mailbox = provider.create_mailbox(
                    username,
                    allow_used=allow_used,
                    allow_quarantined_existing=allow_quarantined_existing,
                )
            else:
                mailbox = provider.create_mailbox(username, allow_used=allow_used)
            assert_mailbox_in_scope(
                mail_config, str(mailbox.get("address") or ""), str(mailbox.get("provider") or entry["type"]),
            )
            mark_mailbox_code_boundary(mailbox, grace_seconds=0)
            return mailbox
        except RuntimeError as error:
            last_error = str(error)
            continue
        finally:
            provider.close()
    raise RuntimeError(last_error or "All mail providers exhausted")


def wait_for_code(mail_config: dict, mailbox: dict, stop_check=None) -> str | None:
    entries = _iter_provider_entries(mail_config, provider_type=None)
    # Also include disabled providers so wait still works if mailbox was already created
    raw_providers = (
        mail_config.get("providers")
        if isinstance(mail_config.get("providers"), list)
        else []
    )
    for i, item in enumerate(raw_providers):
        if not isinstance(item, dict):
            continue
        ptype = normalize_provider_type(str(item.get("type") or ""))
        if ptype not in CANONICAL_PROVIDER_TYPES:
            continue
        ref = f"{ptype}#{i + 1}"
        if not any(e.get("provider_ref") == ref for e in entries):
            entries.append(dict(item, type=ptype, provider_ref=ref))

    provider_ref = str(mailbox.get("provider_ref") or "")
    provider_type = normalize_provider_type(str(mailbox.get("provider") or ""))

    entry = next(
        (item for item in entries if item.get("provider_ref") == provider_ref),
        None,
    )
    if entry is None and provider_type:
        entry = next(
            (
                item
                for item in entries
                if normalize_provider_type(str(item.get("type") or "")) == provider_type
            ),
            None,
        )
    if entry is None and entries:
        entry = entries[0]
    if entry is None:
        raise RuntimeError(
            f"No mail provider found (ref={provider_ref}, type={provider_type})"
        )

    conf = _make_config(mail_config)
    provider = _build_provider(entry, conf)
    try:
        return provider.wait_for_code(mailbox, stop_check=stop_check)
    finally:
        provider.close()


def _is_transient_registration_error(reason: str) -> bool:
    text = str(reason or "").lower()
    # The profile can already exist while the short-lived password-add
    # authorization state expires. A fresh registrar can sign in to that
    # passwordless account and resume the password transaction.
    if "password_add_http_409" in text and "invalid_state" in text:
        return True
    retryable_markers = (
        "err_connection_reset",
        "err_connection_closed",
        "err_timed_out",
        "operation timed out",
        "curl: (28)",
        "net::",
        "page.goto",
        "cf 验证超时",
        "cloudflare",
        "navigation timeout",
        "timeout",
        "socket hang up",
        "connection reset",
        "connection closed",
        "connection refused",
        "max retries",
        "failed to establish",
        "httpconnectionpool",
        "newconnectionerror",
        "api 不可用",
        "api 不可达",
        "未启动",
        "create browser",
        "open browser",
        "registration_disallowed",
        "验证码获取超时",
        "创建账号失败",
        "浏览器进程已断开",
        "create browser failed",
        "open browser failed",
        "aadsts70000",
        "scopes requested are unauthorized",
        "cancelled",
        "stop requested",
        "icloud api request failed",
        "icloud sync_error",
        "fastmail api transient http",
        "fastmail code api request failed",
        "curl: (35)",
        "tls connect error",
        "proxyerror",
        "pool exhausted",  # previous task left in_use — free and retry
        "in_use=",
        "email_submit_stuck",
        "stuck_on_login",
        "stuck_on_password",
        "passwordless_switch_failed",
        "stuck_on_verification",
        "onboarding_failed",
        "async_generator",
        "not iterable",
        "goto_failed",
        "cf_blocked",
        "no_email_input",
        "no_session_cookie",
        "no_access_token",
        "stale_signup_otp_session",
        # An expired authorization step is a registration-session failure,
        # not evidence that the mailbox or its credentials are unusable.
        "invalid_auth_step",
        "auth_undefined",
        "auth_unknown",
        "auth_oauthcallback",
        "chatgpt_home_http_403",
    )
    hard_markers = (
        "token_invalid",
        "outlooktoken pool is empty",
        "icloud pool is empty",
        "all emails used/failed",
        "token_invalidated",
        "account_deactivated",
        "access_token missing",
        "missing access_token",
        "api key 不正确",
        "invalid key",
    )
    if any(marker in text for marker in hard_markers):
        return False
    return any(marker in text for marker in retryable_markers)


def mark_mailbox_result(
    mailbox: dict,
    *,
    success: bool,
    error: Exception | str | None = None,
) -> None:
    provider = normalize_provider_type(str(mailbox.get("provider") or ""))
    if provider not in CANONICAL_PROVIDER_TYPES:
        return
    address = str(mailbox.get("address") or "").strip()
    if not address:
        return
    if success:
        _set_state(address, "used")
        return
    reason = str(error or "").strip()
    reason_l = reason.lower()
    if mailbox.get("_registration_session_established") or mailbox.get("_registration_remote_created"):
        # An established account can still need a second OTP for password/MFA.
        # That later timeout does not undo registration or prove the inbox bad.
        _set_state(address, "used", f"post_registration_security_pending: {reason}"[:300])
        print(f"  [mail] account established, security pending: {address}")
        return
    # A cancelled pre-registration reservation can be released. Server-created
    # identities above must retain their account and mailbox checkpoint.
    if reason_l in {"cancelled", "stop requested", "cancellederror"} or "stop requested" in reason_l:
        _release_state(address, any_state=True)
        print(f"  [mail] released (cancelled): {address}")
        return
    if provider == "icloud_api" and "pickup_service_unavailable" in reason_l:
        # The supplier did not answer any poll.  This says nothing about the
        # mailbox or its OTP delivery, so do not mark it invalid or count a
        # real code timeout.  Keep it out of new signups until reviewed.
        _set_state(
            address, "pickup_pending",
            "pickup_service_unavailable: 取件服务无响应；未确认邮箱失效或验证码超时",
        )
        return
    if provider == "icloud_api" and ("pickup_rate_limited" in reason_l or (is_mailbox_code_timeout(reason) and any(
        f"http {status}" in reason_l for status in (408, 425, 429, 500, 502, 503, 504)
    ))):
        _set_state(address, "pickup_pending", f"pickup_service_retry_pending: {reason}"[:300])
        return
    if is_mailbox_code_timeout(reason):
        _set_state(address, "pickup_pending" if provider == "icloud_api" else "failed", "等待邮箱验证码超时，暂停分配并保留待复查；尚不能确认邮箱失效")
        try:
            pickup_health_record_code_timeout(address, provider, str(mailbox.get("provider_ref") or ""),
                str(mailbox.get("api_key") or mailbox.get("refresh_token") or mailbox.get("key") or ""), reason)
        except (OSError, ValueError):
            logger.error("[mail] 接码超时记录保存异常；该邮箱已标记失败并停止分配")
        return
    if any(marker in reason_l for marker in (
        "password_reset_required",
        "existing_account_mfa_credentials_missing",
        "registration_existing_account_mfa_required",
        "username_already_exists",
    )):
        # This address belongs to an existing account. Keep it out of future
        # registration batches instead of attempting another password flow.
        _set_state(address, "used", reason[:300])
        print(f"  [mail] marked used (existing account): {address}")
        return
    if isinstance(error, PickupRecipientMetadataError) or "pickup_recipient_metadata_required" in reason_l:
        _set_state(address, "pickup_pending", reason[:300])
        return
    if "rate_limit_exceeded" in reason_l:
        _set_state(address, "cooldown", reason[:300])
        print(f"  [mail] cooldown (rate limit): {address}")
        return
    try:
        from proxy_util import is_proxy_transport_error

        proxy_transport_error = is_proxy_transport_error(reason)
    except Exception:
        proxy_transport_error = False
    if proxy_transport_error:
        _release_state(address, any_state=True)
        print(f"  [mail] released (proxy transport): {address}")
        return
    if provider == "fastmail_api" and "验证码超时" in reason_l:
        # The mailcode-api service recycles the alias on its own; just clear
        # the local reservation so the row does not linger as failed.
        _release_state(address, any_state=True)
        print(f"  [mail] released (fastmail alias recycled): {address}")
        return
    if (
        provider == "icloud_api"
        and "验证码超时" in reason_l
        and int(mailbox.get("_icloud_messages_cache_reads") or 0) > 0
    ):
        _set_state(address, "failed", reason[:300])
        print(f"  [mail] quarantined (no fresh OTP): {address}")
        return
    if "account_deactivated" in reason_l:
        _set_state(address, "used", reason[:300])
        print(f"  [mail] quarantined (account deactivated): {address}")
        return
    if _is_transient_registration_error(reason):
        _release_state(address, any_state=True)
        print(f"  [mail] released (transient): {address}")
    elif (
        isinstance(error, (OutlookTokenError, ICloudApiError, DomainApiError, MaddyWebuiError, FastmailApiError))
        or "OutlookToken refresh" in reason
        or "iCloud API error" in reason
        or "Maddy WebUI" in reason
        or "Fastmail API" in reason
        or "mailcode-api" in reason
        or "invalid email or key" in reason_l
        or "admin key" in reason_l
        or "api key" in reason.lower()
        or (
            "access_token" in reason.lower()
            and "missing" in reason.lower()
        )
    ):
        _set_state(address, "token_invalid", reason[:300])
    else:
        _set_state(address, "failed", reason[:300])


def release_mailbox(mailbox: dict) -> None:
    provider = normalize_provider_type(str(mailbox.get("provider") or ""))
    if provider not in CANONICAL_PROVIDER_TYPES:
        return
    _release_state(str(mailbox.get("address") or ""))


def release_all_in_use(*, include_failed: bool = True) -> int:
    """Release all in_use (and optionally failed) mailboxes. Used on job stop."""
    with _mailbox_state_lock:
        with _with_state_file_lock():
            store = _load_state_unlocked()
            reset = 0
            for email, entry in list(store.items()):
                if not isinstance(entry, dict):
                    continue
                if entry.get("deleted"):
                    continue
                st = str(entry.get("state") or "")
                if st == "in_use" or (include_failed and st == "failed"):
                    store.pop(email, None)
                    reset += 1
            if reset:
                _save_state_unlocked(store)
            return reset


def release_failed_mailboxes(*, include_stale_in_use: bool = True) -> int:
    """Release failed mailboxes and abandoned reservations under one lock.

    Active ``in_use`` reservations are intentionally left alone. A running
    registration owns those addresses until its worker finalizer releases
    them; only stale reservations are eligible for recovery here.
    """
    with _mailbox_state_lock:
        with _with_state_file_lock():
            store = _load_state_unlocked()
            reset = 0
            for email, entry in list(store.items()):
                if not isinstance(entry, dict):
                    continue
                if entry.get("deleted"):
                    continue
                state = str(entry.get("state") or "").strip().lower()
                if state == "failed" or (
                    include_stale_in_use
                    and state == "in_use"
                    and _entry_available(entry)
                ):
                    store.pop(email, None)
                    reset += 1
            if reset:
                _save_state_unlocked(store)
            return reset


def update_mailbox_states(
    emails: list[str] | tuple[str, ...] | set[str],
    *,
    action: str,
    states: list[str] | tuple[str, ...] | set[str] | None = None,
) -> int:
    """Release or assign mailbox states under the shared state-file lock."""
    wanted = {str(email or "").strip().lower() for email in emails if str(email or "").strip()}
    allowed_states = {
        str(state or "").strip().lower()
        for state in (states or [])
        if str(state or "").strip()
    }
    command = str(action or "release").strip().lower()
    with _mailbox_state_lock:
        with _with_state_file_lock():
            store = _load_state_unlocked()
            changed = 0
            if command == "release":
                for email, entry in list(store.items()):
                    if isinstance(entry, dict) and entry.get("deleted"):
                        continue
                    state = str((entry or {}).get("state") or "") if isinstance(entry, dict) else ""
                    if (not wanted or email.lower() in wanted) and (
                        not allowed_states or state.lower() in allowed_states
                    ):
                        store.pop(email, None)
                        changed += 1
            elif command in {"failed", "cooldown", "used", "token_invalid"}:
                for email in wanted:
                    previous = store.get(email) if isinstance(store.get(email), dict) else {}
                    if str(previous.get("state") or "") != command:
                        metadata = {
                            key: value
                            for key, value in previous.items()
                            if key not in {"state", "reason", "updated_at"}
                        }
                        store[email] = {
                            **metadata,
                            "state": command,
                            "reason": "panel operation",
                            "updated_at": datetime.now(BJ_TZ).strftime("%Y-%m-%d %H:%M:%S%z"),
                        }
                        changed += 1
            else:
                raise ValueError(f"unsupported mailbox state action: {action}")
            if changed:
                _save_state_unlocked(store)
            return changed


def release_stale_in_use() -> int:
    """Release abandoned reservations without touching active registrations."""
    with _mailbox_state_lock:
        with _with_state_file_lock():
            store = _load_state_unlocked()
            stale = [
                email
                for email, entry in store.items()
                if isinstance(entry, dict)
                and str(entry.get("state") or "") == "in_use"
                and _entry_available(entry)
            ]
            for email in stale:
                store.pop(email, None)
            if stale:
                _save_state_unlocked(store)
            return len(stale)
