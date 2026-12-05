# -*- coding: utf-8 -*-
"""Proxy helpers."""

from __future__ import annotations

import re
import secrets
import threading
from pathlib import Path
from typing import Any, Iterable

from common.native_proxy_pool import parse_proxy_pool


_proxy_rotation_lock = threading.Lock()
_proxy_rotation_cursor = 0
_proxy_session_counter = secrets.randbelow(100_000_000)
_STICKY_SESSION_RE = re.compile(
    r"(?i)(?P<prefix>(?:^|[-_])(?:lsid|session|sessid|sid)[-_])"
    r"(?P<token>[A-Za-z0-9]+)"
)
_pool_cache_lock = threading.Lock()
_pool_cache: dict[tuple[str, str], tuple[tuple[int, int, int, int], tuple[str, ...]]] = {}


class _NormalizedProxyPool(list[str]):
    """A private marker: values are already normalized and deduplicated."""


def _pool_signature(path: Path) -> tuple[int, int, int, int]:
    stat = path.stat()
    return (stat.st_mtime_ns, stat.st_size, stat.st_ctime_ns, stat.st_ino)


def _parse_proxy_pool_python(raw: bytes, country: str) -> list[str]:
    if country:
        from common.country_identity import country_code_from_proxy

    proxies: list[str] = []
    seen: set[str] = set()
    for line in raw.decode("utf-8", errors="replace").splitlines():
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        proxy = normalize_proxy_url(value)
        if proxy and proxy not in seen:
            seen.add(proxy)
            if not country or country_code_from_proxy(proxy) == country:
                proxies.append(proxy)
    return proxies


def _load_proxy_pool_cached(path: Path, country: str = "") -> _NormalizedProxyPool:
    key = (str(path.resolve()), country)
    with _pool_cache_lock:
        try:
            signature = _pool_signature(path)
            cached = _pool_cache.get(key)
            if cached is not None and cached[0] == signature:
                return _NormalizedProxyPool(cached[1])
            raw = path.read_bytes()
            after = _pool_signature(path)
        except Exception as exc:
            print(f"  [proxy] pool file unavailable: {path} ({exc})")
            return _NormalizedProxyPool()
        values = parse_proxy_pool(raw, country)
        if values is None:
            values = _parse_proxy_pool_python(raw, country)
        # An atomic replacement while reading must not populate a stale cache.
        if signature == after:
            _pool_cache[key] = (after, tuple(values))
            while len(_pool_cache) > 12:
                _pool_cache.pop(next(iter(_pool_cache)))
        return _NormalizedProxyPool(values)


def normalize_proxy_url(url: str | None) -> str:
    url = (url or "").strip().strip("\ufeff").strip(",;")
    if not url:
        return ""
    if "://" not in url:
        if "##" in url:
            bits = [x.strip() for x in url.split("##")]
            if len(bits) >= 3 and ":" in bits[0]:
                host, port = bits[0].rsplit(":", 1)
                username, password = bits[1], bits[2]
                url = f"http://{username}:{password}@{host}:{port}"
        elif "@" in url:
            left, right = url.split("@", 1)
            if ":" in left and ":" in right:
                host, port = left.rsplit(":", 1)
                username, password = right.split(":", 1)
                if port.isdigit():
                    url = f"http://{username}:{password}@{host}:{port}"
            if "://" not in url:
                url = "http://" + url
        else:
            parts = url.split(":")
            if len(parts) == 4 and parts[1].isdigit():
                host, port, username, password = parts
                url = f"http://{username}:{password}@{host}:{port}"
            elif len(parts) == 4 and parts[3].isdigit():
                username, password, host, port = parts
                url = f"http://{username}:{password}@{host}:{port}"
            else:
                url = "http://" + url
    if re.match(r"^socks://", url, re.IGNORECASE):
        url = "socks5h" + url[5:]
    elif re.match(r"^socks4a?://", url, re.IGNORECASE):
        url = re.sub(r"^socks4a?://", "socks4://", url, count=1, flags=re.IGNORECASE)
    return url


def load_proxy_pool(proxy_cfg: dict[str, Any]) -> list[str]:
    pool_file = str(proxy_cfg.get("pool_file") or "").strip()
    if not pool_file:
        return []
    path = Path(pool_file).expanduser()
    return _load_proxy_pool_cached(path)


def resolve_proxy_pool(proxy_cfg: dict[str, Any]) -> list[str]:
    """Resolve the configured outbound mode into the proxies tasks may use."""
    if not isinstance(proxy_cfg, dict) or not proxy_cfg.get("enabled"):
        return []
    fallback = normalize_proxy_url(str(proxy_cfg.get("url") or ""))
    mode = str(proxy_cfg.get("mode") or "single_proxy").strip().lower()
    if mode == "country_pool":
        from common.country_identity import normalize_country_code
        from common.registration_proxy_pool import proxies_for_country

        country = normalize_country_code(proxy_cfg.get("selected_country"))
        if not country:
            return []
        # The panel stores all groups in its imported pool file.  Older
        # installations may still use the separate registration country file.
        pool_file = str(proxy_cfg.get("pool_file") or "").strip()
        proxies = _load_proxy_pool_cached(Path(pool_file).expanduser(), country) if pool_file else []
        return proxies or proxies_for_country(country)
    if mode != "pool":
        return [fallback] if fallback else []
    proxies = load_proxy_pool(proxy_cfg)
    return proxies or ([fallback] if fallback else [])


def _next_session_token(previous: str) -> str:
    """Return a same-shape sticky-session token without exposing credentials."""
    global _proxy_session_counter
    with _proxy_rotation_lock:
        _proxy_session_counter = (_proxy_session_counter + 1) % 100_000_000
        number = _proxy_session_counter
    width = max(1, len(previous))
    if previous.isdigit():
        value = f"{number % (10 ** width):0{width}d}"
    else:
        value = f"{number:x}"[-width:].rjust(width, "0")
    if value.lower() == previous.lower():
        return _next_session_token(previous)
    return value


def rotate_proxy_node(proxy: str) -> str:
    """Create a fresh sticky session while keeping gateway/country credentials.

    Providers commonly expose many exits behind one gateway and pin an exit by
    a username segment such as ``-Lsid-12345678-``.  Replacing only that token
    gives the next task a new node without changing IP halfway through a task.
    Static proxies without a recognized session marker are returned unchanged.
    """
    value = normalize_proxy_url(proxy)
    if not value or "://" not in value:
        return value
    scheme, remainder = value.split("://", 1)
    if "@" not in remainder:
        return value
    auth, gateway = remainder.rsplit("@", 1)
    username, separator, password = auth.partition(":")
    matches = list(_STICKY_SESSION_RE.finditer(username))
    if not matches:
        return value
    match = matches[-1]
    token = _next_session_token(match.group("token"))
    rotated_user = username[: match.start("token")] + token + username[match.end("token") :]
    rotated_auth = rotated_user + (separator + password if separator else "")
    return f"{scheme}://{rotated_auth}@{gateway}"


def rotate_proxy_candidates(
    proxies: Iterable[str], *, count: int = 1, advance: int | None = None
) -> list[str]:
    """Allocate candidates while advancing only for actual scheduled work.

    ``count`` may include spare nodes for connection retries. ``advance`` is
    the number of new tasks consuming first-choice slots, so retry headroom
    does not accidentally skip or repeat nodes between registration batches.
    """
    global _proxy_rotation_cursor
    if isinstance(proxies, _NormalizedProxyPool):
        base = proxies
    else:
        base = []
        seen_base: set[str] = set()
        for raw in proxies or []:
            value = normalize_proxy_url(str(raw or ""))
            if value and value not in seen_base:
                seen_base.add(value)
                base.append(value)
    if not base:
        return []
    wanted = max(1, int(count or 1))
    consumed = wanted if advance is None else max(0, int(advance))
    with _proxy_rotation_lock:
        start = _proxy_rotation_cursor % len(base)
        _proxy_rotation_cursor = (_proxy_rotation_cursor + consumed) % len(base)
    values: list[str] = []
    seen: set[str] = set()
    for offset in range(wanted):
        candidate = rotate_proxy_node(base[(start + offset) % len(base)])
        if candidate and candidate not in seen:
            seen.add(candidate)
            values.append(candidate)
    return values


def resolve_rotating_proxy_pool(
    proxy_cfg: dict[str, Any], *, count: int = 1, advance: int | None = None
) -> list[str]:
    """Resolve the configured pool and allocate round-robin nodes for work."""
    return rotate_proxy_candidates(resolve_proxy_pool(proxy_cfg), count=count, advance=advance)


def next_proxy(proxy_cfg: dict[str, Any]) -> str:
    """Allocate one proxy node for one complete network operation."""
    values = resolve_rotating_proxy_pool(proxy_cfg, count=1)
    return values[0] if values else ""


def proxy_brief(proxy: str) -> str:
    value = str(proxy or "").strip()
    if not value:
        return "none"
    without_scheme = value.split("://", 1)[-1]
    if "@" in without_scheme:
        auth, host = without_scheme.rsplit("@", 1)
        username = auth.split(":", 1)[0] if auth else ""
        session = list(_STICKY_SESSION_RE.finditer(username))
        node = f" node=…{session[-1].group('token')[-4:]}" if session else ""
        if len(username) > 22:
            username = f"{username[:14]}...{username[-6:]}"
        return f"{host} user={username}{node}"
    return without_scheme


def is_proxy_transport_error(error: BaseException | str | None) -> bool:
    """Identify failures where retrying through another proxy is useful."""
    message = str(error or "").lower()
    if not message:
        return False
    exact_markers = (
        "curl: (28)",
        "curl: (35)",
        "curl: (97)",
        "cannot complete socks5 connection",
        "tls connect error",
        "curl: (56) connection closed abruptly",
        "curl: (56) connect tunnel failed",
        "curl: (7)",
        "wrong_version_number",
        "err_no_supported_proxies",
        "could not resolve proxy",
        "proxy connect",
        "proxyerror",
        "response 407",
        "chatgpt_home_http_403",
        "chatgpt_authorize_http_403",
        "platform_authorize_http_403",
        "auth_step_http_403",
        "password_add_chatgpt_home_http_403",
        "cf_blocked",
        "rate_limit_exceeded",
    )
    if any(marker in message for marker in exact_markers):
        return True
    return any(
        marker in message
        for marker in (
            "curl: (56) recv failure",
            "connection reset by peer",
            "connection closed abruptly",
            "broken pipe",
        )
    ) and ("proxy" in message or "curl" in message)
