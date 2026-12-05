from __future__ import annotations

import base64
import asyncio
import contextvars
import hashlib
import hmac
import json
import math
import os
import random
import re
import secrets
import string
import threading
import time
import uuid
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone
from functools import wraps
from typing import Any, Callable
from urllib.parse import parse_qs, urlencode, urlparse
from zoneinfo import ZoneInfo

from curl_cffi import requests
from common.registration_economy import (
    proxy_retry_budget,
    registration_requires_manual_review,
    retryable_registration_failure,
)
from common.registration_concurrency import DISPATCH_CONTROLLER, failure_kind
from common.registration_traffic import TRAFFIC_SINK, RegistrationMetrics, instrument_proxy_session

from common.account_health import probe_registered_session
from common.account_activity import account_operation
from common.account_store import (
    ACCOUNTS_FILE,
    find_account_record,
    is_registration_incomplete,
    upsert_account_record,
)
from common.country_identity import COUNTRY_IDENTITIES, country_code_from_proxy, country_identity
from common.proxy_clearance import clearance_error, headers_with_clearance, refresh_clearance
from common.proxy_observation import (
    exit_observation_fields,
    format_exit_observation,
    observe_session_exit,
)
from common.session_export import build_account_record, parse_jwt_payload
from common.registration_trace import RegistrationTrace
from common.registration_profile import normalize_registration_profile
from common.totp import totp_code
from register.sessions import JobCancelled
from mail import create_mailbox as allocate_mailbox
from mail import (
    PICKUP_DIAGNOSTIC_SINK,
    mailbox_code_transaction,
    mark_mailbox_code_boundary,
    mark_mailbox_result,
    release_mailbox,
    update_mailbox_states,
    wait_for_code as read_mail_code,
)
from mail.parsing import (
    CANONICAL_PROVIDER_TYPES,
    base_mailbox_address,
    normalize_provider_type,
    parse_domain_mailboxes,
    parse_icloud_credentials,
    parse_outlook_credentials,
)
from proxy_util import (
    is_proxy_transport_error,
    normalize_proxy_url,
    proxy_brief,
    resolve_proxy_pool,
    resolve_rotating_proxy_pool,
)
from register.protocol_pkce import generate_pkce as _generate_pkce
from register.protocol_sentinel import (
    build_sentinel_token as _build_sentinel_token_tuple,
    build_sentinel_with_so_token,
)
from register.protocol_runtime import (
    ProtocolRuntimeSettings,
    activate_runtime,
    current_runtime_settings,
)
from register.scheduling import (
    ProxyConcurrencyLimiter,
    build_registration_waves,
    run_registration_thread,
)
from register.util import _append_account

config = {
    "mail": {
        "request_timeout": 30,
        "wait_timeout": 90,
        "wait_interval": 2,
        "api_use_register_proxy": True,
        "providers": [],
    },
    "proxy": "",
    "total": 10,
    "threads": 3,
    "proxy_config": {},
}

_TASK_EVENT: contextvars.ContextVar[Callable[..., Any] | None] = contextvars.ContextVar(
    "protocol_task_event", default=None
)
_STOP_CHECK: contextvars.ContextVar[Callable[[], bool]] = contextvars.ContextVar(
    "protocol_stop_check", default=lambda: False
)
_FIXED_EMAIL: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "protocol_fixed_email", default=None
)
_ALLOW_PLANNED_EMAIL_FALLBACK: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "protocol_allow_planned_email_fallback", default=False
)
_WAIT_FOR_MAILBOX_SUPPLY: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "protocol_wait_for_mailbox_supply", default=False
)
_PLANNED_MAILBOX_LOCK = threading.Lock()
_PLANNED_MAILBOXES: set[str] = set()
_PROVIDER_TYPE: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "protocol_provider_type", default=None
)
_MAIL_CONFIG: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "protocol_mail_config", default=None
)
_PROXY_CONFIG: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "protocol_proxy_config", default=None
)
_SMS_CONFIG: contextvars.ContextVar[dict[str, Any] | None] = contextvars.ContextVar(
    "protocol_sms_config", default=None
)
_SMS_RENT_GUARD: contextvars.ContextVar[Callable[[dict[str, Any]], bool] | None] = (
    contextvars.ContextVar("protocol_sms_rent_guard", default=None)
)
_SMS_ACTIVATION_EVENT: contextvars.ContextVar[
    Callable[[dict[str, Any]], Any] | None
] = contextvars.ContextVar("protocol_sms_activation_event", default=None)
_REGISTRATION_TRACE: contextvars.ContextVar[RegistrationTrace | None] = contextvars.ContextVar(
    "protocol_registration_trace", default=None
)
_SILENT_LOG: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "protocol_silent_log", default=False
)

auth_base = "https://auth.openai.com"
chatgpt_base = "https://chatgpt.com"
platform_base = "https://platform.openai.com"
platform_oauth_client_id = "app_2SKx67EdpoN0G6j64rFvigXD"
chatgpt_oauth_client_id = "app_X8zY6vW2pQ9tR3dE7nK1jL5gH"
platform_oauth_redirect_uri = f"{platform_base}/auth/callback"
platform_oauth_audience = "https://api.openai.com/v1"
platform_auth0_client = "eyJuYW1lIjoiYXV0aDAtc3BhLWpzIiwidmVyc2lvbiI6IjEuMjEuMCJ9"
REGISTER_BROWSER_PROFILES: tuple[dict[str, str], ...] = (
    {
        "impersonate": "firefox147",
        "major": "147",
        "full_version": "147.0",
        "weight": "5",
    },
    {
        "impersonate": "firefox144",
        "major": "144",
        "full_version": "144.0",
        "weight": "4",
    },
    {
        "impersonate": "firefox135",
        "major": "135",
        "full_version": "135.0",
        "weight": "3",
    },
    {
        "impersonate": "firefox133",
        "major": "133",
        "full_version": "133.0",
        "weight": "1",
    },
)
_SUPPORTED_CURL_BROWSER_TYPES: frozenset[str] = frozenset()


def _validate_browser_profiles(
    profiles: tuple[dict[str, str], ...] = REGISTER_BROWSER_PROFILES,
) -> None:
    """Fail early when curl_cffi cannot impersonate a configured profile."""
    global _SUPPORTED_CURL_BROWSER_TYPES
    try:
        from curl_cffi.requests.impersonate import BrowserType
    except Exception as exc:  # pragma: no cover - environment-specific import failure
        raise RuntimeError("curl_cffi impersonation profiles are unavailable") from exc
    supported = {str(item.value) for item in BrowserType}
    _SUPPORTED_CURL_BROWSER_TYPES = frozenset(supported)
    missing = sorted(
        {
            str(profile.get("impersonate") or "").strip()
            for profile in profiles
            if str(profile.get("impersonate") or "").strip() not in supported
        }
    )
    if missing:
        raise RuntimeError(
            "Unsupported curl_cffi impersonation profile(s): " + ", ".join(missing)
        )


_validate_browser_profiles()

REGISTER_DEVICE_TRAITS: tuple[dict[str, str], ...] = (
    {"screen": "1920x1080", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    {"screen": "1536x864", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1.25", "platform_version": "10.0.0"},
    {"screen": "1366x768", "hardware_concurrency": "4", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    {"screen": "1600x900", "hardware_concurrency": "8", "device_memory": "16", "device_pixel_ratio": "1.2", "platform_version": "10.0.0"},
    {"screen": "2560x1440", "hardware_concurrency": "16", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    {"screen": "1920x1200", "hardware_concurrency": "12", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    {"screen": "1280x720", "hardware_concurrency": "4", "device_memory": "8", "device_pixel_ratio": "1.5", "platform_version": "10.0.0"},
    {"screen": "1440x900", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    {"screen": "1680x1050", "hardware_concurrency": "8", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    {"screen": "2560x1600", "hardware_concurrency": "16", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
)

REGISTER_JAPAN_WEBGL_TRAITS: tuple[dict[str, str], ...] = (
    {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 620 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce GTX 1660 Ti Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "AMD", "renderer": "ANGLE (AMD, AMD Radeon RX 6600 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
)

REGISTER_US_WEBGL_TRAITS: tuple[dict[str, str], ...] = (
    {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 770 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce RTX 3060 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce GTX 1660 SUPER Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    {"vendor": "AMD", "renderer": "ANGLE (AMD, AMD Radeon RX 6600 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
)

REGISTER_COUNTRY_DEVICE_TRAITS: dict[str, tuple[dict[str, str], ...]] = {
    "PH": REGISTER_DEVICE_TRAITS,
    "TH": (
        {"screen": "1920x1080", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1366x768", "hardware_concurrency": "4", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1600x900", "hardware_concurrency": "8", "device_memory": "16", "device_pixel_ratio": "1.2", "platform_version": "10.0.0"},
        {"screen": "1920x1200", "hardware_concurrency": "12", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    ),
    "TR": (
        {"screen": "1920x1080", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1366x768", "hardware_concurrency": "4", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1440x900", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1920x1200", "hardware_concurrency": "12", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    ),
    "VN": (
        {"screen": "1920x1080", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1366x768", "hardware_concurrency": "4", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1536x864", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1.25", "platform_version": "10.0.0"},
        {"screen": "2560x1440", "hardware_concurrency": "16", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    ),
    "KR": (
        {"screen": "1920x1080", "hardware_concurrency": "8", "device_memory": "8", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "1600x900", "hardware_concurrency": "8", "device_memory": "16", "device_pixel_ratio": "1.2", "platform_version": "10.0.0"},
        {"screen": "1920x1200", "hardware_concurrency": "12", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
        {"screen": "2560x1440", "hardware_concurrency": "16", "device_memory": "16", "device_pixel_ratio": "1", "platform_version": "10.0.0"},
    ),
}

REGISTER_COUNTRY_WEBGL_TRAITS: dict[str, tuple[dict[str, str], ...]] = {
    "PH": (
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 620 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce GTX 1650 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "AMD", "renderer": "ANGLE (AMD, AMD Radeon RX 560 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    ),
    "TH": (
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce GTX 1660 Ti Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce RTX 3060 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "AMD", "renderer": "ANGLE (AMD, AMD Radeon RX 6600 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    ),
    "TR": (
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 620 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce GTX 1650 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "AMD", "renderer": "ANGLE (AMD, AMD Radeon RX 580 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    ),
    "VN": (
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 620 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce GTX 1650 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "AMD", "renderer": "ANGLE (AMD, AMD Radeon RX 6600 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    ),
    "KR": (
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) UHD Graphics 630 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "Intel Inc.", "renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce RTX 3060 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "NVIDIA Corporation", "renderer": "ANGLE (NVIDIA, NVIDIA GeForce RTX 2060 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
        {"vendor": "AMD", "renderer": "ANGLE (AMD, AMD Radeon RX 6600 Direct3D11 vs_5_0 ps_5_0, D3D11)"},
    ),
}

REGISTER_LANGUAGE_PROFILES: tuple[str, ...] = (
    "en-US,en;q=0.9",
    "en-US,en;q=0.9",
    "en-US,en;q=0.9",
    "en-GB,en;q=0.9,en-US;q=0.8",
    "en-US,en;q=0.8",
    "en-GB,en;q=0.9",
)

COUNTRY_TIMEZONE_OFFSETS: dict[str, tuple[int, ...]] = {
    country: identity.timezone_offsets
    for country, identity in COUNTRY_IDENTITIES.items()
}
_FINGERPRINT_POOL_LOCK = threading.Lock()


def _country_code_for_timezone(timezone_name: object) -> str:
    """Recover a legacy account's country from its already stored timezone."""
    value = str(timezone_name or "").strip()
    if not value:
        return ""
    return next(
        (
            country
            for country, identity in COUNTRY_IDENTITIES.items()
            if identity.timezone == value
        ),
        "",
    )


def _firefox_user_agent(major: str, full_version: str) -> str:
    return (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        f"rv:{full_version} Gecko/20100101 Firefox/{full_version}"
    )


def _firefox_sec_ch_ua(major: str) -> str:
    # Firefox does not send Chromium client-hint headers.  Keep this empty so
    # callers can remove legacy sec-ch-* fields from request headers.
    return ""


def _firefox_sec_ch_ua_full_version_list(major: str, full_version: str) -> str:
    return ""


def _chrome_user_agent(major: str, full_version: str) -> str:
    return (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{full_version} Safari/537.36"
    )


def _chrome_sec_ch_ua(major: str, full_version: str = "") -> str:
    version = full_version or major
    return (
        f'"Chromium";v="{version}", "Google Chrome";v="{version}", '
        '"Not_A Brand";v="99"'
    )


def _extract_browser_version_from_user_agent(value: str) -> tuple[str, str, str]:
    ua = str(value or "")
    for family, marker in (("firefox", "Firefox/"), ("chrome", "Chrome/")):
        if marker not in ua:
            continue
        version = ua.split(marker, 1)[1].split(" ", 1)[0].strip()
        major = version.split(".", 1)[0].strip()
        if major.isdigit():
            return family, major, version or f"{major}.0"
    return "", "", ""


def _extract_firefox_version_from_user_agent(value: str) -> tuple[str, str]:
    family, major, version = _extract_browser_version_from_user_agent(value)
    return (major, version) if family == "firefox" else ("", "")


def _complete_browser_fingerprint(profile: dict[str, str]) -> dict[str, str]:
    """Complete a stored profile without creating a second browser identity.

    Older rows may contain only ``impersonate`` or may still carry Chromium
    client hints from the profile format used before Firefox became the
    protocol transport.  The TLS profile is authoritative: derive its version
    from that profile and discard headers Firefox never sends.
    """
    source = dict(profile or {})
    profiles_by_major = {
        str(item.get("major") or ""): item for item in REGISTER_BROWSER_PROFILES
    }
    profiles_by_name = {
        str(item.get("impersonate") or ""): item for item in REGISTER_BROWSER_PROFILES
    }
    requested_name = str(source.get("impersonate") or "").strip().lower()
    selected = profiles_by_name.get(requested_name)
    if (
        selected is None
        and requested_name in _SUPPORTED_CURL_BROWSER_TYPES
        and re.fullmatch(r"(?:firefox|chrome)\d+", requested_name)
    ):
        selected = {
            "impersonate": requested_name,
            "major": re.search(r"\d+", requested_name).group(0),
        }
    if selected is None:
        requested_major = str(source.get("major") or "").strip()
        selected = profiles_by_major.get(requested_major)
    if selected is None:
        ua_family, ua_major, _ua_version = _extract_browser_version_from_user_agent(
            str(source.get("user_agent") or "")
        )
        ua_profile = f"{ua_family}{ua_major}" if ua_family and ua_major else ""
        if ua_profile in _SUPPORTED_CURL_BROWSER_TYPES:
            selected = {"impersonate": ua_profile, "major": ua_major}
        else:
            selected = profiles_by_major.get(ua_major)
    if selected is None:
        selected = REGISTER_BROWSER_PROFILES[0]

    impersonate = str(selected.get("impersonate") or "firefox147")
    browser_family = "chrome" if impersonate.startswith("chrome") else "firefox"
    major = str(selected.get("major") or "147")
    ua_family, ua_major, ua_version = _extract_browser_version_from_user_agent(
        str(source.get("user_agent") or "")
    )
    stored_version = str(source.get("full_version") or "").strip()
    if stored_version.split(".", 1)[0] != major:
        stored_version = ""
    full_version = (
        stored_version
        or (ua_version if ua_family == browser_family and ua_major == major else "")
        or str(
            selected.get("full_version")
            or (f"{major}.0.0.0" if browser_family == "chrome" else f"{major}.0")
        )
    )
    stored_user_agent = str(source.get("user_agent") or "").strip()
    user_agent_value = (
        stored_user_agent
        if ua_family == browser_family and ua_major == major
        else (
            _chrome_user_agent(major, full_version)
            if browser_family == "chrome"
            else _firefox_user_agent(major, full_version)
        )
    )
    is_firefox = browser_family == "firefox"
    accept_language = str(source.get("accept_language") or "en-US,en;q=0.9")
    timezone_name = str(source.get("timezone") or "").strip()
    country = str(source.get("country") or "").strip().upper()
    if not country:
        country = _country_code_for_timezone(timezone_name)
    return {
        **source,
        "major": major,
        "full_version": full_version,
        "user_agent": user_agent_value,
        "sec_ch_ua": (
            ""
            if is_firefox
            else str(source.get("sec_ch_ua") or _chrome_sec_ch_ua(major))
        ),
        "sec_ch_ua_full_version_list": (
            ""
            if is_firefox
            else str(
                source.get("sec_ch_ua_full_version_list")
                or _chrome_sec_ch_ua(major, full_version)
            )
        ),
        "accept_language": accept_language,
        "locale": str(
            source.get("locale") or accept_language.split(",", 1)[0]
        ),
        "country": country,
        "platform_version": str(source.get("platform_version") or "10.0.0"),
        "impersonate": impersonate,
    }


DEFAULT_BROWSER_FINGERPRINT = _complete_browser_fingerprint(REGISTER_BROWSER_PROFILES[0])
user_agent = DEFAULT_BROWSER_FINGERPRINT["user_agent"]
sec_ch_ua = DEFAULT_BROWSER_FINGERPRINT["sec_ch_ua"]
sec_ch_ua_full_version_list = DEFAULT_BROWSER_FINGERPRINT["sec_ch_ua_full_version_list"]
print_lock = threading.Lock()
stats_lock = threading.Lock()
# The post-registration password transaction used to allow only three
# accounts at once.  At 100 foreground workers this serialized the otherwise
# independent proxy sessions for roughly two minutes per account.  Twelve is
# still a bounded, WAF-conscious lane while matching the observed capacity of
# a 10-core registration host much better.
_PASSWORD_AUTH_FLOW_LIMIT = max(
    3,
    min(24, int(os.environ.get("PROTOCOL_PASSWORD_AUTH_CONCURRENCY", "12") or 12)),
)
_PASSWORD_AUTH_FLOW_GATE = threading.BoundedSemaphore(
    value=_PASSWORD_AUTH_FLOW_LIMIT
)
# Keep 100 registration workstations available while smoothing only the short
# ChatGPT signup/authorize entrance. Initial task launches are already paced,
# so forty independent proxy sessions are safe without collapsing effective
# concurrency back to eight. The environment override remains available for a
# smaller host or a provider-side limit change.
_CHATGPT_SIGNUP_FLOW_LIMIT = max(
    8,
    min(
        64,
        int(os.environ.get("PROTOCOL_SIGNUP_AUTH_CONCURRENCY", "40") or 40),
    ),
)
_CHATGPT_SIGNUP_FLOW_GATE = threading.BoundedSemaphore(
    value=_CHATGPT_SIGNUP_FLOW_LIMIT
)
stats = {"done": 0, "success": 0, "fail": 0, "skipped": 0, "start_time": 0.0}
register_log_sink = None


class PasswordResetRequired(RuntimeError):
    """Signal that a registration candidate already has a password.

    Registration must not rotate or reset credentials belonging to an existing
    account.  The batch scheduler handles this as a terminal skip so the
    mailbox is not retried through another proxy.
    """

    code = "password_reset_required"

    def __init__(self, detail: str = "", *, email: str = "") -> None:
        self.email = str(email or "").strip()
        suffix = f": {detail.strip()[:180]}" if str(detail or "").strip() else ""
        super().__init__(f"{self.code}{suffix}")


def _serialize_chatgpt_signup_flow(function):
    """Bound only the WAF-sensitive signup entrance, not whole registrations."""

    @wraps(function)
    def guarded(self, email, password, index, *, start_only=False, signup=False):
        if not signup:
            return function(
                self,
                email,
                password,
                index,
                start_only=start_only,
                signup=signup,
            )
        announced = False
        while not _CHATGPT_SIGNUP_FLOW_GATE.acquire(timeout=0.25):
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")
            if not announced:
                step(index, "认证入口正在平滑排队，避免并发触发 403", "yellow")
                announced = True
        try:
            return function(
                self,
                email,
                password,
                index,
                start_only=start_only,
                signup=signup,
            )
        finally:
            _CHATGPT_SIGNUP_FLOW_GATE.release()

    return guarded

common_headers = {
    "accept": "application/json",
    "accept-encoding": "gzip, deflate, br",
    "accept-language": "en-US,en;q=0.9",
    "cache-control": "no-cache",
    "connection": "keep-alive",
    "content-type": "application/json",
    "dnt": "1",
    "origin": auth_base,
    "priority": "u=1, i",
    "sec-gpc": "1",
    "sec-ch-ua": sec_ch_ua,
    "sec-ch-ua-arch": '"x86_64"',
    "sec-ch-ua-bitness": '"64"',
    "sec-ch-ua-full-version-list": sec_ch_ua_full_version_list,
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-model": '""',
    "sec-ch-ua-platform": '"Windows"',
    "sec-ch-ua-platform-version": '"10.0.0"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "user-agent": user_agent,
}

navigate_headers = {
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "accept-encoding": "gzip, deflate, br",
    "accept-language": "en-US,en;q=0.9",
    "cache-control": "max-age=0",
    "connection": "keep-alive",
    "dnt": "1",
    "sec-gpc": "1",
    "sec-ch-ua": sec_ch_ua,
    "sec-ch-ua-arch": '"x86_64"',
    "sec-ch-ua-bitness": '"64"',
    "sec-ch-ua-full-version-list": sec_ch_ua_full_version_list,
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-model": '""',
    "sec-ch-ua-platform": '"Windows"',
    "sec-ch-ua-platform-version": '"10.0.0"',
    "sec-fetch-dest": "document",
    "sec-fetch-mode": "navigate",
    "sec-fetch-site": "same-origin",
    "sec-fetch-user": "?1",
    "upgrade-insecure-requests": "1",
    "user-agent": user_agent,
}


def _browser_fingerprint(fingerprint: dict[str, str] | None = None) -> dict[str, str]:
    return _complete_browser_fingerprint(fingerprint or DEFAULT_BROWSER_FINGERPRINT)


def _header_fingerprint(headers: dict[str, str], fingerprint: dict[str, str] | None = None) -> dict[str, str]:
    fp = _browser_fingerprint(fingerprint)
    original_names = {str(key).lower() for key in headers}
    next_headers = {
        key: value
        for key, value in headers.items()
        if str(key).lower() not in {"user-agent", "accept-language"}
        and not str(key).lower().startswith("sec-ch-")
    }
    next_headers["user-agent"] = fp["user_agent"]
    if fp["sec_ch_ua"]:
        next_headers["sec-ch-ua"] = fp["sec_ch_ua"]
        next_headers["sec-ch-ua-mobile"] = "?0"
        next_headers["sec-ch-ua-platform"] = '"Windows"'
        if "sec-ch-ua-full-version-list" in original_names and fp["sec_ch_ua_full_version_list"]:
            next_headers["sec-ch-ua-full-version-list"] = fp["sec_ch_ua_full_version_list"]
        if "sec-ch-ua-platform-version" in original_names:
            next_headers["sec-ch-ua-platform-version"] = f'"{fp["platform_version"]}"'
        if "sec-ch-ua-arch" in original_names:
            next_headers["sec-ch-ua-arch"] = '"x86_64"'
        if "sec-ch-ua-bitness" in original_names:
            next_headers["sec-ch-ua-bitness"] = '"64"'
        if "sec-ch-ua-model" in original_names:
            next_headers["sec-ch-ua-model"] = '""'
    if "accept-language" in original_names:
        next_headers["accept-language"] = fp["accept_language"]
    return next_headers


def _fingerprint_with_user_agent(fingerprint: dict[str, str] | None, value: str) -> dict[str, str]:
    # A clearance helper's User-Agent cannot redefine a registered account's
    # TLS/browser identity, even when it happens to be a supported Firefox.
    return _browser_fingerprint(fingerprint)


def _client_hint_headers(fp: dict[str, str]) -> dict[str, str]:
    """Return Chromium client hints only when the selected profile uses them."""
    if not fp.get("sec_ch_ua"):
        return {}
    return {
        "sec-ch-ua": fp["sec_ch_ua"],
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
    }


def _proxy_country_code(proxy: str = "") -> str:
    # A country embedded in proxy credentials describes the actual pool and
    # takes precedence over the panel selection exported by config_loader.
    return (
        country_code_from_proxy(proxy)
        or str(os.environ.get("REGISTER_PROXY_COUNTRY") or "").strip().upper()
        or "JP"
    )


def _language_profiles_for_proxy(proxy: str = "") -> tuple[str, ...]:
    identity = country_identity(_proxy_country_code(proxy))
    if identity:
        return (identity.accept_language,)
    return REGISTER_LANGUAGE_PROFILES


def _country_fingerprint_traits(proxy: str = "") -> dict[str, str]:
    """Return country-coherent browser traits for the selected egress route."""
    country = _proxy_country_code(proxy)
    if country == "JP":
        webgl = secrets.choice(REGISTER_JAPAN_WEBGL_TRAITS)
        return {
            "country": country,
            "locale": "ja-JP",
            "timezone": "Asia/Tokyo",
            "timezone_offset_min": "-540",
            "platform": "Win32",
            "navigator_vendor": "",
            "max_touch_points": "0",
            "webgl_vendor": webgl["vendor"],
            "webgl_renderer": webgl["renderer"],
        }
    if country == "US":
        webgl = secrets.choice(REGISTER_US_WEBGL_TRAITS)
        return {
            "country": country,
            "locale": "en-US",
            "timezone": "America/New_York",
            "timezone_offset_min": str(
                _timezone_offset_for_timezone("America/New_York", fallback=300)
            ),
            "platform": "Win32",
            "navigator_vendor": "",
            "max_touch_points": "0",
            "webgl_vendor": webgl["vendor"],
            "webgl_renderer": webgl["renderer"],
        }
    if country in REGISTER_COUNTRY_WEBGL_TRAITS:
        identity = country_identity(country)
        webgl = secrets.choice(REGISTER_COUNTRY_WEBGL_TRAITS[country])
        device = secrets.choice(REGISTER_COUNTRY_DEVICE_TRAITS[country])
        return {
            **device,
            "country": country,
            "locale": identity.locale if identity else "en-US",
            "timezone": identity.timezone if identity else "UTC",
            "timezone_offset_min": str(
                _timezone_offset_for_timezone(
                    identity.timezone if identity else "UTC",
                    fallback=(identity.timezone_offsets[0] if identity else 0),
                )
            ),
            "platform": "Win32",
            "navigator_vendor": "",
            "max_touch_points": "0",
            "webgl_vendor": webgl["vendor"],
            "webgl_renderer": webgl["renderer"],
        }
    identity = country_identity(country)
    timezone_name = identity.timezone if identity else "UTC"
    return {
        "country": country,
        "locale": identity.locale if identity else "en-US",
        "timezone": timezone_name,
        "timezone_offset_min": str(
            _timezone_offset_for_timezone(
                timezone_name,
                fallback=(identity.timezone_offsets[0] if identity else 0),
            )
        ),
        "platform": "Win32",
        "navigator_vendor": "",
        "max_touch_points": "0",
        "webgl_vendor": "Intel Inc.",
        "webgl_renderer": "ANGLE (Intel, Intel(R) UHD Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)",
    }


def _timezone_offset_for_timezone(timezone_name: str, *, fallback: int = 0) -> int:
    """Return JavaScript-style timezone offset minutes for a concrete zone."""
    try:
        offset = datetime.now(ZoneInfo(str(timezone_name))).utcoffset()
    except Exception:
        offset = None
    if offset is None:
        return int(fallback)
    return -int(offset.total_seconds() / 60)


def _timezone_offset_for_proxy(proxy: str = "") -> int:
    country = _proxy_country_code(proxy)
    choices = COUNTRY_TIMEZONE_OFFSETS.get(country)
    if not choices:
        return 0
    return int(secrets.choice(choices))


def _fingerprint_pool_key(proxy: str = "") -> str:
    country = _proxy_country_code(proxy) or "LOCAL"
    return f"register-fingerprint:{country}"


def _fingerprint_combo_traits(proxy: str = "") -> tuple[tuple[dict[str, str], ...], tuple[dict[str, str], ...]]:
    country = _proxy_country_code(proxy)
    devices = REGISTER_COUNTRY_DEVICE_TRAITS.get(country) or REGISTER_DEVICE_TRAITS
    if country == "JP":
        webgl = REGISTER_JAPAN_WEBGL_TRAITS
    elif country == "US":
        webgl = REGISTER_US_WEBGL_TRAITS
    else:
        webgl = REGISTER_COUNTRY_WEBGL_TRAITS.get(country) or ({
            "vendor": "Intel Inc.",
            "renderer": "ANGLE (Intel, Intel(R) UHD Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)",
        },)
    return devices, webgl


def _claim_fingerprint_combo(proxy: str = "") -> dict[str, str] | None:
    """Return an under-used browser/profile tuple for the current process.

    Random pure sampling can accidentally repeat the same high-frequency tuple
    for a short batch.  This small per-process shuffled pool keeps variation
    high without changing the public concurrency model or touching backend
    queues.
    """
    chooser = random.SystemRandom()
    profiles = REGISTER_BROWSER_PROFILES or (DEFAULT_BROWSER_FINGERPRINT,)
    selected = chooser.choices(
        profiles,
        weights=[max(1, int(item.get("weight") or 1)) for item in profiles],
        k=1,
    )[0]
    devices, webgl = _fingerprint_combo_traits(proxy)
    with _FINGERPRINT_POOL_LOCK:
        state = getattr(_claim_fingerprint_combo, "_state", None)
        if not isinstance(state, dict):
            state = {}
            setattr(_claim_fingerprint_combo, "_state", state)
        key = f"{_fingerprint_pool_key(proxy)}:{selected['impersonate']}"
        pool = state.get(key)
        if not pool:
            combos: list[dict[str, str]] = []
            for trait in devices:
                for gpu in webgl:
                    for language in _language_profiles_for_proxy(proxy):
                        combos.append({
                            **selected,
                            **trait,
                            "accept_language": language,
                            "webgl_vendor": gpu["vendor"],
                            "webgl_renderer": gpu["renderer"],
                        })
            chooser.shuffle(combos)
            state[key] = combos
            pool = combos
        try:
            return dict(pool.pop())
        except Exception:
            return None


def _make_browser_fingerprint(proxy: str = "") -> dict[str, str]:
    profile = _claim_fingerprint_combo(proxy)
    if not profile:
        chooser = random.SystemRandom()
        selected = chooser.choices(
            REGISTER_BROWSER_PROFILES,
            weights=[max(1, int(item.get("weight") or 1)) for item in REGISTER_BROWSER_PROFILES],
            k=1,
        )[0]
        devices, webgl = _fingerprint_combo_traits(proxy)
        traits = secrets.choice(devices)
        gpu = secrets.choice(webgl)
        profile = {
            **selected,
            **traits,
            "accept_language": secrets.choice(_language_profiles_for_proxy(proxy)),
            "webgl_vendor": gpu["vendor"],
            "webgl_renderer": gpu["renderer"],
        }
    country_traits = _country_fingerprint_traits(proxy)
    return _complete_browser_fingerprint(
        {
            **country_traits,
            **profile,
            "profile_id": secrets.token_hex(6),
            "sentinel_sid": str(uuid.uuid4()),
        }
    )


def _account_fingerprint(
    account: dict[str, Any] | None,
    proxy: str = "",
) -> dict[str, str]:
    """Restore the browser identity saved when this account was established."""
    account = account or {}
    stable_identity_key = str(
        account.get("protocol_initial_device_id")
        or account.get("device_id")
        or account.get("account_id")
        or account.get("email")
        or ""
    ).strip().lower()
    stable_sentinel_sid = (
        str(uuid.uuid5(uuid.NAMESPACE_URL, f"gpt-sentinel:{stable_identity_key}"))
        if stable_identity_key
        else ""
    )
    raw = account.get("fingerprint")
    if isinstance(raw, dict) and raw:
        restored = {str(key): value for key, value in raw.items()}
        if stable_sentinel_sid:
            restored.setdefault("sentinel_sid", stable_sentinel_sid)
        return _complete_browser_fingerprint(
            restored
        )

    flat = {
        key: account[key]
        for key in (
            "user_agent",
            "sec_ch_ua",
            "sec_ch_ua_full_version_list",
            "platform_version",
            "accept_language",
            "timezone",
            "timezone_offset_min",
        )
        if account.get(key) not in (None, "")
    }
    aliases = {
        "protocol_profile_id": "profile_id",
        "protocol_screen": "screen",
        "protocol_hardware_concurrency": "hardware_concurrency",
        "protocol_device_memory": "device_memory",
        "protocol_platform": "platform",
        "protocol_webgl_vendor": "webgl_vendor",
        "protocol_webgl_renderer": "webgl_renderer",
        "protocol_device_pixel_ratio": "device_pixel_ratio",
        "fingerprint_country": "country",
    }
    for source, destination in aliases.items():
        value = account.get(source)
        if value not in (None, ""):
            flat[destination] = value
    impersonate = str(
        account.get("tls_impersonate")
        or account.get("browser_type")
        or ""
    ).strip().lower()
    if "curl_cffi/" in impersonate:
        impersonate = impersonate.split("curl_cffi/", 1)[1]
    if impersonate:
        flat["impersonate"] = impersonate
    if flat:
        if stable_sentinel_sid:
            flat.setdefault("sentinel_sid", stable_sentinel_sid)
        return _complete_browser_fingerprint(flat)
    if not stable_identity_key:
        raise RuntimeError("account_fingerprint_identity_missing")
    # A few old checkpoints may have only their device/account key. Generating
    # a fresh random profile on every repair would change their browser on
    # each retry. Build a stable fallback until the full profile is saved.
    digest = hashlib.sha256(stable_identity_key.encode("utf-8")).hexdigest()
    device = REGISTER_DEVICE_TRAITS[int(digest[:8], 16) % len(REGISTER_DEVICE_TRAITS)]
    webgl = REGISTER_JAPAN_WEBGL_TRAITS[
        int(digest[8:16], 16) % len(REGISTER_JAPAN_WEBGL_TRAITS)
    ]
    japan = country_identity("JP")
    return _complete_browser_fingerprint({
        **REGISTER_BROWSER_PROFILES[0],
        **device,
        "country": "JP",
        "locale": japan.locale,
        "accept_language": japan.accept_language,
        "timezone": japan.timezone,
        "timezone_offset_min": "-540",
        "platform": "Win32",
        "navigator_vendor": "",
        "max_touch_points": "0",
        "webgl_vendor": webgl["vendor"],
        "webgl_renderer": webgl["renderer"],
        "profile_id": digest[16:28],
        "sentinel_sid": stable_sentinel_sid,
    })


def log(text: str, color: str = "", *, persist_trace: bool = True) -> None:
    if _SILENT_LOG.get():
        return
    colors = {"red": "\033[31m", "green": "\033[32m", "yellow": "\033[33m"}
    if register_log_sink:
        try:
            register_log_sink(text, color)
        except Exception:
            pass
    with print_lock:
        trace = _REGISTRATION_TRACE.get()
        if trace is not None and persist_trace:
            try:
                trace.log_line(text, color)
            except Exception:
                pass
        prefix = colors.get(color, "")
        suffix = "\033[0m" if prefix else ""
        print(f"{prefix}{time.strftime('%H:%M:%S')} {text}{suffix}")


def step(index: int, text: str, color: str = "", **fields: Any) -> None:
    # The structured event below already persists this stage. Avoid writing
    # the same text twice while keeping live panel/stdout output unchanged.
    log(f"[任务{index}] {text}", color, persist_trace=False)
    trace = _REGISTRATION_TRACE.get()
    event = _TASK_EVENT.get()
    # register_one's task callback already writes this structured stage to
    # the same trace.  Keep direct persistence for standalone protocol calls
    # whose callback only updates a panel or has no callback at all.
    if trace is not None and not getattr(event, "_persists_registration_trace", False):
        try:
            trace.event("running", step=text, **fields)
        except Exception:
            pass
    if callable(event):
        try:
            event(index, "running", step=text, **fields)
        except Exception:
            pass


def _make_trace_headers() -> dict[str, str]:
    trace_id = str(random.getrandbits(64))
    parent_id = str(random.getrandbits(64))
    return {
        "traceparent": f"00-{uuid.uuid4().hex}-{format(int(parent_id), '016x')}-01",
        "tracestate": "dd=s:1;o:rum",
        "x-datadog-origin": "rum",
        "x-datadog-parent-id": parent_id,
        "x-datadog-sampling-priority": "1",
        "x-datadog-trace-id": trace_id,
    }


def _random_password(length: int = 16) -> str:
    chars = string.ascii_letters + string.digits + "!@#$%"
    value = list(
        secrets.choice(string.ascii_uppercase)
        + secrets.choice(string.ascii_lowercase)
        + secrets.choice(string.digits)
        + secrets.choice("!@#$%")
        + "".join(secrets.choice(chars) for _ in range(max(0, length - 4)))
    )
    random.shuffle(value)
    return "".join(value)


def _totp_code(secret: str, timestamp: float | None = None) -> str:
    return totp_code(secret, timestamp)


def _random_name() -> tuple[str, str]:
    return random.choice(["James", "Robert", "John", "Michael", "David", "Mary", "Emma", "Olivia"]), random.choice(
        ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller"]
    )


def _random_birthdate() -> str:
    return f"{random.randint(1996, 2006):04d}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}"


def _response_json(resp) -> dict:
    try:
        data = resp.json()
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _is_wrong_email_otp_error(error: BaseException | str) -> bool:
    text = str(error or "").strip().lower()
    return "wrong_email_otp_code" in text or "wrong code" in text


def _auth_error_has_code(error: BaseException | str, code: str) -> bool:
    return str(code or "").strip().lower() in str(error or "").strip().lower()


def _is_auth_session_invalid(error: BaseException | str) -> bool:
    """Recognize both coded and message-only expired auth transactions."""
    text = str(error or "").strip().lower()
    return "invalid_state" in text or "sign-in session is no longer valid" in text


def _otp_wait_timeout_message(mailbox: dict[str, Any], stage: str) -> str:
    message = f"等待{stage}验证码超时"
    provider = str(mailbox.get("provider") or "unknown").strip()
    attempts = max(0, int(mailbox.get("_code_wait_attempts") or 0))
    last_error = str(mailbox.get("_last_code_wait_error") or "").strip()
    if (
        provider == "icloud_api"
        and (
            int(mailbox.get("_pickup_request_errors") or 0) > 0
            or "pickup_service_unavailable" in last_error.lower()
            or mailbox.get("_pickup_transaction_infra_seen") is True
        )
    ):
        code_match = re.search(r"错误代码=([A-Z][A-Z0-9_]{2,39})", last_error)
        code = code_match.group(1) if code_match else ""
        if code not in {
            "UPSTREAM_UNREACHABLE", "UPSTREAM_TIMEOUT", "UPSTREAM_ERROR",
            "SERVICE_UNAVAILABLE", "PICKUP_READ_TIMEOUT",
            "PICKUP_CONNECT_TIMEOUT", "PICKUP_REQUEST_TIMEOUT",
            "PICKUP_REQUEST_FAILED",
        }:
            code = "PICKUP_REQUEST_FAILED"
        return (
            "pickup_service_unavailable: 取件服务本轮请求不稳定，"
            f"无法确认新验证码是否到达 (provider={provider}; polls={attempts}; 错误代码={code})"
        )
    details = [f"provider={provider}", f"polls={attempts}"]
    if last_error:
        details.append(f"last_error={last_error[:240]}")
    else:
        details.append("接口未返回新验证码")
    return f"{message} ({'; '.join(details)})"


def _response_debug_detail(resp, limit: int = 800) -> str:
    if resp is None:
        return ""
    data = _response_json(resp)
    parts = [
        f"url={str(getattr(resp, 'url', '') or '')[:300]}",
        f"content_type={str(getattr(resp, 'headers', {}).get('content-type') or '')}",
    ]
    for key in ("cf-ray", "x-request-id", "openai-processing-ms"):
        value = str(getattr(resp, "headers", {}).get(key) or "").strip()
        if value:
            parts.append(f"{key}={value}")
    if data:
        parts.append(f"json={json.dumps(data, ensure_ascii=False)[:limit]}")
    else:
        parts.append(f"body={str(getattr(resp, 'text', '') or '')[:limit]}")
    return ", ".join(parts)


def _is_cloudflare_challenge(resp) -> bool:
    if resp is None:
        return False
    try:
        status_code = int(getattr(resp, "status_code", 0) or 0)
    except (TypeError, ValueError):
        status_code = 0
    if status_code not in (403, 503):
        return False
    text = str(getattr(resp, "text", "") or "").lower()
    return (
        "<title>just a moment" in text
        or "<title>attention required! | cloudflare" in text
        or "cf-chl-" in text
        or "__cf_chl_" in text
        or "cf-browser-verification" in text
    )


def _csrf_home_preheat_allowed(resp, csrf_token: str = "") -> bool:
    """Use the heavy homepage fallback only for recoverable CSRF responses.

    Transport failures, WAF/rate-limit responses and upstream errors should be
    handed back to the proxy scheduler instead of downloading ChatGPT's large
    homepage several times through an already unhealthy route.
    """
    if str(csrf_token or "").strip() or resp is None:
        return False
    try:
        status = int(getattr(resp, "status_code", 0) or 0)
    except (TypeError, ValueError, OverflowError):
        return False
    return status in {200, 400, 404}


def _truthy(value: object, fallback: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return fallback


def _tls_verify() -> bool | str:
    return current_runtime_settings().tls_verify


def _oauth_timeout() -> float | tuple[float, float]:
    runtime = current_runtime_settings()
    return runtime.transport_timeout_for(runtime.oauth_timeout)


def _protocol_proxy_for_task(
    proxy_pool: list[str],
    task_index: int,
    attempt: int,
    *,
    rotate: bool,
    start_offset: int = 0,
    retry_stride: int = 1,
    excluded: set[str] | None = None,
) -> str:
    """Choose a stable proxy slot for a task and advance it on retry."""
    if not proxy_pool:
        return ""
    blocked = excluded or set()
    if not rotate and not blocked:
        return proxy_pool[0]
    slot = (
        int(start_offset)
        + max(0, int(task_index) - 1)
        + max(0, int(attempt)) * max(1, int(retry_stride))
    ) % len(proxy_pool)
    for offset in range(len(proxy_pool)):
        candidate = proxy_pool[(slot + offset) % len(proxy_pool)]
        if candidate not in blocked:
            return candidate
    return proxy_pool[slot]


def _mail_config(register_proxy: str = "") -> dict:
    scoped_mail = _MAIL_CONFIG.get()
    mail = scoped_mail if isinstance(scoped_mail, dict) else (
        config["mail"] if isinstance(config.get("mail"), dict) else {}
    )
    use_register_proxy = _truthy(mail.get("api_use_register_proxy"), True)
    proxy = str(register_proxy or "").strip() if use_register_proxy else ""
    return {**mail, "api_use_register_proxy": use_register_proxy, "proxy": proxy}


def _authorize_landed_page(resp) -> str:
    """诊断用：粗判 authorize 之后落在哪个页面。返回 signup / login / "" 仅供日志。

    注意：email-verification / email_otp_verification 在注册和登录流程里都会出现，
    无法据此可靠区分，所以这里只用于打日志，绝不据此中断注册流程。
    """
    if resp is None:
        return ""
    final_url = str(getattr(resp, "url", "") or "").lower()
    data = _response_json(resp)
    page_type = ""
    page = data.get("page") if isinstance(data, dict) else None
    if isinstance(page, dict):
        page_type = str(page.get("type") or "").lower()
    if "create-account" in final_url or "signup" in final_url or "create_account" in page_type:
        return "signup"
    if "/log-in" in final_url or "/login" in final_url or page_type in {"login", "password_verification"}:
        return "login"
    return ""


def _auth_step_details(payload: dict[str, Any] | None) -> tuple[str, str]:
    data = payload if isinstance(payload, dict) else {}
    page = data.get("page") if isinstance(data.get("page"), dict) else {}
    page_payload = page.get("payload") if isinstance(page.get("payload"), dict) else {}
    continue_url = str(
        data.get("continue_url")
        or page_payload.get("url")
        or page_payload.get("continue_url")
        or ""
    ).strip()
    return continue_url, str(page.get("type") or "").strip()


def _auth_login_method_types(payload: dict[str, Any] | None) -> set[str]:
    """Return the login methods explicitly offered by the current auth step."""
    data = payload if isinstance(payload, dict) else {}
    page = data.get("page") if isinstance(data.get("page"), dict) else {}
    details = page.get("payload") if isinstance(page.get("payload"), dict) else {}
    methods = (
        details.get("login_methods")
        if isinstance(details.get("login_methods"), list)
        else []
    )
    return {
        str(method.get("type") or "").strip().lower()
        for method in methods
        if isinstance(method, dict)
    }


def _auth_step_requires_password(continue_url: str, page_type: str) -> bool:
    return "password" in f"{continue_url or ''} {page_type or ''}".lower()


class _RegistrationAuthStepChanged(RuntimeError):
    """A refreshed signup must continue at the step returned by the server."""

    def __init__(self, payload: dict[str, Any]):
        self.payload = payload
        super().__init__("registration_auth_step_changed: 注册授权已进入其他步骤，停止重交密码")


def _registration_auth_step(payload: dict[str, Any]) -> tuple[str, str]:
    """Classify a signup response without mistaking login for registration."""
    if not isinstance(payload, dict) or payload.get("error"):
        raise RuntimeError("registration_auth_step_invalid: 注册认证响应无效")
    url, page_type = _auth_step_details(payload)
    url = str(payload.get("final_url") or url).strip()
    if not url:
        paths = {
            "email_verification": "/email-verification",
            "email_otp_verification": "/email-verification",
            "create_account_password": "/create-account/password",
            "about_you": "/about-you",
            "add_phone": "/add-phone",
            "phone_verification": "/add-phone",
        }
        url = paths.get(page_type.lower().replace("-", "_"), "")
    target = urlparse(_absolute_auth_url(url))
    auth_origin = urlparse(auth_base)
    chatgpt_origin = urlparse(chatgpt_base)
    path = target.path.rstrip("/") or "/"
    if target.scheme == chatgpt_origin.scheme and target.netloc.lower() == chatgpt_origin.netloc.lower():
        if path == "/auth/login_with":
            raise RuntimeError("registration_login_with_required: 当前会话进入登录选项页，请在官方页面确认账号状态")
        if path == "/" or path == "/api/auth/callback/openai":
            return "callback", url
    elif target.scheme == auth_origin.scheme and target.netloc.lower() == auth_origin.netloc.lower():
        if path == "/verify-your-identity":
            raise RuntimeError("registration_identity_verification_required: 请先完成官方身份验证")
        if "mfa-challenge" in path or "mfa_challenge" in path:
            raise RuntimeError("existing_account_mfa_credentials_missing: 服务端要求该地址的 MFA 验证，本次未创建新账号")
        if path in {"/log-in/password", "/login/password"}:
            raise RuntimeError("username_already_exists: 当前邮箱要求验证已有密码，请使用原账号登录")
        if path == "/create-account/password":
            return "password", url
        if path in {"/email-verification", "/api/accounts/email-otp/send"}:
            return "email", url
        if path == "/about-you":
            return "profile", url
        if path in {"/add-phone", "/phone-verification"}:
            return "add_phone", url
    raise RuntimeError(f"registration_unexpected_auth_step: {_safe_url_for_log(url) or page_type or 'unknown'}")


def _is_chatgpt_callback_url(url: str) -> bool:
    try:
        parsed = urlparse(str(url or ""))
    except Exception:
        return False
    return parsed.netloc.lower() == "chatgpt.com" or "/api/auth/callback" in parsed.path.lower()


def create_mailbox(
    username: str | None = None,
    register_proxy: str = "",
    *,
    allow_used: bool = False,
    allow_quarantined_existing: bool = False,
) -> dict:
    mail_config = _mail_config(register_proxy)
    try:
        return allocate_mailbox(
            mail_config,
            username,
            provider_type=_PROVIDER_TYPE.get(),
            allow_used=allow_used,
            allow_quarantined_existing=allow_quarantined_existing,
        )
    except RuntimeError as error:
        # Rolling batches plan addresses from a point-in-time pool snapshot.
        # A slow worker may not reach mailbox allocation until minutes later,
        # after another batch quarantined that address.  For ordinary rolling
        # tasks, atomically claim whatever address is usable *now* instead of
        # failing the task with a stale "slot unavailable" plan.  Explicit
        # single-email retries and paired aliases stay pinned to their address.
        detail = str(error).lower()
        if not (
            username
            and _ALLOW_PLANNED_EMAIL_FALLBACK.get()
            and (
                "mailbox slot unavailable" in detail
                or "mailbox unavailable" in detail
            )
        ):
            raise
        return allocate_mailbox(
            mail_config,
            None,
            provider_type=_PROVIDER_TYPE.get(),
            allow_used=allow_used,
        )


def _generic_mailbox_pool_exhaustion(error: BaseException | str | None) -> bool:
    """Return True only for an unassigned pool shortage, never a bad address."""
    detail = str(error or "").lower()
    if "mailbox slot unavailable" in detail or "mailbox unavailable" in detail:
        return False
    return (
        "pool exhausted" in detail or "pool is empty" in detail
    ) and (
        "tried 0" in detail or "pool is empty" in detail
    )


def _claim_planned_mailboxes(candidates: list[str], limit: int) -> list[str]:
    """Atomically reserve at most one address from each physical inbox."""
    selected: list[str] = []
    with _PLANNED_MAILBOX_LOCK:
        for value in candidates:
            email = str(value or "").strip().lower()
            reservation = base_mailbox_address(email)
            if not email or not reservation or reservation in _PLANNED_MAILBOXES:
                continue
            _PLANNED_MAILBOXES.add(reservation)
            selected.append(email)
            if len(selected) >= max(0, int(limit)):
                break
    return selected


def _release_planned_mailboxes(values: list[str] | tuple[str, ...] | set[str]) -> None:
    with _PLANNED_MAILBOX_LOCK:
        for value in values:
            _PLANNED_MAILBOXES.discard(
                base_mailbox_address(str(value or "").strip().lower())
            )


def wait_for_code(mailbox: dict, register_proxy: str = "") -> str | None:
    mail_config = _mail_config(register_proxy)
    fallback_code = str(
        mailbox.get("_post_registration_otp_fallback") or ""
    ).strip()
    if re.fullmatch(r"\d{6}", fallback_code):
        mail_config = dict(mail_config)
        mail_config["wait_timeout"] = min(
            60.0,
            float(mail_config.get("wait_timeout") or 90),
        )
    code = read_mail_code(
        mail_config,
        mailbox,
        stop_check=_STOP_CHECK.get(),
    )
    if code:
        mailbox.pop("_post_registration_otp_fallback", None)
        return code
    if re.fullmatch(r"\d{6}", fallback_code):
        mailbox.pop("_post_registration_otp_fallback", None)
        mailbox["_post_registration_otp_fallback_used"] = True
        return fallback_code
    return None


def build_sentinel_token(
    session: requests.Session,
    device_id: str,
    flow: str,
    fingerprint: dict[str, str] | None = None,
    diagnostic: Callable[[str], None] | None = None,
) -> str:
    """请求 sentinel token，返回 sentinel header 字符串（兼容旧接口）。"""
    fp = _browser_fingerprint(fingerprint)
    sentinel_val, oai_sc_val = _build_sentinel_token_tuple(
        session,
        device_id,
        flow,
        user_agent=fp["user_agent"],
        sec_ch_ua=fp["sec_ch_ua"],
        diagnostic=diagnostic,
        sid=str(fp.get("sentinel_sid") or ""),
        device_profile=fp,
    )
    _set_oai_sc_cookie(session, oai_sc_val)
    return sentinel_val


def _set_oai_sc_cookie(session: Any, value: str) -> None:
    value = str(value or "").strip()
    if not value:
        return
    try:
        session.cookies.set("oai-sc", value, domain=".openai.com", path="/")
        session.cookies.set("oai-sc", value, domain="auth.openai.com", path="/")
    except Exception:
        # Test doubles and alternate cookie jars may not support domain/path.
        try:
            session.cookies.set("oai-sc", value)
        except Exception:
            pass


def _build_sentinel_headers(
    session: requests.Session,
    device_id: str,
    flow: str,
    fingerprint: dict[str, str] | None = None,
    diagnostic: Callable[[str], None] | None = None,
) -> dict[str, str]:
    """Build the Sentinel headers observed on auth JSON requests."""
    fp = _browser_fingerprint(fingerprint)
    token, so_token, oai_sc = build_sentinel_with_so_token(
        session,
        device_id,
        flow,
        user_agent=fp["user_agent"],
        sec_ch_ua=fp["sec_ch_ua"],
        diagnostic=diagnostic,
        sid=str(fp.get("sentinel_sid") or ""),
        device_profile=fp,
    )
    _set_oai_sc_cookie(session, oai_sc)
    headers = {"openai-sentinel-token": token}
    if so_token:
        headers["openai-sentinel-so-token"] = so_token
    return headers


def create_session(proxy: str = "", fingerprint: dict[str, str] | None = None) -> Any:
    fp = _browser_fingerprint(fingerprint)
    runtime = current_runtime_settings()
    kwargs: dict[str, Any] = {
        "impersonate": fp["impersonate"],
        "verify": runtime.tls_verify,
    }
    normalized = normalize_proxy_url(proxy)
    if normalized:
        kwargs["proxies"] = {"http": normalized, "https": normalized}
    session = requests.Session(**kwargs)
    for key in tuple(session.headers):
        if str(key).lower() in {"user-agent", "accept-language"} or str(key).lower().startswith("sec-ch-"):
            session.headers.pop(key, None)
    session.headers.update(
        {
            "user-agent": fp["user_agent"],
            "accept-language": fp["accept_language"],
            **_client_hint_headers(fp),
        }
    )
    if type(session).__module__.startswith("curl_cffi"):
        instrument_proxy_session(session, normalized)
    return session


def _headers_with_clearance(
    headers: dict[str, str],
    target_url: str,
    proxy: str = "",
    user_agent_override: str = "",
) -> dict[str, str]:
    scoped_proxy_config = _PROXY_CONFIG.get()
    proxy_config = scoped_proxy_config if isinstance(scoped_proxy_config, dict) else config.get("proxy_config")
    # The request's established fingerprint is authoritative. A cached
    # clearance bundle may have a different browser User-Agent.
    identity_user_agent = next(
        (str(value) for key, value in headers.items() if str(key).lower() == "user-agent"),
        "",
    )
    return headers_with_clearance(
        proxy_config,
        headers,
        target_url,
        identity_user_agent or user_agent_override,
        request_proxy=proxy,
    )


def _cloudflare_block_message(resp, prefix: str = "被 Cloudflare 拦截", reason: str = "") -> str:
    status = getattr(resp, "status_code", "unknown")
    debug = _response_debug_detail(resp)
    reason = reason or "clearance 刷新失败或重试后仍失败，请更换 IP/代理重试"
    return f"{prefix}，{reason}: status={status}, {debug}"


def request_with_local_retry(session: requests.Session, method: str, url: str, retry_attempts: int = 3, **kwargs):
    """Request with bounded transport/temporary-status retry.

    POST requests are retried only for temporary transport and gateway-unavailable
    responses. This keeps the protocol resilient without blindly replaying
    every application-level failure.
    """
    last_error = ""
    method_name = str(method or "GET").upper()
    retryable_statuses = {408, 425, 500, 502, 503, 504}
    if method_name not in {"GET", "HEAD", "OPTIONS"}:
        retryable_statuses.discard(500)
    attempts = max(1, retry_attempts)
    runtime = current_runtime_settings()
    request_kwargs = dict(kwargs)
    explicit_timeout = "timeout" in request_kwargs
    for attempt in range(attempts):
        if runtime.expired():
            return None, "protocol_account_timeout"
        if not explicit_timeout:
            # Recalculate after each retry so the account deadline still
            # bounds a slow proxy connection on later attempts.
            request_kwargs["timeout"] = runtime.transport_timeout_for(
                runtime.request_timeout
            )
        try:
            response = session.request(method_name, url, **request_kwargs)
            status = int(getattr(response, "status_code", 0) or 0)
            if status == 429:
                raw_wait = str(getattr(response, "headers", {}).get("retry-after") or "").strip()
                try:
                    wait = float(raw_wait) if raw_wait.isdigit() else max(0, parsedate_to_datetime(raw_wait).timestamp()-time.time()) if raw_wait else 30
                except (TypeError, ValueError, OverflowError):
                    wait = 30
                return response, f"rate_limit_exceeded retry_after={math.ceil(max(0, wait))}"
            should_retry = status in retryable_statuses and attempt + 1 < attempts
            if not should_retry:
                return response, ""
            retry_after = 0.0
            try:
                raw_retry_after = str(getattr(response, "headers", {}).get("retry-after") or "").strip()
                if raw_retry_after.isdigit():
                    retry_after = float(raw_retry_after)
                elif raw_retry_after:
                    retry_after = max(0.0, (parsedate_to_datetime(raw_retry_after).timestamp() - time.time()))
            except Exception:
                retry_after = 0.0
            time.sleep(min(8.0, max(0.25, retry_after or (0.5 * (2 ** attempt)))))
        except Exception as error:
            last_error = str(error)
            if is_proxy_transport_error(last_error):
                return None, last_error
            if attempt + 1 >= attempts:
                break
            time.sleep(min(4.0, 0.5 * (2 ** attempt)))
    return None, last_error


def validate_otp(
    session: requests.Session,
    device_id: str,
    code: str,
    fingerprint: dict[str, str] | None = None,
    diagnostic: Callable[[str], None] | None = None,
    allow_sentinel_retry: bool = True,
):
    headers = _header_fingerprint(common_headers, fingerprint)
    headers["referer"] = f"{auth_base}/email-verification"
    headers["oai-device-id"] = device_id
    headers["x-access-flow-invocation-id"] = str(uuid.uuid4())
    headers.update(_make_trace_headers())
    sentinel_error = ""
    if allow_sentinel_retry:
        try:
            headers.update(
                _build_sentinel_headers(
                    session,
                    device_id,
                    "email_otp_validate",
                    fingerprint,
                    diagnostic,
                )
            )
        except Exception as error:
            sentinel_error = f"sentinel_prepare_failed: {str(error)[:200]}"
            if diagnostic:
                diagnostic(sentinel_error)
    resp, error = request_with_local_retry(session, "post", f"{auth_base}/api/accounts/email-otp/validate", json={"code": code}, headers=headers, verify=_tls_verify())
    if not allow_sentinel_retry:
        return resp, error
    if resp is not None and resp.status_code == 200:
        return resp, ""
    # A wrong/expired code, exhausted attempts or an invalid auth transaction
    # cannot be fixed by submitting the same code with new Sentinel headers.
    # In particular, a second wrong-code POST consumes another check attempt.
    failure = _response_json(resp) if resp is not None else {}
    failure_detail = failure.get("error") if isinstance(failure, dict) else None
    sentinel_rejected = (
        isinstance(failure_detail, dict)
        and "sentinel" in (
            str(failure_detail.get("code") or "")
            + " " + str(failure_detail.get("message") or "")
        ).lower()
    )
    if (
        resp is None
        or resp.status_code not in {400, 401, 403}
        or not sentinel_rejected
    ):
        return resp, error
    try:
        headers.update(
            _build_sentinel_headers(
                session,
                device_id,
                "email_otp_validate",
                fingerprint,
                diagnostic,
            )
        )
    except Exception as retry_error:
        return resp, error or sentinel_error or f"sentinel_retry_failed: {str(retry_error)[:200]}"
    resp, error = request_with_local_retry(session, "post", f"{auth_base}/api/accounts/email-otp/validate", json={"code": code}, headers=headers, verify=_tls_verify())
    return resp, error


def extract_oauth_callback_params_from_url(url: str) -> dict[str, str] | None:
    if not url:
        return None
    try:
        params = parse_qs(urlparse(url).query)
    except Exception:
        return None
    code = str((params.get("code") or [""])[0]).strip()
    if not code:
        return None
    return {"code": code, "state": str((params.get("state") or [""])[0]).strip(), "scope": str((params.get("scope") or [""])[0]).strip()}


def _callback_state_matches(callback: dict[str, str] | None, expected_state: str = "") -> bool:
    """Validate OAuth state when both sides provide it.

    Some consent redirects omit state, so absence remains compatible while an
    explicit mismatch is rejected before token exchange.
    """
    expected = str(expected_state or "").strip()
    actual = str((callback or {}).get("state") or "").strip()
    return not expected or not actual or secrets.compare_digest(expected, actual)


def _absolute_auth_url(url: str) -> str:
    value = str(url or "").strip()
    if value.startswith("/"):
        return f"{auth_base}{value}"
    return value


def _safe_url_for_log(url: str) -> str:
    value = str(url or "").strip()
    if not value:
        return "-"
    try:
        parsed = urlparse(value)
    except Exception:
        return value[:160]
    if parsed.scheme and parsed.netloc:
        return f"{parsed.netloc}{parsed.path}"[:160]
    return parsed.path[:160] if parsed.path else value[:160]


def _workspace_id_from_consent_html(html_text: str) -> str:
    """Extract the workspace selected by the Codex consent page payload."""
    text = str(html_text or "").replace('\\"', '"')
    for pattern in (
        r'workspaces".{0,1600}?"id","([0-9a-fA-F-]{36})"',
        r'"workspace_id"\s*:\s*"([0-9a-fA-F-]{36})"',
        r'"workspaceId"\s*:\s*"([0-9a-fA-F-]{36})"',
    ):
        match = re.search(pattern, text, re.DOTALL)
        if match:
            return match.group(1)
    return ""


def _auth_error_details_from_url(url: str) -> dict[str, str]:
    """Decode the error code embedded in Auth API redirect URLs."""
    try:
        parsed = urlparse(str(url or ""))
    except Exception:
        return {}
    host = parsed.netloc.lower()
    path = parsed.path.rstrip("/").lower()
    if not (
        (host == "auth.openai.com" and path == "/error")
        or (host == "chatgpt.com" and path == "/auth/error")
    ):
        return {}
    query = parse_qs(parsed.query, keep_blank_values=True)
    direct = str((query.get("error") or [""])[0]).strip().lower()
    details = {
        "code": re.sub(r"[^a-z0-9_]+", "_", direct).strip("_") or "unknown",
        "request_id": "",
    }
    payload = str((query.get("payload") or [""])[0]).strip()
    if not payload:
        return details
    try:
        payload += "=" * (-len(payload) % 4)
        decoded = json.loads(base64.b64decode(payload).decode("utf-8"))
    except Exception:
        return details
    if not isinstance(decoded, dict):
        return details
    code = str(decoded.get("errorCode") or decoded.get("error_code") or "").strip().lower()
    request_id = str(decoded.get("requestId") or decoded.get("request_id") or "").strip()
    if code:
        details["code"] = re.sub(r"[^a-z0-9_]+", "_", code).strip("_") or "unknown"
    details["request_id"] = request_id[:120]
    return details


def _url_path(url: str) -> str:
    value = _absolute_auth_url(url)
    try:
        return urlparse(value).path.rstrip("/") or "/"
    except Exception:
        return ""


def _cookie_values(session) -> dict[str, str]:
    try:
        jar = getattr(session.cookies, "jar", session.cookies)
        return {
            str(getattr(cookie, "name", "") or ""): str(
                getattr(cookie, "value", "") or ""
            )
            for cookie in list(jar)
            if str(getattr(cookie, "name", "") or "")
        }
    except Exception:
        try:
            return {
                str(key): str(value)
                for key, value in session.cookies.get_dict().items()
            }
        except Exception:
            return {}


def _nextauth_session_cookie(session) -> str:
    cookies = _cookie_values(session)
    base = "__Secure-next-auth.session-token"
    if cookies.get(base):
        return cookies[base]
    chunks: list[tuple[int, str]] = []
    for name, value in cookies.items():
        if not name.startswith(base + "."):
            continue
        try:
            index = int(name.rsplit(".", 1)[1])
        except (TypeError, ValueError):
            continue
        chunks.append((index, value))
    return "".join(value for _, value in sorted(chunks))


def _append_exchange_error(errors: list[str] | None, message: str) -> None:
    if errors is not None and message:
        errors.append(message)


def request_platform_oauth_token(
    session: requests.Session,
    code: str,
    code_verifier: str,
    errors: list[str] | None = None,
    fingerprint: dict[str, str] | None = None,
) -> dict | None:
    fp = _browser_fingerprint(fingerprint)
    headers = {
        "accept": "*/*",
        "accept-language": fp["accept_language"],
        "auth0-client": platform_auth0_client,
        "cache-control": "no-cache",
        "content-type": "application/json",
        "origin": platform_base,
        "pragma": "no-cache",
        "priority": "u=1, i",
        "referer": f"{platform_base}/",
        **_client_hint_headers(fp),
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": fp["user_agent"],
    }
    try:
        resp = session.post(
            f"{auth_base}/api/accounts/oauth/token",
            headers=headers,
            json={
                "client_id": platform_oauth_client_id,
                "code_verifier": code_verifier,
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": platform_oauth_redirect_uri,
            },
            verify=_tls_verify(),
            timeout=_oauth_timeout(),
        )
    except Exception as error:
        _append_exchange_error(errors, f"api token 请求异常: {str(error)[:300]}")
        return None
    if resp.status_code != 200:
        _append_exchange_error(errors, f"api token 接口拒绝: status={resp.status_code}, {_response_debug_detail(resp, 500)}")
        return None
    data = _response_json(resp)
    missing = [key for key in ("access_token", "refresh_token") if not data.get(key)]
    if missing:
        _append_exchange_error(errors, f"api token 返回缺少字段: {', '.join(missing)}")
        return None
    return data


def request_platform_oauth_token_legacy(
    session: requests.Session,
    code: str,
    code_verifier: str,
    proxy: str = "",
    errors: list[str] | None = None,
    fresh_session: bool = False,
    fingerprint: dict[str, str] | None = None,
) -> dict | None:
    token_session = create_session(proxy, fingerprint) if fresh_session else session
    resp = None
    try:
        resp = token_session.post(
            f"{auth_base}/oauth/token",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": platform_oauth_redirect_uri,
                "client_id": platform_oauth_client_id,
                "code_verifier": code_verifier,
            },
            verify=_tls_verify(),
            timeout=_oauth_timeout(),
        )
    except Exception as error:
        _append_exchange_error(errors, f"legacy token 请求异常: {str(error)[:300]}")
        return None
    finally:
        if fresh_session:
            try:
                token_session.close()
            except Exception:
                pass
    if resp is None:
        _append_exchange_error(errors, "legacy token 未返回响应")
        return None
    data = _response_json(resp)
    if resp.status_code != 200:
        _append_exchange_error(errors, f"legacy token 接口拒绝: status={resp.status_code}, {_response_debug_detail(resp, 500)}")
        return None
    missing = [key for key in ("access_token", "refresh_token", "id_token") if not data.get(key)]
    if missing:
        _append_exchange_error(errors, f"legacy token 返回缺少字段: {', '.join(missing)}")
        return None
    return data


def extract_callback_via_consent(
    session: requests.Session,
    consent_url: str,
    device_id: str,
    proxy: str = "",
    user_agent_override: str = "",
    fingerprint: dict[str, str] | None = None,
) -> dict[str, str] | None:
    current = _absolute_auth_url(consent_url)
    if not current:
        return None
    fp = _fingerprint_with_user_agent(fingerprint, user_agent_override) if user_agent_override else _browser_fingerprint(fingerprint)
    for _ in range(10):
        headers = _headers_with_clearance(_header_fingerprint(navigate_headers, fp), current, proxy, user_agent_override)
        resp, _error = request_with_local_retry(session, "get", current, headers=headers, verify=_tls_verify(), allow_redirects=False)
        if resp is None:
            return None
        callback = extract_oauth_callback_params_from_url(str(getattr(resp, "url", "") or ""))
        callback = callback or extract_oauth_callback_params_from_url(str(getattr(resp, "headers", {}).get("Location") or ""))
        if callback:
            return callback
        location = str(getattr(resp, "headers", {}).get("Location") or "").strip()
        if getattr(resp, "status_code", 0) not in (301, 302, 303, 307, 308) or not location:
            break
        current = _absolute_auth_url(location)

    raw = session.cookies.get("oai-client-auth-session", domain=".auth.openai.com") or session.cookies.get("oai-client-auth-session")
    if not raw:
        return None
    try:
        first = raw.split(".")[0]
        pad = 4 - len(first) % 4
        if pad != 4:
            first += "=" * pad
        payload = json.loads(base64.urlsafe_b64decode(first))
        workspace_id = payload["workspaces"][0]["id"]
    except Exception:
        return None

    url = f"{auth_base}/api/accounts/workspace/select"
    headers = _header_fingerprint(common_headers, fp)
    headers["referer"] = current
    headers["oai-device-id"] = device_id
    headers.update(_make_trace_headers())
    headers = _headers_with_clearance(headers, url, proxy, user_agent_override)
    ws_resp, _error = request_with_local_retry(session, "post", url, json={"workspace_id": workspace_id}, headers=headers, verify=_tls_verify(), allow_redirects=False)
    if ws_resp is None:
        return None
    callback = extract_oauth_callback_params_from_url(str(getattr(ws_resp, "headers", {}).get("Location") or ""))
    if callback:
        return callback

    ws_data = _response_json(ws_resp)
    orgs = ((ws_data.get("data") or {}).get("orgs") or []) if isinstance(ws_data, dict) else []
    if not orgs:
        return None
    org_id = str((orgs[0] or {}).get("id") or "").strip()
    project_id = str(((orgs[0] or {}).get("projects") or [{}])[0].get("id") or "").strip()
    if not org_id:
        return None
    org_url = f"{auth_base}/api/accounts/organization/select"
    org_headers = _header_fingerprint(common_headers, fp)
    org_headers["referer"] = str(ws_data.get("continue_url") or current)
    org_headers["oai-device-id"] = device_id
    org_headers.update(_make_trace_headers())
    org_headers = _headers_with_clearance(org_headers, org_url, proxy, user_agent_override)
    body = {"org_id": org_id}
    if project_id:
        body["project_id"] = project_id
    org_resp, _error = request_with_local_retry(session, "post", org_url, json=body, headers=org_headers, verify=_tls_verify(), allow_redirects=False)
    if org_resp is None:
        return None
    return extract_oauth_callback_params_from_url(str(getattr(org_resp, "headers", {}).get("Location") or ""))


def exchange_tokens_from_continue_url(
    session: requests.Session,
    device_id: str,
    code_verifier: str,
    continue_url: str,
    proxy: str = "",
    user_agent_override: str = "",
    errors: list[str] | None = None,
    fingerprint: dict[str, str] | None = None,
    expected_state: str = "",
) -> dict | None:
    callback = extract_oauth_callback_params_from_url(continue_url)
    if callback and not _callback_state_matches(callback, expected_state):
        _append_exchange_error(errors, "OAuth callback state 不匹配")
        return None
    fp = _fingerprint_with_user_agent(fingerprint, user_agent_override) if user_agent_override else _browser_fingerprint(fingerprint)
    callback = callback or extract_callback_via_consent(
        session,
        continue_url,
        device_id,
        proxy,
        user_agent_override,
        fp,
    )
    if callback and not _callback_state_matches(callback, expected_state):
        _append_exchange_error(errors, "OAuth consent callback state 不匹配")
        return None
    if not callback:
        url = _absolute_auth_url(continue_url)
        try:
            headers = _headers_with_clearance(_header_fingerprint(navigate_headers, fp), url, proxy, user_agent_override)
            runtime = current_runtime_settings()
            resp = session.get(
                url,
                headers=headers,
                allow_redirects=True,
                verify=_tls_verify(),
                timeout=runtime.transport_timeout_for(runtime.request_timeout),
            )
            callback = extract_oauth_callback_params_from_url(str(getattr(resp, "url", "") or ""))
            if not callback:
                for history in getattr(resp, "history", []) or []:
                    callback = extract_oauth_callback_params_from_url(str(history.headers.get("Location") or ""))
                    if callback:
                        break
            if callback and not _callback_state_matches(callback, expected_state):
                _append_exchange_error(errors, "OAuth redirect callback state 不匹配")
                callback = None
            if not callback:
                _append_exchange_error(
                    errors,
                    f"跟随 continue_url 后仍未拿到 callback: status={getattr(resp, 'status_code', 'unknown')}, final={_safe_url_for_log(str(getattr(resp, 'url', '') or ''))}",
                )
        except Exception as error:
            _append_exchange_error(errors, f"跟随 continue_url 异常: {str(error)[:300]}")
            callback = None
    code = str((callback or {}).get("code") or "").strip()
    if not code:
        _append_exchange_error(errors, f"未拿到 OAuth callback code: continue={_safe_url_for_log(continue_url)}")
        return None
    return request_platform_oauth_token_legacy(session, code, code_verifier, proxy, errors, fresh_session=True, fingerprint=fp)


class SharedPhoneTestCoordinator:
    """Coordinate a deliberate two-account/one-number diagnostic run.

    Both credential logins may run concurrently, but the phone transaction is
    serialized in input order.  Exactly one HeroSMS activation is purchased;
    it is kept open after account 1 succeeds, reset for another SMS, then
    settled once after account 2 reaches a terminal result.
    """

    def __init__(self, sms_config: dict[str, Any]) -> None:
        self.sms_config = {
            key: value
            for key, value in dict(sms_config or {}).items()
            if not str(key).startswith("_shared_phone_")
        }
        self._condition = threading.Condition(threading.RLock())
        self._activation: Any = None
        self._client: Any = None
        self._rented_at_monotonic = 0.0
        self._first_done = False
        self._first_verified = False
        self._first_error = ""
        self._provider_terminal = False
        self._cancel_queued = False
        self._last_event: Callable[[dict[str, Any]], Any] | None = None

    @staticmethod
    def _response_fields(response: Any) -> dict[str, Any]:
        headers = getattr(response, "headers", {}) or {}
        retry_after = str(
            headers.get("Retry-After")
            or headers.get("retry-after")
            or ""
        ).strip()
        text = str(getattr(response, "text", "") or "")
        return {
            "http_status": int(getattr(response, "status_code", 0) or 0),
            "retry_after": retry_after[:80],
            "response": text.replace("\r", " ").replace("\n", " ")[:1_200],
        }

    @staticmethod
    def _emit(
        sink: Callable[[dict[str, Any]], Any] | None,
        event: str,
        **fields: Any,
    ) -> None:
        if not callable(sink):
            return
        try:
            sink({"event": event, "shared_phone_test": True, **fields})
        except Exception:
            pass

    def _activation_fields(self) -> dict[str, Any]:
        activation = self._activation
        client = self._client
        if activation is None:
            return {}
        from hero_sms import COUNTRY_NAMES

        country = str(getattr(activation, "country", "") or "")
        return {
            "activation_id": str(getattr(activation, "activation_id", "") or ""),
            "phone_number": str(getattr(activation, "phone_number", "") or ""),
            "phone_mask": re.sub(
                r"\d(?=\d{4})",
                "*",
                str(getattr(activation, "phone_number", "") or ""),
            ),
            "country": country,
            "country_name": COUNTRY_NAMES.get(country, f"国家 {country}"),
            "price": float(getattr(activation, "price", 0) or 0),
            "currency": str(getattr(activation, "currency", "") or "USD"),
            "service": str(
                getattr(client, "service", "")
                or self.sms_config.get("service")
                or "dr"
            ),
            "attempt": 1,
            "max_attempts": 1,
        }

    def _set_phone_meta(self, registrar: Any) -> None:
        fields = self._activation_fields()
        registrar.phone_verification_meta = {
            "sms_provider": "HeroSMS",
            "sms_price": float(fields.get("price") or 0),
            "sms_currency": str(fields.get("currency") or ""),
            "sms_country": str(fields.get("country") or ""),
            "sms_country_name": str(fields.get("country_name") or ""),
            "sms_service": str(fields.get("service") or ""),
            "sms_activation_id": str(fields.get("activation_id") or ""),
            "sms_phone_number": str(fields.get("phone_number") or ""),
            "sms_verified_at": datetime.now(timezone.utc).isoformat(),
            "phone_status": "verified",
        }

    def abort_slot(self, slot: int, reason: str) -> None:
        """Release account 2 when account 1 fails before reaching the gate."""
        if int(slot or 0) != 1:
            return
        with self._condition:
            if self._first_done:
                return
            self._first_done = True
            self._first_verified = False
            self._first_error = str(reason or "账号 1 未完成手机验证")[:500]
            self._condition.notify_all()

    def _queue_cancel_once(
        self,
        sink: Callable[[dict[str, Any]], Any] | None,
        reason: str,
    ) -> None:
        from hero_sms import MIN_CANCEL_AGE_SECONDS, queue_hero_sms_cancellation

        with self._condition:
            if self._provider_terminal or self._cancel_queued or self._activation is None:
                return
            self._cancel_queued = True
            activation = self._activation
            elapsed = max(0.0, time.monotonic() - self._rented_at_monotonic)
        recycle_after = max(0.0, MIN_CANCEL_AGE_SECONDS - elapsed)
        try:
            queue_hero_sms_cancellation(
                str(activation.activation_id),
                config=self.sms_config,
                eligible_at=time.time() + recycle_after,
                reason=str(reason or "双账号同号测试未完成")[:200],
            )
            self._emit(
                sink,
                "recycle_queued",
                **self._activation_fields(),
                recycle_after_seconds=int(recycle_after + 0.999),
                provider_status="后台回收已排队",
            )
        except Exception as error:  # noqa: BLE001
            self._emit(
                sink,
                "recycle_queue_failed",
                **self._activation_fields(),
                provider_status=str(error)[:220],
            )

    def _finish_once(
        self,
        sink: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        with self._condition:
            if self._provider_terminal or self._activation is None or self._client is None:
                return
            if not self._first_verified:
                needs_cancel = True
                client = None
                activation = None
            else:
                needs_cancel = False
                self._provider_terminal = True
                client = self._client
                activation = self._activation
            event_sink = sink if callable(sink) else self._last_event
        if needs_cancel:
            self._queue_cancel_once(event_sink, "账号 1 未完成绑定")
            return
        try:
            provider_response = client.finish(str(activation.activation_id))
            self._emit(
                event_sink,
                "shared_finalized",
                **self._activation_fields(),
                provider_status=str(provider_response or "")[:120],
                response=str(provider_response or "")[:500],
                display_status="号码激活已完成",
            )
        except Exception as error:  # noqa: BLE001
            self._emit(
                event_sink,
                "shared_finalized",
                **self._activation_fields(),
                provider_status=str(error)[:120],
                response=str(error)[:500],
                display_status="账号已绑定，号码完成状态回写失败",
            )

    def finalize(self) -> None:
        """Settle a still-open activation when a worker exits before slot 2."""
        self._finish_once()

    def complete(
        self,
        registrar: Any,
        continue_url: str,
        index: int,
        slot: int,
        activation_event: Callable[[dict[str, Any]], Any] | None,
        stop_check: Callable[[], bool],
    ) -> str:
        if int(slot or 0) == 1:
            return self._complete_first(
                registrar, continue_url, index, activation_event, stop_check,
            )
        if int(slot or 0) == 2:
            return self._complete_second(
                registrar, continue_url, index, activation_event, stop_check,
            )
        raise RuntimeError("双账号同号测试仅支持第 1、2 个账号")

    def _complete_first(
        self,
        registrar: Any,
        continue_url: str,
        index: int,
        sink: Callable[[dict[str, Any]], Any] | None,
        stop_check: Callable[[], bool],
    ) -> str:
        from hero_sms import HeroSmsClient

        timeout = max(30, min(300, int(self.sms_config.get("timeout") or 90)))
        client = HeroSmsClient(self.sms_config)
        with self._condition:
            self._last_event = sink if callable(sink) else self._last_event
        try:
            step(index, "同号测试：账号 1 正在购买唯一手机号")
            activation = client.rent_number()
            with self._condition:
                self._client = client
                self._activation = activation
                self._rented_at_monotonic = time.monotonic()
            fields = self._activation_fields()
            self._emit(
                sink,
                "rented",
                **fields,
                wait_timeout_seconds=timeout,
                display_status="等待账号 1 绑定",
            )
            self._emit(sink, "shared_waiting_first", **fields)
            send_response = registrar.session.post(
                f"{auth_base}/api/accounts/add-phone/send",
                headers=registrar._phone_headers(continue_url or f"{auth_base}/add-phone"),
                json={"phone_number": activation.phone_number},
                timeout=30,
            )
            send_fields = self._response_fields(send_response)
            self._emit(
                sink,
                "openai_response",
                **fields,
                operation="账号 1 发送手机号",
                **send_fields,
            )
            if send_fields["http_status"] != 200:
                raise RuntimeError(
                    "账号 1 add-phone/send HTTP "
                    f"{send_fields['http_status'] or 'unknown'}"
                    + (f"，Retry-After={send_fields['retry_after']}" if send_fields["retry_after"] else "")
                    + (f"，响应={send_fields['response'][:300]}" if send_fields["response"] else "")
                )
            self._emit(
                sink,
                "waiting_code",
                **fields,
                wait_timeout_seconds=timeout,
                countdown_deadline_at=time.time() + timeout,
                display_status="账号 1 等待短信验证码",
            )

            def progress(payload: dict[str, Any]) -> None:
                self._emit(
                    sink,
                    "wait_progress",
                    **fields,
                    wait_event=str((payload or {}).get("event") or ""),
                    provider_status=str((payload or {}).get("provider_status") or ""),
                    poll_count=int((payload or {}).get("poll_count") or 0),
                    provider_errors=int((payload or {}).get("provider_errors") or 0),
                    display_status="账号 1 等待短信验证码",
                )

            code = client.wait_code(
                str(activation.activation_id),
                timeout=timeout,
                stop_check=stop_check,
                progress=progress,
            )
            if stop_check():
                raise JobCancelled("stop requested")
            if not code:
                raise RuntimeError("账号 1 等待 Hero-SMS 验证码超时")
            validate_response = registrar.session.post(
                f"{auth_base}/api/accounts/phone-otp/validate",
                headers=registrar._phone_headers(f"{auth_base}/phone-verification"),
                json={"code": code},
                timeout=30,
            )
            validate_fields = self._response_fields(validate_response)
            self._emit(
                sink,
                "openai_response",
                **fields,
                operation="账号 1 校验验证码",
                **validate_fields,
            )
            if validate_fields["http_status"] != 200:
                raise RuntimeError(
                    "账号 1 phone-otp/validate HTTP "
                    f"{validate_fields['http_status'] or 'unknown'}"
                    + (f"，响应={validate_fields['response'][:300]}" if validate_fields["response"] else "")
                )
            self._set_phone_meta(registrar)
            with self._condition:
                self._first_verified = True
                self._first_done = True
                self._first_error = ""
                self._condition.notify_all()
            self._emit(
                sink,
                "finished",
                **fields,
                verified_at=datetime.now(timezone.utc).isoformat(),
                display_status="账号 1 已绑定，等待账号 2",
            )
            self._emit(sink, "shared_waiting_second", **fields)
            result = _response_json(validate_response)
            next_url, _page_type = _auth_step_details(result)
            return next_url
        except BaseException as error:
            with self._condition:
                self._first_done = True
                self._first_verified = False
                self._first_error = str(error)[:500]
                self._condition.notify_all()
            self._queue_cancel_once(sink, "账号 1 手机绑定失败")
            raise

    def _complete_second(
        self,
        registrar: Any,
        continue_url: str,
        index: int,
        sink: Callable[[dict[str, Any]], Any] | None,
        stop_check: Callable[[], bool],
    ) -> str:
        timeout = max(30, min(300, int(self.sms_config.get("timeout") or 90)))
        deadline = time.monotonic() + max(360.0, timeout + 180.0)
        with self._condition:
            self._last_event = sink if callable(sink) else self._last_event
            while not self._first_done and not stop_check():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(min(0.5, remaining))
            if stop_check():
                raise JobCancelled("stop requested")
            if not self._first_done:
                raise RuntimeError("账号 2 等待账号 1 手机绑定超时")
            if not self._first_verified or self._activation is None or self._client is None:
                raise RuntimeError(
                    "账号 2 未执行同号绑定：账号 1 失败 - "
                    + (self._first_error or "未完成手机验证")
                )
            activation = self._activation
            client = self._client
        fields = self._activation_fields()
        self._emit(
            sink,
            "shared_second_sending",
            **fields,
            display_status="正在尝试绑定账号 2",
        )
        try:
            reset_response = client.set_status(str(activation.activation_id), 3)
            self._emit(
                sink,
                "provider_response",
                **fields,
                operation="HeroSMS 准备接收第 2 条短信",
                provider_status=str(reset_response or "")[:120],
                response=str(reset_response or "")[:500],
            )
            send_response = registrar.session.post(
                f"{auth_base}/api/accounts/add-phone/send",
                headers=registrar._phone_headers(continue_url or f"{auth_base}/add-phone"),
                json={"phone_number": activation.phone_number},
                timeout=30,
            )
            send_fields = self._response_fields(send_response)
            self._emit(
                sink,
                "openai_response",
                **fields,
                operation="账号 2 使用同号发送手机号",
                **send_fields,
            )
            if send_fields["http_status"] != 200:
                raise RuntimeError(
                    "账号 2 同号提交被拒绝：add-phone/send HTTP "
                    f"{send_fields['http_status'] or 'unknown'}"
                    + (f"，Retry-After={send_fields['retry_after']}" if send_fields["retry_after"] else "")
                    + (f"，响应={send_fields['response'][:300]}" if send_fields["response"] else "")
                )
            self._emit(
                sink,
                "waiting_code",
                **fields,
                wait_timeout_seconds=timeout,
                countdown_deadline_at=time.time() + timeout,
                display_status="账号 2 等待短信验证码",
            )

            def progress(payload: dict[str, Any]) -> None:
                self._emit(
                    sink,
                    "wait_progress",
                    **fields,
                    wait_event=str((payload or {}).get("event") or ""),
                    provider_status=str((payload or {}).get("provider_status") or ""),
                    poll_count=int((payload or {}).get("poll_count") or 0),
                    provider_errors=int((payload or {}).get("provider_errors") or 0),
                    display_status="账号 2 等待短信验证码",
                )

            code = client.wait_code(
                str(activation.activation_id),
                timeout=timeout,
                stop_check=stop_check,
                progress=progress,
            )
            if stop_check():
                raise JobCancelled("stop requested")
            if not code:
                raise RuntimeError("账号 2 等待 Hero-SMS 第 2 条验证码超时")
            validate_response = registrar.session.post(
                f"{auth_base}/api/accounts/phone-otp/validate",
                headers=registrar._phone_headers(f"{auth_base}/phone-verification"),
                json={"code": code},
                timeout=30,
            )
            validate_fields = self._response_fields(validate_response)
            self._emit(
                sink,
                "openai_response",
                **fields,
                operation="账号 2 校验验证码",
                **validate_fields,
            )
            if validate_fields["http_status"] != 200:
                raise RuntimeError(
                    "账号 2 phone-otp/validate HTTP "
                    f"{validate_fields['http_status'] or 'unknown'}"
                    + (f"，Retry-After={validate_fields['retry_after']}" if validate_fields["retry_after"] else "")
                    + (f"，响应={validate_fields['response'][:300]}" if validate_fields["response"] else "")
                )
            self._set_phone_meta(registrar)
            self._emit(
                sink,
                "finished",
                **fields,
                verified_at=datetime.now(timezone.utc).isoformat(),
                display_status="两个账号均已完成同号绑定",
            )
            result = _response_json(validate_response)
            next_url, _page_type = _auth_step_details(result)
            return next_url
        finally:
            # Account 1 is already verified, so this activation is chargeable.
            # Finish it once even when account 2 is rejected immediately.
            self._finish_once(sink)


class PlatformRegistrar:
    def __init__(
        self,
        proxy: str = "",
        *,
        fingerprint: dict[str, Any] | None = None,
        device_id: str = "",
    ) -> None:
        self.proxy = str(proxy or "").strip()
        self.fingerprint = (
            _complete_browser_fingerprint(fingerprint)
            if isinstance(fingerprint, dict) and fingerprint
            else _make_browser_fingerprint(self.proxy)
        )
        self.session = create_session(self.proxy, self.fingerprint)
        self.clearance_user_agent = ""
        self.clearance_failure_reason = ""
        self.device_id = str(device_id or uuid.uuid4())
        self.code_verifier = ""
        self.platform_auth_code = ""
        self.authorization_state = ""
        self.authorization_nonce = ""
        self.network_exit: dict[str, Any] = {}
        self.phone_verification_meta: dict[str, Any] = {}
        self._network_exit_observed = False
        self._sync_session_identity()

    def close(self) -> None:
        self.session.close()

    def log_network_exit(self, index: int) -> None:
        if getattr(self, "_network_exit_logged", False):
            return
        self._network_exit_logged = True
        if not current_runtime_settings().observe_proxy_exit:
            self.network_exit = {"ok": False, "ip": "", "country": "", "country_name": "", "error": "成功后再记录出口"}
            step(index, "省流量：跳过注册前出口探测，成功后再记录", network_exit=dict(self.network_exit))
            return
        runtime = current_runtime_settings()
        facts = observe_session_exit(
            self.session,
            timeout=2.5 if runtime.economy_mode else 8.0,
            verify=_tls_verify(),
        )
        self.network_exit = exit_observation_fields(facts)["network_exit"]
        self._network_exit_observed = bool(facts.get("ok"))
        cfg = _PROXY_CONFIG.get()
        text = format_exit_observation(facts, self.proxy, cfg)
        email = str(_FIXED_EMAIL.get() or "").strip()
        if email:
            text += f" · 邮箱={email}"
        step(index, text, **exit_observation_fields(facts))

    def ensure_success_network_exit(self, index: int) -> dict[str, Any]:
        """Keep one successful-attempt exit sample for the saved account row."""
        if not self._network_exit_observed:
            runtime = current_runtime_settings()
            facts = observe_session_exit(
                self.session,
                timeout=2.5 if runtime.economy_mode else 8.0,
                verify=_tls_verify(),
            )
            self.network_exit = exit_observation_fields(facts)["network_exit"]
            self._network_exit_observed = True
            step(
                index,
                "注册成功线路出口补记 · "
                + format_exit_observation(facts, self.proxy, _PROXY_CONFIG.get()),
                network_exit=dict(self.network_exit),
            )
        return dict(self.network_exit)

    def _sync_session_identity(self) -> None:
        """Keep the HTTP session identity aligned with the current profile."""
        fp = _browser_fingerprint(self.fingerprint)
        try:
            if hasattr(self.session, "impersonate"):
                self.session.impersonate = fp["impersonate"]
            self.session.headers.update(
                {
                    "user-agent": fp["user_agent"],
                    "accept-language": fp["accept_language"],
                    "oai-device-id": self.device_id,
                }
            )
            for key in tuple(self.session.headers):
                if str(key).lower().startswith("sec-ch-"):
                    self.session.headers.pop(key, None)
            self.session.headers.update(_client_hint_headers(fp))
        except Exception:
            pass

    @staticmethod
    def _diagnostic(index: int, message: str) -> None:
        step(index, f"[协议诊断] {message}")

    def _log_identity(self, index: int) -> None:
        fp = _browser_fingerprint(self.fingerprint)
        self._diagnostic(
            index,
            "TLS/HTTP 指纹 "
            f"impersonate={fp['impersonate']} firefox={fp['full_version']} "
            f"platform=Windows/{fp['platform_version']} language={fp['accept_language']}",
        )
        self._diagnostic(index, f"User-Agent={fp['user_agent']}")
        self._diagnostic(index, f"sec-ch-ua={fp['sec_ch_ua']}")
        self._diagnostic(index, f"设备标识 oai-did={self.device_id}")
        self._diagnostic(
            index,
            f"设备画像 profile={fp.get('profile_id')} screen={fp.get('screen')} "
            f"cpu={fp.get('hardware_concurrency')} memory={fp.get('device_memory')} "
            f"locale={fp.get('locale')} tz={fp.get('timezone')} "
            f"offset={fp.get('timezone_offset_min')} webgl={fp.get('webgl_vendor')} "
            f"sentinel_sid={fp.get('sentinel_sid')}",
        )
        self._diagnostic(
            index,
            f"代理配置国家 country={_proxy_country_code(self.proxy)} "
            f"proxy={proxy_brief(self.proxy) if self.proxy else 'direct'}",
        )

    def _navigate_headers(self, referer: str = "") -> dict[str, str]:
        headers = _header_fingerprint(navigate_headers, self.fingerprint)
        if referer:
            headers["referer"] = referer
        return headers

    def _json_headers(self, referer: str) -> dict[str, str]:
        headers = _header_fingerprint(common_headers, self.fingerprint)
        headers["referer"] = referer
        headers["oai-device-id"] = self.device_id
        headers.update(_make_trace_headers())
        return headers

    def _phone_headers(self, referer: str) -> dict[str, str]:
        headers = self._json_headers(referer)
        headers.update({
            "accept": "application/json",
            "content-type": "application/json",
            "origin": auth_base,
        })
        return headers

    def _complete_add_phone(self, continue_url: str, index: int) -> str:
        """Complete an official add-phone challenge through HeroSMS."""
        from hero_sms import (
            COUNTRY_NAMES,
            MIN_CANCEL_AGE_SECONDS,
            HeroSmsClient,
            queue_hero_sms_cancellation,
        )

        sms_config = dict(_SMS_CONFIG.get() or {})
        if not bool(sms_config.get("enabled")):
            raise RuntimeError("phone_verification_required: 接码功能未启用")
        if not str(sms_config.get("api_key") or "").strip():
            raise RuntimeError("phone_verification_required: Hero-SMS API Key 未配置")
        shared_coordinator = sms_config.get("_shared_phone_coordinator")
        shared_slot = int(sms_config.get("_shared_phone_slot") or 0)
        if shared_coordinator is not None and callable(
            getattr(shared_coordinator, "complete", None)
        ):
            return shared_coordinator.complete(
                self,
                continue_url,
                index,
                shared_slot,
                _SMS_ACTIVATION_EVENT.get(),
                _STOP_CHECK.get(),
            )
        # Code wait time is operator-controlled and independent from refund
        # timing.  Expired numbers enter the background recycler, which waits
        # for HeroSMS's two-minute cancellation boundary without blocking the
        # next phone attempt.
        timeout = max(30, min(300, int(sms_config.get("timeout") or 90)))
        attempts = max(1, min(10, int(sms_config.get("max_attempts") or 3)))
        prewarm_pool = sms_config.get("_prewarm_pool")
        recycler_config = {
            key: value
            for key, value in sms_config.items()
            if not str(key).startswith("_")
        }
        last_error: BaseException | None = None
        attempt_failures: list[str] = []

        for attempt in range(1, attempts + 1):
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")
            rent_guard = _SMS_RENT_GUARD.get()
            if callable(rent_guard) and not rent_guard(
                {"attempt": attempt, "max_attempts": attempts, "provider": "HeroSMS"}
            ):
                raise RuntimeError("手机接码租号预算已用尽")
            client = HeroSmsClient(sms_config)
            activation = None
            activation_rented_at = 0.0
            activation_rented_at_epoch = 0.0
            activation_ready_at_epoch = 0.0
            activation_prewarmed = False

            def cancel_unused_activation(reason: str) -> tuple[bool, str]:
                """Queue one unused number for recycling without blocking a new rental."""
                if activation is None:
                    return True, ""
                activation_event = _SMS_ACTIVATION_EVENT.get()
                elapsed = max(0.0, time.monotonic() - activation_rented_at)
                recycle_after = max(0.0, MIN_CANCEL_AGE_SECONDS - elapsed)
                eligible_at = time.time() + recycle_after
                if activation_prewarmed and recycle_after <= 0:
                    def cancel_progress(payload: dict[str, Any]) -> None:
                        if not callable(activation_event):
                            return
                        activation_event({
                            "event": "cancelling",
                            "cancel_event": str((payload or {}).get("event") or ""),
                            "activation_id": activation.activation_id,
                            "provider": "HeroSMS",
                            "phone_number": activation.phone_number,
                            "phone_mask": re.sub(
                                r"\d(?=\d{4})", "*", activation.phone_number,
                            ),
                            "attempt": attempt,
                            "max_attempts": attempts,
                            "remaining_seconds": int(
                                (payload or {}).get("remaining_seconds") or 0
                            ),
                            "cancel_attempts": int(
                                (payload or {}).get("cancel_attempts") or 0
                            ),
                            "provider_errors": int(
                                (payload or {}).get("provider_errors") or 0
                            ),
                            "provider_status": str(
                                (payload or {}).get("provider_status") or ""
                            ),
                        })

                    try:
                        cancel_result = client.cancel_and_confirm(
                            activation.activation_id,
                            rented_at=activation_rented_at,
                            confirmation_timeout=5.0,
                            progress=cancel_progress,
                        )
                        if bool(cancel_result.get("cancelled")):
                            if callable(activation_event):
                                activation_event({
                                    "event": "cancelled",
                                    "activation_id": activation.activation_id,
                                    "provider": "HeroSMS",
                                    "phone_number": activation.phone_number,
                                    "phone_mask": re.sub(
                                        r"\d(?=\d{4})", "*", activation.phone_number,
                                    ),
                                    "attempt": attempt,
                                    "max_attempts": attempts,
                                    "provider_status": str(
                                        cancel_result.get("response") or "ACCESS_CANCEL"
                                    )[:120],
                                })
                            step(
                                index,
                                "Hero-SMS 预热号码已确认取消，正在立即换号",
                                "yellow",
                            )
                            return True, ""
                    except Exception as immediate_cancel_error:  # noqa: BLE001
                        detail = str(immediate_cancel_error)[:220]
                        if callable(activation_event):
                            activation_event({
                                "event": "cancel_failed",
                                "activation_id": activation.activation_id,
                                "provider": "HeroSMS",
                                "phone_number": activation.phone_number,
                                "phone_mask": re.sub(
                                    r"\d(?=\d{4})", "*", activation.phone_number,
                                ),
                                "attempt": attempt,
                                "max_attempts": attempts,
                                "provider_status": detail,
                                "display_status": (
                                    "预热号码即时取消尚未确认，已转后台继续核实"
                                ),
                            })
                try:
                    queue_hero_sms_cancellation(
                        activation.activation_id,
                        config=recycler_config,
                        eligible_at=eligible_at,
                        reason=reason,
                    )
                except Exception as cancel_error:  # noqa: BLE001
                    detail = str(cancel_error)[:220]
                    if callable(activation_event):
                        activation_event({
                            "event": "recycle_queue_failed",
                            "activation_id": activation.activation_id,
                            "provider": "HeroSMS",
                            "attempt": attempt,
                            "max_attempts": attempts,
                            "provider_status": detail,
                        })
                    step(
                        index,
                        f"Hero-SMS 旧号码未能进入回收队列：{detail}",
                        "red",
                    )
                    return False, detail
                if callable(activation_event):
                    activation_event({
                        "event": "recycle_queued",
                        "activation_id": activation.activation_id,
                        "provider": "HeroSMS",
                        "phone_mask": re.sub(r"\d(?=\d{4})", "*", activation.phone_number),
                        "attempt": attempt,
                        "max_attempts": attempts,
                        "recycle_after_seconds": int(recycle_after + 0.999),
                        "recycle_eligible_at": eligible_at,
                        "provider_status": "后台回收已排队",
                    })
                step(
                    index,
                    f"Hero-SMS 未收到验证码，旧号码已进入后台回收队列（{reason}）",
                    "yellow",
                )
                return True, ""

            try:
                activation_event = _SMS_ACTIVATION_EVENT.get()
                if prewarm_pool is not None and callable(
                    getattr(prewarm_pool, "acquire", None)
                ):
                    step(
                        index,
                        f"手机验证：等待安全预热号码（{attempt}/{attempts}）",
                    )

                    def prewarm_progress(payload: dict[str, Any]) -> None:
                        if callable(activation_event):
                            activation_event({
                                **dict(payload or {}),
                                "attempt": attempt,
                                "max_attempts": attempts,
                                "provider": "HeroSMS",
                            })

                    lease = prewarm_pool.acquire(
                        stop_check=_STOP_CHECK.get(),
                        progress=prewarm_progress,
                    )
                    if _STOP_CHECK.get()():
                        raise JobCancelled("stop requested")
                    activation = lease.activation
                    activation_rented_at = float(lease.rented_at_monotonic)
                    activation_rented_at_epoch = float(lease.rented_at_epoch)
                    activation_ready_at_epoch = float(lease.ready_at_epoch)
                    activation_prewarmed = True
                    step(index, "安全预热号码已成熟，开始提交手机号")
                else:
                    step(index, f"手机验证：正在从 Hero-SMS 租号（{attempt}/{attempts}）")
                    activation = client.rent_number()
                    activation_rented_at = time.monotonic()
                    activation_rented_at_epoch = time.time()
                if callable(activation_event):
                    activation_event({
                        "event": "rented",
                        "activation_id": activation.activation_id,
                        "provider": "HeroSMS",
                        "phone_number": activation.phone_number,
                        "price": float(activation.price or 0),
                        "currency": str(activation.currency or ""),
                        "country": str(activation.country or ""),
                        "phone_mask": re.sub(r"\d(?=\d{4})", "*", activation.phone_number),
                        "attempt": attempt,
                        "max_attempts": attempts,
                        "wait_timeout_seconds": timeout,
                        "prewarmed": activation_prewarmed,
                        "rented_at_epoch": activation_rented_at_epoch,
                        "ready_at_epoch": activation_ready_at_epoch,
                        "estimated_expires_at_epoch": (
                            activation_rented_at_epoch + 20 * 60
                            if activation_rented_at_epoch > 0 else 0
                        ),
                    })
                send_response = self.session.post(
                    f"{auth_base}/api/accounts/add-phone/send",
                    headers=self._phone_headers(continue_url or f"{auth_base}/add-phone"),
                    json={"phone_number": activation.phone_number},
                    timeout=30,
                )
                if callable(activation_event):
                    activation_event({
                        "event": "openai_response",
                        "activation_id": activation.activation_id,
                        "provider": "HeroSMS",
                        "operation": "发送手机号",
                        "phone_number": activation.phone_number,
                        "phone_mask": re.sub(r"\d(?=\d{4})", "*", activation.phone_number),
                        **SharedPhoneTestCoordinator._response_fields(send_response),
                    })
                if int(getattr(send_response, "status_code", 0) or 0) != 200:
                    raise RuntimeError(
                        f"add-phone/send HTTP {getattr(send_response, 'status_code', 'unknown')}"
                    )

                def resend() -> None:
                    self.session.post(
                        f"{auth_base}/api/accounts/phone-otp/resend",
                        headers=self._phone_headers(f"{auth_base}/phone-verification"),
                        timeout=30,
                    )

                masked = re.sub(r"\d(?=\d{4})", "*", activation.phone_number)
                step(index, f"手机验证码已发送至 {masked}，等待 Hero-SMS 收码")
                if callable(activation_event):
                    activation_event({
                        "event": "waiting_code",
                        "activation_id": activation.activation_id,
                        "provider": "HeroSMS",
                        "phone_mask": masked,
                        "attempt": attempt,
                        "max_attempts": attempts,
                        "wait_timeout_seconds": timeout,
                        "countdown_deadline_at": time.time() + timeout,
                    })

                def wait_progress(payload: dict[str, Any]) -> None:
                    if not callable(activation_event):
                        return
                    activation_event({
                        **dict(payload or {}),
                        "event": "wait_progress",
                        "wait_event": str((payload or {}).get("event") or ""),
                        "activation_id": activation.activation_id,
                        "provider": "HeroSMS",
                        "phone_mask": masked,
                        "attempt": attempt,
                        "max_attempts": attempts,
                        "wait_timeout_seconds": timeout,
                    })

                code = client.wait_code(
                    activation.activation_id,
                    timeout=timeout,
                    # Short waits intentionally use one SMS only. A resend in a
                    # 30-second window can create a second delayed message after
                    # the operator has already switched numbers.
                    resend=None if timeout <= 60 else resend,
                    stop_check=_STOP_CHECK.get(),
                    progress=wait_progress,
                )
                if _STOP_CHECK.get()():
                    raise JobCancelled("stop requested")
                if not code:
                    diagnostic = dict(client.last_wait_diagnostic or {})
                    provider_status = str(
                        diagnostic.get("last_status") or "STATUS_WAIT_CODE"
                    )[:80]
                    raise RuntimeError(
                        "Hero-SMS 手机验证码等待超时"
                        f"（平台状态={provider_status}，轮询={int(diagnostic.get('poll_count') or 0)}，"
                        f"已补发={'是' if diagnostic.get('resent') else '否'}）"
                    )
                validate_response = self.session.post(
                    f"{auth_base}/api/accounts/phone-otp/validate",
                    headers=self._phone_headers(f"{auth_base}/phone-verification"),
                    json={"code": code},
                    timeout=30,
                )
                if callable(activation_event):
                    activation_event({
                        "event": "openai_response",
                        "activation_id": activation.activation_id,
                        "provider": "HeroSMS",
                        "operation": "校验手机验证码",
                        "phone_number": activation.phone_number,
                        "phone_mask": re.sub(r"\d(?=\d{4})", "*", activation.phone_number),
                        **SharedPhoneTestCoordinator._response_fields(validate_response),
                    })
                if int(getattr(validate_response, "status_code", 0) or 0) != 200:
                    raise RuntimeError(
                        f"phone-otp/validate HTTP {getattr(validate_response, 'status_code', 'unknown')}"
                    )
                # OpenAI has already accepted the OTP at this boundary.  A
                # transient provider failure while marking the rental complete
                # must not turn a verified account into a failure or rent a
                # second number. Provider settlement remains best-effort.
                try:
                    finish_response = client.finish(activation.activation_id)
                    if callable(activation_event):
                        activation_event({
                            "event": "provider_response",
                            "activation_id": activation.activation_id,
                            "provider": "HeroSMS",
                            "operation": "号码激活完成",
                            "phone_number": activation.phone_number,
                            "provider_status": str(finish_response or "")[:120],
                            "response": str(finish_response or "")[:500],
                        })
                except Exception as finish_error:
                    step(
                        index,
                        "手机验证码已验证；Hero-SMS 完成状态回写失败，"
                        f"不再换号：{type(finish_error).__name__}",
                        "yellow",
                    )
                if callable(activation_event):
                    activation_event({
                        "event": "finished",
                        "activation_id": activation.activation_id,
                        "provider": "HeroSMS",
                        "phone_number": activation.phone_number,
                        "phone_mask": masked,
                        "attempt": attempt,
                        "max_attempts": attempts,
                        "country": str(activation.country or ""),
                        "country_name": COUNTRY_NAMES.get(
                            str(activation.country or ""),
                            f"国家 {activation.country}",
                        ),
                        "price": float(activation.price or 0),
                        "currency": str(activation.currency or ""),
                        "service": str(
                            getattr(client, "service", "")
                            or sms_config.get("service")
                            or ""
                        ),
                        "verified_at": datetime.now(timezone.utc).isoformat(),
                    })
                self.phone_verification_meta = {
                    "sms_provider": "HeroSMS",
                    "sms_price": float(activation.price or 0),
                    "sms_currency": str(activation.currency or ""),
                    "sms_country": str(activation.country or ""),
                    "sms_country_name": COUNTRY_NAMES.get(
                        str(activation.country or ""),
                        f"国家 {activation.country}",
                    ),
                    "sms_service": str(
                        getattr(client, "service", "")
                        or sms_config.get("service")
                        or ""
                    ),
                    "sms_activation_id": str(activation.activation_id or ""),
                    "sms_phone_number": str(activation.phone_number or ""),
                    "sms_verified_at": datetime.now(timezone.utc).isoformat(),
                    "phone_status": "verified",
                }
                result = _response_json(validate_response)
                next_url, _page_type = _auth_step_details(result)
                cost = (
                    f"，花费 {activation.price:g} {activation.currency}"
                    if activation.price > 0 and activation.currency else ""
                )
                step(index, f"Hero-SMS 手机接码验证完成{cost}", "green")
                return next_url
            except JobCancelled as cancelled_error:
                if activation is not None:
                    cancelled, cancel_error = cancel_unused_activation("任务停止")
                    if not cancelled:
                        raise RuntimeError(
                            "任务已停止，但 Hero-SMS 旧号码未能进入回收队列："
                            f"{cancel_error}"
                        ) from cancelled_error
                raise
            except Exception as error:  # noqa: BLE001
                last_error = error
                failure = str(error)[:180]
                if activation is not None:
                    cancelled, cancel_error = cancel_unused_activation("未收到可用验证码")
                    if not cancelled:
                        attempt_failures.append(
                            f"{attempt}/{attempts}：{failure}；号码回收排队失败：{cancel_error[:120]}"
                        )
                        break
                    failure = f"{failure}；号码已进入后台回收队列"
                attempt_failures.append(f"{attempt}/{attempts}：{failure}")
                step(index, f"Hero-SMS 接码失败，旧号后台回收并立即准备换号：{str(error)[:120]}", "yellow")
        detail = "；".join(attempt_failures[-attempts:]) or str(last_error or "未知原因")
        raise RuntimeError(f"Hero-SMS 接码已用尽 {attempts} 次尝试：{detail}")

    def confirm_phone_requirement_after_login(
        self,
        email: str,
        password: str,
        index: int,
    ) -> tuple[str, dict[str, Any]]:
        """Check the Codex OAuth phone gate after a successful account login."""
        del email, password
        step(index, "登录成功，开始 Codex 授权并检查手机接码")
        return self._complete_codex_phone_authorization(index)

    def _follow_codex_authorization(
        self,
        start_url: str,
        index: int,
    ) -> tuple[dict[str, str] | None, str]:
        """Follow Codex OAuth without consuming the localhost callback."""
        current = str(start_url or "").strip()
        chose_account = False
        for _ in range(12):
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")
            callback = extract_oauth_callback_params_from_url(current)
            if callback:
                return callback, current
            headers = _headers_with_clearance(
                self._navigate_headers(f"{chatgpt_base}/"),
                current,
                self.proxy,
                self.clearance_user_agent,
            )
            response, error = request_with_local_retry(
                self.session,
                "get",
                current,
                retry_attempts=3,
                headers=headers,
                allow_redirects=False,
                verify=_tls_verify(),
            )
            if _is_cloudflare_challenge(response):
                bundle = self._refresh_cloudflare_clearance(current, index)
                if bundle is None:
                    raise RuntimeError(
                        _cloudflare_block_message(
                            response,
                            reason=self.clearance_failure_reason,
                        )
                    )
                continue
            if response is None:
                raise RuntimeError(error or "Codex OAuth 授权请求无响应")
            response_url = str(getattr(response, "url", "") or current)
            callback = extract_oauth_callback_params_from_url(response_url)
            if callback:
                return callback, response_url
            location = str(
                (getattr(response, "headers", {}) or {}).get("Location") or ""
            ).strip()
            callback = extract_oauth_callback_params_from_url(location)
            if callback:
                return callback, location
            if response.status_code in (301, 302, 303, 307, 308) and location:
                current = _absolute_auth_url(location)
                continue
            if (
                response.status_code == 200
                and _url_path(response_url) == "/email-verification"
            ):
                raise RuntimeError(
                    "Codex 授权要求邮箱验证码；本次批量接码未提供邮箱取件凭据"
                )
            if response.status_code == 200 and any(
                marker in response_url
                for marker in ("/workspace", "/consent", "/sign-in-with-chatgpt/")
            ):
                workspace_id = _workspace_id_from_consent_html(
                    str(getattr(response, "text", "") or "")
                )
                if workspace_id:
                    select_response, select_error = request_with_local_retry(
                        self.session,
                        "post",
                        f"{auth_base}/api/accounts/workspace/select",
                        retry_attempts=2,
                        headers=self._phone_headers(response_url),
                        json={"workspace_id": workspace_id},
                        allow_redirects=False,
                        verify=_tls_verify(),
                    )
                    if select_response is None:
                        raise RuntimeError(select_error or "Codex workspace 选择请求无响应")
                    select_data = _response_json(select_response)
                    next_url, _page_type = _auth_step_details(select_data)
                    if not next_url:
                        next_url = str(
                            (getattr(select_response, "headers", {}) or {}).get(
                                "Location"
                            )
                            or ""
                        ).strip()
                    callback = extract_oauth_callback_params_from_url(next_url)
                    if callback:
                        return callback, next_url
                    if next_url and _absolute_auth_url(next_url) != response_url:
                        current = _absolute_auth_url(next_url)
                        continue
                callback = extract_callback_via_consent(
                    self.session,
                    response_url,
                    self.device_id,
                    proxy=self.proxy,
                    user_agent_override=_browser_fingerprint(self.fingerprint)[
                        "user_agent"
                    ],
                    fingerprint=self.fingerprint,
                )
                if callback:
                    return callback, response_url
            if (
                response.status_code == 200
                and "/choose-an-account" in response_url
                and not chose_account
            ):
                chose_account = True
                session_match = re.search(
                    r"us_[A-Za-z0-9]{16,}",
                    str(getattr(response, "text", "") or ""),
                )
                if not session_match:
                    raise RuntimeError("Codex 多账号选择页缺少 unified session id")
                select_response, select_error = request_with_local_retry(
                    self.session,
                    "post",
                    f"{auth_base}/api/accounts/session/select",
                    retry_attempts=2,
                    headers=self._phone_headers(f"{auth_base}/choose-an-account"),
                    json={"session_id": session_match.group(0)},
                    allow_redirects=False,
                    verify=_tls_verify(),
                )
                if select_response is None:
                    raise RuntimeError(select_error or "Codex 多账号选择请求无响应")
                select_data = _response_json(select_response)
                next_url, _page_type = _auth_step_details(select_data)
                if not next_url:
                    next_url = str(
                        (getattr(select_response, "headers", {}) or {}).get(
                            "Location"
                        )
                        or ""
                    ).strip()
                if not next_url and select_response.status_code == 200:
                    next_url = response_url
                if next_url:
                    current = _absolute_auth_url(next_url)
                    continue
                raise RuntimeError(
                    "Codex 多账号选择失败: HTTP "
                    + str(select_response.status_code)
                    + " - "
                    + str(getattr(select_response, "text", "") or "")[:160]
                )
            return None, response_url
        return None, current

    def _complete_codex_phone_authorization(
        self,
        index: int,
    ) -> tuple[str, dict[str, Any]]:
        """Trigger the Codex phone gate and exchange its OAuth callback."""
        client_id = "app_EMoamEEZ73f0CkXaXp7hrann"
        redirect_uri = "http://localhost:1455/auth/callback"
        verifier, challenge = _generate_pkce()
        state = secrets.token_urlsafe(24)
        params = {
            "client_id": client_id,
            "response_type": "code",
            "redirect_uri": redirect_uri,
            "scope": "openid email profile offline_access",
            "state": state,
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "id_token_add_organizations": "true",
            "codex_cli_simplified_flow": "true",
        }
        authorize_url = f"{auth_base}/oauth/authorize?{urlencode(params)}"
        callback, final_url = self._follow_codex_authorization(authorize_url, index)
        phone_status = "not_required"

        if _url_path(final_url) == "/add-phone" or "/add-phone" in final_url.lower():
            step(index, "Codex 授权要求手机验证，开始租号接码", "yellow")
            next_url = self._complete_add_phone(final_url, index)
            phone_status = "verified"
            callback = extract_oauth_callback_params_from_url(next_url)
            if not callback:
                callback, final_url = self._follow_codex_authorization(
                    next_url or authorize_url,
                    index,
                )

        if not callback:
            if phone_status == "verified":
                step(
                    index,
                    "手机接码已完成；Codex callback 未返回，保留现有登录令牌",
                    "yellow",
                )
                return "verified", {}
            if _url_path(final_url) in {"/log-in", "/login"}:
                # The password + TOTP transaction above already produced a
                # valid ChatGPT session.  A separate Codex OAuth request can
                # occasionally lose its SSO hand-off and return the login page
                # again.  That does not mean the account failed, and it is not
                # proof that a phone number is required.  Preserve the valid
                # login and expose an explicit unconfirmed phone state so a
                # later manual run can check again without buying a number.
                step(
                    index,
                    "账号登录正常；Codex 授权未保持登录，本次未购买手机号",
                    "yellow",
                )
                return "not_confirmed", {}
            raise RuntimeError(
                "Codex 授权未返回 callback，不能判定为无需手机码: "
                + _safe_url_for_log(final_url or "(empty)")
            )
        if not _callback_state_matches(callback, state):
            raise RuntimeError("Codex OAuth callback state 不匹配")

        token_response, token_error = request_with_local_retry(
            self.session,
            "post",
            f"{auth_base}/oauth/token",
            retry_attempts=2,
            headers={
                "accept": "application/json",
                "content-type": "application/x-www-form-urlencoded",
                "origin": auth_base,
                "referer": f"{auth_base}/sign-in-with-chatgpt/codex/consent",
                "user-agent": _browser_fingerprint(self.fingerprint)["user_agent"],
            },
            data={
                "grant_type": "authorization_code",
                "client_id": client_id,
                "code": str(callback.get("code") or ""),
                "redirect_uri": redirect_uri,
                "code_verifier": verifier,
            },
            allow_redirects=False,
            verify=_tls_verify(),
        )
        if token_response is None or token_response.status_code != 200:
            raise RuntimeError(
                token_error
                or "Codex oauth/token 失败: "
                + str(getattr(token_response, "status_code", "unknown"))
                + " - "
                + str(getattr(token_response, "text", "") or "")[:180]
            )
        oauth_tokens = _response_json(token_response)
        if not str(oauth_tokens.get("refresh_token") or "").strip():
            raise RuntimeError("Codex oauth/token 未返回 refresh_token")
        oauth_tokens["oauth_client_id"] = client_id
        if phone_status == "verified":
            step(index, "手机验证码验证完成，Codex Refresh Token 已获取")
        else:
            step(index, "Codex 授权直接完成，本次未触发手机验证码")
        return phone_status, oauth_tokens

    def _refresh_cloudflare_clearance(self, target_url: str, index: int):
        self.clearance_failure_reason = ""
        step(index, "检测到 Cloudflare 拦截，正在通过 FlareSolverr 清障", "yellow")
        scoped_proxy_config = _PROXY_CONFIG.get()
        proxy_config = (
            scoped_proxy_config
            if isinstance(scoped_proxy_config, dict)
            else config.get("proxy_config")
        )
        bundle = refresh_clearance(
            proxy_config,
            target_url,
            request_proxy=self.proxy,
        )
        if bundle is None:
            detail = clearance_error()
            self.clearance_failure_reason = detail or "FlareSolverr 未返回可用 clearance，请检查服务、代理和出口 IP"
            step(index, self.clearance_failure_reason, "yellow")
            return None
        # Keep the protocol identity stable.  FlareSolverr may report its own
        # browser UA (often Chromium); it is only used for clearance cookies,
        # never as the account's Firefox fingerprint.
        self.clearance_user_agent = _browser_fingerprint(self.fingerprint)["user_agent"]
        self._sync_session_identity()
        for name, value in bundle.cookies.items():
            try:
                self.session.cookies.set(name, value, domain=".openai.com")
                self.session.cookies.set(name, value, domain="auth.openai.com")
            except Exception:
                pass
        step(index, "FlareSolverr clearance 已缓存，重试当前请求", "yellow")
        return bundle

    def _platform_authorize(self, email: str, index: int, screen_hint: str = "signup") -> str:
        step(index, "开始 platform authorize")
        self.session.cookies.set("oai-did", self.device_id, domain=".auth.openai.com")
        self.session.cookies.set("oai-did", self.device_id, domain="auth.openai.com")
        self.code_verifier, code_challenge = _generate_pkce()
        params = {
            "issuer": auth_base,
            "client_id": platform_oauth_client_id,
            "audience": platform_oauth_audience,
            "redirect_uri": platform_oauth_redirect_uri,
            "device_id": self.device_id,
            # 注册流程显式声明 signup：throwaway 域名 OpenAI 会自动当新账号走注册，
            # 但 @example.invalid/@hotmail.com 这类真实消费邮箱会被 login_or_signup 路由到登录分支，
            # 后续 user/register 落在错误的 auth step 上报 invalid_auth_step。
            "screen_hint": screen_hint,
            "max_age": "0",
            "login_hint": email,
            "scope": "openid profile email offline_access",
            "response_type": "code",
            "response_mode": "query",
            "state": secrets.token_urlsafe(32),
            "nonce": secrets.token_urlsafe(32),
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
            "auth0Client": platform_auth0_client,
        }
        self.authorization_state = str(params["state"])
        self.authorization_nonce = str(params["nonce"])
        self._sync_session_identity()
        self._diagnostic(
            index,
            "OAuth/PKCE "
            f"screen_hint={screen_hint} state={self.authorization_state[:12]}... "
            f"nonce={self.authorization_nonce[:12]}... verifier_len={len(self.code_verifier)} "
            f"challenge={code_challenge[:16]}... method=S256",
        )
        target_url = f"{auth_base}/api/accounts/authorize?{urlencode(params)}"
        headers = self._navigate_headers(f"{platform_base}/")
        headers = _headers_with_clearance(headers, target_url, self.proxy, self.clearance_user_agent)
        resp, error = request_with_local_retry(self.session, "get", target_url, headers=headers, allow_redirects=True, verify=_tls_verify())
        if _is_cloudflare_challenge(resp):
            bundle = self._refresh_cloudflare_clearance(target_url, index)
            if bundle is None:
                raise RuntimeError(_cloudflare_block_message(resp, reason=self.clearance_failure_reason))
            retry_headers = _headers_with_clearance(self._navigate_headers(f"{platform_base}/"), target_url, self.proxy, self.clearance_user_agent)
            resp, error = request_with_local_retry(self.session, "get", target_url, headers=retry_headers, allow_redirects=True, verify=_tls_verify())
            if _is_cloudflare_challenge(resp):
                raise RuntimeError(_cloudflare_block_message(resp, "Cloudflare clearance 重试仍被拦截"))
        if resp is None or resp.status_code != 200:
            err = _response_json(resp).get("error", {}) if resp is not None else {}
            detail = f": {err.get('code', '')} - {err.get('message', '')}".strip(" -") if err else ""
            debug = _response_debug_detail(resp)
            status = getattr(resp, "status_code", "unknown")
            raise RuntimeError(error or f"platform_authorize_http_{status}{detail}, {debug}")
        landed = _authorize_landed_page(resp)
        response_headers = getattr(resp, "headers", {}) or {}
        trace = " ".join(
            f"{name}={response_headers.get(name)}"
            for name in ("x-request-id", "cf-ray", "openai-processing-ms")
            if response_headers.get(name)
        )
        step(
            index,
            f"platform authorize 完成[{landed or '?'}] http={resp.status_code} "
            f"url={str(getattr(resp, 'url', '') or '')[:160]}{(' ' + trace) if trace else ''}",
        )
        return landed

    @_serialize_chatgpt_signup_flow
    def _complete_chatgpt_session(
        self,
        email: str,
        password: str,
        index: int,
        *,
        start_only: bool = False,
        signup: bool = False,
    ) -> dict[str, Any]:
        """Finish the registered identity through ChatGPT NextAuth.

        Platform OAuth can return syntactically valid tokens before a ChatGPT
        account/workspace exists.  The NextAuth session and /backend-api/me are
        the completion boundary used by the actual ChatGPT web application.
        """
        step(index, "开始建立 ChatGPT 会话")
        fp = _browser_fingerprint(self.fingerprint)
        common = {
            "accept": "application/json",
            "accept-language": fp["accept_language"],
            "user-agent": fp["user_agent"],
        **_client_hint_headers(fp),
        }

        csrf_url = chatgpt_base + "/api/auth/csrf"

        def fetch_csrf() -> tuple[str, Any, str]:
            csrf_headers = _headers_with_clearance(
                {**common, "referer": chatgpt_base + "/"},
                csrf_url,
                self.proxy,
                self.clearance_user_agent,
            )
            csrf_response, csrf_error = request_with_local_retry(
                self.session,
                "get",
                csrf_url,
                headers=csrf_headers,
                verify=_tls_verify(),
            )
            csrf_payload = _response_json(csrf_response)
            csrf_token = str(csrf_payload.get("csrfToken") or "").strip()
            return csrf_token, csrf_response, csrf_error

        # Fast-path: /api/auth/csrf usually creates the required NextAuth CSRF
        # cookie by itself.  Only fetch the heavy homepage HTML when direct CSRF
        # fails or lands on a challenge.  This removes one high-latency request
        # from the common protocol path.
        csrf_token, csrf_response, csrf_error = fetch_csrf()
        if _is_cloudflare_challenge(csrf_response):
            bundle = self._refresh_cloudflare_clearance(csrf_url, index)
            if bundle is None:
                raise RuntimeError(
                    _cloudflare_block_message(
                        csrf_response,
                        reason=self.clearance_failure_reason,
                    )
                )
            csrf_token, csrf_response, csrf_error = fetch_csrf()
        if csrf_response is None or csrf_response.status_code != 200 or not csrf_token:
            if not _csrf_home_preheat_allowed(csrf_response, csrf_token):
                raise RuntimeError(
                    csrf_error
                    or f"chatgpt_csrf_http_{getattr(csrf_response, 'status_code', 'unknown')}: "
                    f"{_response_debug_detail(csrf_response)}"
                )
            step(index, "CSRF fast-path 未命中，回退 ChatGPT 首页预热", "yellow")
            home_headers = {**common, "accept": "text/html,application/xhtml+xml"}
            home_headers = _headers_with_clearance(
                home_headers,
                chatgpt_base + "/",
                self.proxy,
                self.clearance_user_agent,
            )
            home, home_error = request_with_local_retry(
                self.session,
                "get",
                chatgpt_base + "/",
                retry_attempts=(
                    1 if current_runtime_settings().economy_mode else 4
                ),
                headers=home_headers,
                allow_redirects=True,
                verify=_tls_verify(),
            )
            if _is_cloudflare_challenge(home):
                bundle = self._refresh_cloudflare_clearance(chatgpt_base + "/", index)
                if bundle is None:
                    raise RuntimeError(
                        _cloudflare_block_message(
                            home,
                            reason=self.clearance_failure_reason,
                        )
                    )
                home_headers = _headers_with_clearance(
                    {**common, "accept": "text/html,application/xhtml+xml"},
                    chatgpt_base + "/",
                    self.proxy,
                    self.clearance_user_agent,
                )
                home, home_error = request_with_local_retry(
                    self.session,
                    "get",
                    chatgpt_base + "/",
                    retry_attempts=(
                        1 if current_runtime_settings().economy_mode else 4
                    ),
                    headers=home_headers,
                    allow_redirects=True,
                    verify=_tls_verify(),
                )
                if _is_cloudflare_challenge(home):
                    raise RuntimeError(
                        _cloudflare_block_message(
                            home,
                            "ChatGPT 首页 clearance 重试仍被拦截",
                        )
                    )
            if home is None or int(getattr(home, "status_code", 0) or 0) >= 400:
                raise RuntimeError(
                    home_error
                    or f"chatgpt_home_http_{getattr(home, 'status_code', 'unknown')}: "
                    f"{_response_debug_detail(home)}"
                )
            csrf_token, csrf_response, csrf_error = fetch_csrf()
            if (
                csrf_response is None
                or csrf_response.status_code != 200
                or not csrf_token
            ):
                raise RuntimeError(
                    csrf_error
                    or f"chatgpt_csrf_http_{getattr(csrf_response, 'status_code', 'unknown')}"
                )

        signin_params = {
            "prompt": "login",
            "ext-passkey-client-capabilities": "11111",
            "ext-oai-did": self.device_id,
            "auth_session_logging_id": str(uuid.uuid4()),
            "screen_hint": "signup" if signup else "login_or_signup",
            "login_hint": email,
        }
        if str(password or "").strip():
            # A login_hint identifies the account but does not require the
            # password connection.  Without this hint some existing accounts
            # are routed into email OTP and password/verify then fails with
            # invalid_state even though a password is stored locally.
            signin_params.update({"connection": "password", "max_age": "0"})
        query = urlencode(signin_params)
        signin_url = f"{chatgpt_base}/api/auth/signin/openai?{query}"
        signin_headers = _headers_with_clearance(
            {
                **common,
                "content-type": "application/x-www-form-urlencoded",
                "origin": chatgpt_base,
                "referer": chatgpt_base + "/",
            },
            signin_url,
            self.proxy,
            self.clearance_user_agent,
        )
        signin_response, signin_error = request_with_local_retry(
            self.session,
            "post",
            signin_url,
            headers=signin_headers,
            data={
                "callbackUrl": chatgpt_base + "/",
                "csrfToken": csrf_token,
                "json": "true",
            },
            allow_redirects=False,
            verify=_tls_verify(),
        )
        signin_payload = _response_json(signin_response)
        authorize_url = str(
            signin_payload.get("url")
            or getattr(signin_response, "headers", {}).get("Location")
            or ""
        ).strip()
        if (
            signin_response is None
            or signin_response.status_code >= 400
            or not authorize_url
        ):
            raise RuntimeError(
                signin_error
                or f"chatgpt_signin_http_{getattr(signin_response, 'status_code', 'unknown')}"
            )

        authorize_headers = _headers_with_clearance(
            {**common, "accept": "text/html,application/xhtml+xml", "referer": chatgpt_base + "/"},
            authorize_url,
            self.proxy,
            self.clearance_user_agent,
        )
        authorize_response, authorize_error = request_with_local_retry(
            self.session,
            "get",
            authorize_url,
            headers=authorize_headers,
            allow_redirects=True,
            verify=_tls_verify(),
        )
        final_url = str(getattr(authorize_response, "url", "") or "")
        auth_error = _auth_error_details_from_url(final_url)
        if (
            authorize_response is None
            or authorize_response.status_code >= 400
            or auth_error
        ):
            if auth_error:
                code = auth_error.get("code") or "unknown"
                request_id = auth_error.get("request_id") or ""
                request_hint = f" request_id={request_id}" if request_id else ""
                step(
                    index,
                    f"初始认证进入错误页 · code={code}{request_hint}",
                    "yellow",
                )
                raise RuntimeError(
                    f"auth_step_error_page: code={code}{request_hint}"
                )
            raise RuntimeError(
                authorize_error
                or f"chatgpt_authorize_http_{getattr(authorize_response, 'status_code', 'unknown')}"
            )

        device_cookie = str(_cookie_values(self.session).get("oai-did") or "").strip()
        if device_cookie:
            self.device_id = device_cookie
            self._sync_session_identity()
        if start_only:
            if signup:
                self._registration_signup_started = True
                path = _url_path(final_url).lower()
                self._diagnostic(index, f"注册初始认证步骤 continue={_safe_url_for_log(final_url)}")
                if path == "/verify-your-identity":
                    raise RuntimeError("registration_identity_verification_required: 官方要求身份验证，请完成后再继续")
                if "mfa-challenge" in path or "mfa_challenge" in path:
                    raise RuntimeError("registration_existing_account_mfa_required: 当前邮箱进入现有账号 MFA 验证，请使用已保存凭据登录")
                if path in {"/log-in/password", "/login/password"}:
                    raise RuntimeError("username_already_exists: 当前邮箱进入现有账号密码登录步骤，请重新登录原账号")
                if path in {"/log-in", "/login", "/create-account"}:
                    identified = self._authorize_continue_login(email, index, passwordless=False, restart_invalid_state=False)
                    next_url, page_type = _auth_step_details(identified)
                    normalized = str(page_type or "").lower().replace('-', '_')
                    if normalized in {"password_verification", "mfa_challenge"} or _url_path(next_url).lower() in {"/log-in/password", "/login/password"}:
                        raise RuntimeError("username_already_exists: 官方识别为现有账号，请使用原账号登录")
                    if _url_path(next_url) == "/verify-your-identity":
                        raise RuntimeError("registration_identity_verification_required: 官方要求身份验证，请完成后再继续")
                    if next_url:
                        identified_response = self._navigate_auth_step(next_url, final_url, index)
                        final_url = str(getattr(identified_response, "url", "") or next_url)
            step(
                index,
                (
                    "ChatGPT NextAuth 凭据认证事务已建立（邮箱仅作账号标识）"
                    if str(password or "").strip()
                    else "ChatGPT NextAuth 初始化完成，准备确认邮箱验证步骤"
                ),
            )
            return {
                "authorize_url": authorize_url,
                "final_url": final_url,
                "device_id": self.device_id,
            }

        return self._read_chatgpt_session(email, password, index)

    def _navigate_auth_step(self, url: str, referer: str, index: int) -> Any:
        target = _absolute_auth_url(url)
        if not target:
            return None
        headers = _headers_with_clearance(
            self._navigate_headers(referer),
            target,
            self.proxy,
            self.clearance_user_agent,
        )
        response, error = request_with_local_retry(
            self.session,
            "get",
            target,
            retry_attempts=5,
            headers=headers,
            allow_redirects=True,
            verify=_tls_verify(),
        )
        if _is_cloudflare_challenge(response):
            bundle = self._refresh_cloudflare_clearance(target, index)
            if bundle is None:
                raise RuntimeError(
                    _cloudflare_block_message(
                        response,
                        reason=self.clearance_failure_reason,
                    )
                )
            headers = _headers_with_clearance(
                self._navigate_headers(referer),
                target,
                self.proxy,
                self.clearance_user_agent,
            )
            response, error = request_with_local_retry(
                self.session,
                "get",
                target,
                retry_attempts=5,
                headers=headers,
                allow_redirects=True,
                verify=_tls_verify(),
            )
            if _is_cloudflare_challenge(response):
                raise RuntimeError(
                    _cloudflare_block_message(
                        response,
                        "认证跳转 clearance 重试仍被拦截",
                    )
                )
        if response is None or int(getattr(response, "status_code", 0) or 0) >= 400:
            raise RuntimeError(
                error
                or f"auth_step_http_{getattr(response, 'status_code', 'unknown')}: "
                f"{_safe_url_for_log(target)}, {_response_debug_detail(response)}"
            )
        final_url = str(getattr(response, "url", "") or target)
        auth_error = _auth_error_details_from_url(final_url)
        if auth_error:
            code = auth_error.get("code") or "unknown"
            request_id = auth_error.get("request_id") or ""
            request_hint = f" request_id={request_id}" if request_id else ""
            step(
                index,
                f"认证步骤进入错误页 · code={code}{request_hint}",
                "yellow",
            )
            raise RuntimeError(
                f"auth_step_error_page: code={code}{request_hint}"
            )
        step(
            index,
            f"认证步骤已跟随 · {getattr(response, 'status_code', 0)} "
            f"{_safe_url_for_log(final_url)}",
        )
        return response

    def _post_auth_json(
        self,
        url: str,
        referer: str,
        payload: dict[str, Any],
        index: int,
        operation: str,
    ) -> dict[str, Any]:
        headers = self._json_headers(referer)
        if operation == "password_verify":
            headers["openai-sentinel-token"] = build_sentinel_token(
                self.session,
                self.device_id,
                "password_verify",
                self.fingerprint,
                lambda message: self._diagnostic(index, message),
            )
        if operation in {"password_verify", "mfa_verify"}:
            headers["x-access-flow-invocation-id"] = str(uuid.uuid4())
        headers = _headers_with_clearance(
            headers, url, self.proxy, self.clearance_user_agent
        )
        response, error = request_with_local_retry(
            self.session,
            "post",
            url,
            json=payload,
            headers=headers,
            allow_redirects=False,
            verify=_tls_verify(),
        )
        data = _response_json(response)
        if response is None or response.status_code != 200:
            error_data = data.get("error") if isinstance(data, dict) else {}
            error_code = (
                str(error_data.get("code") or "").strip()
                if isinstance(error_data, dict)
                else str(error_data or "").strip()
            )
            detail = f": {error_code}" if error_code else ""
            raise RuntimeError(
                error
                or f"{operation}_http_{getattr(response, 'status_code', 'unknown')}{detail}"
            )
        if isinstance(data.get("error"), dict):
            error_data = data["error"]
            raise RuntimeError(
                f"{operation}_failed: {str(error_data.get('code') or error_data)[:160]}"
            )
        return data

    def _dump_client_auth_session(self, referer: str, index: int) -> dict[str, Any]:
        """Refresh the auth-session checksum observed during the MFA page load."""
        url = f"{auth_base}/api/accounts/client_auth_session_dump"
        headers = _headers_with_clearance(
            self._navigate_headers(referer),
            url,
            self.proxy,
            self.clearance_user_agent,
        )
        response, error = request_with_local_retry(
            self.session,
            "get",
            url,
            headers=headers,
            allow_redirects=False,
            verify=_tls_verify(),
        )
        if response is None or response.status_code != 200:
            step(
                index,
                f"认证会话同步跳过 · {error or getattr(response, 'status_code', 'unknown')}",
                "yellow",
            )
            return {}
        return _response_json(response)

    @staticmethod
    def _totp_factor(data: dict[str, Any]) -> tuple[str, str]:
        page = data.get("page") if isinstance(data.get("page"), dict) else {}
        payload = page.get("payload") if isinstance(page.get("payload"), dict) else {}
        factors = payload.get("factors") if isinstance(payload.get("factors"), list) else []
        factor = next(
            (
                item
                for item in factors
                if isinstance(item, dict)
                and str(item.get("factor_type") or "").strip().lower() == "totp"
                and not bool(item.get("is_recovery"))
            ),
            None,
        )
        factor_id = str(payload.get("factor_id") or "").strip()
        if not factor_id and isinstance(factor, dict):
            factor_id = str(factor.get("id") or "").strip()
        factor_type = str((factor or {}).get("factor_type") or "").strip().lower()
        return factor_id, factor_type

    def login_with_password_totp(
        self,
        email: str,
        password: str,
        totp_secret: str,
        index: int,
        *,
        allow_quarantined_mailbox: bool = False,
    ) -> dict[str, Any]:
        """Follow password/TOTP and any email verification required by the server."""
        email = str(email or "").strip()
        password = str(password or "").strip()
        totp_secret = str(totp_secret or "").strip()
        if not email:
            raise RuntimeError("协议凭据登录缺少邮箱")
        if not password:
            raise RuntimeError("协议凭据登录缺少密码")

        auth_start = self._complete_chatgpt_session(
            email,
            password,
            index,
            start_only=True,
        )
        landed_url = str(auth_start.get("final_url") or "").strip()
        if _url_path(landed_url) in {"/log-in/password", "/email-verification", "/verify-your-identity", "/about-you", "/create-account/password"} or _is_chatgpt_callback_url(landed_url):
            current = {"continue_url": landed_url}
        else:
            current = self._authorize_continue_login(
                email,
                index,
                passwordless=False,
                restart_invalid_state=False,
            )
        identity_url, identity_page = _auth_step_details(current)
        if (
            _url_path(identity_url) == "/email-verification"
            or identity_page in {"email_otp_verification", "email_verification"}
        ):
            # The initial authorize redirect does not include the page JSON, so
            # login_methods may be unavailable even though this account has a
            # password.  Always try the password route first.  Keep the same
            # official auth transaction and fall back to mailbox OTP only when
            # the server redirects back to email verification or rejects the
            # password route.
            step(index, "官方先返回邮箱验证页，优先尝试邮箱账号 + 密码登录")
            try:
                password_page = self._navigate_auth_step(
                    f"{auth_base}/log-in/password",
                    identity_url or f"{auth_base}/email-verification",
                    index,
                )
                landed_password_url = str(
                    getattr(password_page, "url", "") or ""
                ).strip()
            except RuntimeError as error:
                landed_password_url = ""
                step(
                    index,
                    "官方未开放密码入口，按官方要求改用邮箱验证码："
                    f"{str(error)[:120]}",
                    "yellow",
                )
            if landed_password_url:
                current = {"continue_url": landed_password_url}
            if _url_path(landed_password_url) == "/log-in/password":
                step(index, "已切换到密码页，继续密码 + 2FA 登录")
            else:
                step(index, "密码入口不可用，官方仍要求邮箱验证码", "yellow")

        email_steps = 0
        password_submitted = False
        for _ in range(6):
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")
            if current_runtime_settings().expired():
                raise RuntimeError("protocol_account_timeout")
            kind = self._credential_login_step(current)
            if kind == "email":
                if email_steps >= 2:
                    raise RuntimeError("credential_login_email_verification_loop: 邮箱验证步骤重复，记录保留待重试")
                email_steps += 1
                current = self._verify_credential_email_step(
                    email,
                    index,
                    allow_quarantined_mailbox=allow_quarantined_mailbox,
                )
                continue
            if kind == "password":
                if password_submitted:
                    raise RuntimeError("credential_login_password_step_repeated: 密码认证步骤重复")
                password_submitted = True
                step(index, "协议凭据登录[1/6] 邮箱账号已识别，准备密码验证")
                current = self._post_auth_json(
                    f"{auth_base}/api/accounts/password/verify",
                    f"{auth_base}/log-in/password",
                    {"password": password}, index, "password_verify",
                )
                continue
            if kind == "callback":
                tokens = self._finish_credential_login_callback(
                    current,
                    email,
                    password,
                    index,
                )
                tokens["credential_login_method"] = (
                    "password" if password_submitted else "email_otp"
                )
                return tokens
            if kind == "mfa":
                if not totp_secret:
                    raise RuntimeError("password_login_requires_missing_mfa_secret")
                break
            if kind == "identity":
                raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，登录未完成")
            if kind == "profile":
                raise RuntimeError("registration_profile_information_required: 原账号资料未完成，请通过官方页面继续")
            identity_url, identity_page = _auth_step_details(current)
            raise RuntimeError(
                "credential_login_unexpected_step: "
                f"page={identity_page or '?'} continue={_safe_url_for_log(identity_url)}"
            )
        else:
            raise RuntimeError("credential_login_step_limit: 登录步骤超出预期，记录保留待重试")

        password_result = current
        password_page = f"{auth_base}/log-in/password"
        factor_id, factor_type = self._totp_factor(password_result)
        continue_url, page_type = _auth_step_details(password_result)
        if page_type != "mfa_challenge" or not factor_id or factor_type != "totp":
            raise RuntimeError(f"password_verify_missing_totp_factor: page={page_type or '?'}")
        step(
            index,
            "协议凭据登录[2/6] 密码或邮箱验证已通过 · "
            f"page={page_type} · TOTP因子=已返回",
        )
        mfa_referer = _absolute_auth_url(continue_url) or f"{auth_base}/mfa-challenge"
        session_dump = self._dump_client_auth_session(password_page, index)
        step(
            index,
            "协议凭据登录[3/6] "
            + (
                "认证会话同步完成，准备签发 TOTP challenge"
                if session_dump
                else "认证会话同步未返回数据，继续签发 TOTP challenge"
            ),
        )

        issue_url = f"{auth_base}/api/accounts/mfa/issue_challenge"
        self._post_auth_json(
            issue_url,
            password_page,
            {"id": factor_id, "type": "totp", "force_fresh_challenge": False},
            index,
            "mfa_issue_challenge",
        )
        step(index, "协议凭据登录[4/6] TOTP challenge 已签发 · factor_type=totp")
        code = totp_code(totp_secret)
        step(index, "协议凭据登录[5/6] TOTP 验证码已生成，提交 MFA 校验（验证码不写入日志）")
        verify_url = f"{auth_base}/api/accounts/mfa/verify"
        verified = self._post_auth_json(
            verify_url,
            mfa_referer,
            {"id": factor_id, "type": "totp", "code": code},
            index,
            "mfa_verify",
        )
        step(index, "协议凭据登录[6/6] MFA 校验通过，准备跟随 OAuth callback")
        tokens = self._finish_credential_login_callback(verified, email, password, index, referer=mfa_referer)
        tokens["mfa_factor_id"] = factor_id
        tokens["mfa_factor_type"] = "totp"
        tokens["credential_login_method"] = (
            "password_totp" if password_submitted else "email_otp_totp"
        )
        return tokens

    @staticmethod
    def _credential_login_step(data: dict[str, Any]) -> str:
        """Classify only trusted login destinations; never enter signup/reset flows."""
        url, page = _auth_step_details(data)
        path = _url_path(url) if url else ""
        if url:
            destination = urlparse(_absolute_auth_url(url))
            auth = urlparse(auth_base)
            chatgpt = urlparse(chatgpt_base)
            origin = (destination.scheme, destination.netloc.lower())
            if origin not in {(auth.scheme, auth.netloc.lower()), (chatgpt.scheme, chatgpt.netloc.lower())}:
                raise RuntimeError("credential_login_untrusted_destination: 登录返回了非官方认证地址")
            if origin == (chatgpt.scheme, chatgpt.netloc.lower()):
                return "callback" if path.startswith("/api/auth/callback/") else "unexpected"
        if path == "/verify-your-identity":
            return "identity"
        if path in {"/about-you", "/create-account/password"} or page == "about_you":
            return "profile"
        if path == "/email-verification" or page == "email_otp_verification":
            return "email"
        if path == "/log-in/password" or (page == "password_verification" and not path):
            return "password"
        if page == "mfa_challenge":
            return "mfa"
        return "unexpected"

    def _verify_credential_email_step(
        self,
        email: str,
        index: int,
        *,
        allow_quarantined_mailbox: bool = False,
    ) -> dict[str, Any]:
        """Read mail only for an explicit email verification step in this session."""
        mail_settings = _MAIL_CONFIG.get()
        if not isinstance(mail_settings, dict) or not mail_settings.get("providers"):
            raise RuntimeError(
                "credential_login_password_route_unavailable: "
                "服务端将该账号导向邮箱验证，但未配置对应取件凭据"
            )
        reserved_mailbox = getattr(self, "_reserved_mailbox", None)
        mailbox = reserved_mailbox if isinstance(reserved_mailbox, dict) else None
        owns_reservation = mailbox is None
        if mailbox is None:
            mailbox = create_mailbox(
                email,
                register_proxy=self.proxy,
                allow_used=True,
                allow_quarantined_existing=allow_quarantined_mailbox,
            )
        if str(mailbox.get("address") or "").strip().lower() != email.strip().lower():
            if owns_reservation:
                release_mailbox(mailbox)
            raise RuntimeError("credential_login_mailbox_mismatch: 取件邮箱与登录账号不一致")
        try:
            step(index, "官方要求邮箱验证，沿用当前登录会话读取目标邮箱的新验证码")
            with mailbox_code_transaction(mailbox, stop_check=_STOP_CHECK.get()):
                mark_mailbox_code_boundary(
                    mailbox,
                    grace_seconds=0,
                    reset_seen_codes=True,
                )
                self._send_otp(index)
                wait_for_credential_code = self._one_resend_otp_waiter(
                    mailbox,
                    index,
                    purpose="凭据登录",
                    resend=lambda: self._send_otp(index),
                )
                for attempt in range(3):
                    code = wait_for_credential_code()
                    try:
                        return self._validate_otp(code, index)
                    except RuntimeError as error:
                        if not _is_wrong_email_otp_error(error) or attempt == 2:
                            raise
                        step(
                            index,
                            "凭据登录验证码已失效，继续等待当前事务的新邮件",
                            "yellow",
                        )
                raise RuntimeError("credential_login_email_code_missing")
        finally:
            if owns_reservation:
                # This is an existing account, even when the login attempt
                # fails. Preserve its used reservation instead of exposing it
                # to signup. A caller-owned reservation must remain in_use
                # until the surrounding recovery transaction finishes.
                mark_mailbox_result(mailbox, success=True)

    def _finish_credential_login_callback(
        self, data: dict[str, Any], email: str, password: str, index: int, *, referer: str = "",
    ) -> dict[str, Any]:
        callback_url, callback_page = _auth_step_details(data)
        kind = self._credential_login_step(data)
        if kind == "identity":
            raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，登录未完成")
        if kind != "callback":
            raise RuntimeError(
                "mfa_verify_missing_callback: "
                f"page={callback_page or '?'} continue={_safe_url_for_log(callback_url)}"
            )
        callback = extract_oauth_callback_params_from_url(callback_url)
        if not _callback_state_matches(callback, getattr(self, "authorization_state", "")):
            raise RuntimeError("credential_login_callback_state_mismatch")
        callback_response = self._navigate_auth_step(
            callback_url, referer or f"{auth_base}/email-verification", index,
        )
        if _url_path(str(getattr(callback_response, "url", "") or "")) == "/verify-your-identity":
            raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，登录未完成")
        step(index, "OAuth callback 跟随完成，开始读取 ChatGPT 会话")
        tokens = self._read_chatgpt_session(email, password, index)
        step(index, "ChatGPT 会话读取完成，AT/Refresh 会话校验通过")
        return tokens

    def _read_chatgpt_session(
        self,
        email: str,
        password: str,
        index: int,
    ) -> dict[str, Any]:
        fp = _browser_fingerprint(self.fingerprint)
        common = {
            "accept": "application/json",
            "accept-language": fp["accept_language"],
            "user-agent": fp["user_agent"],
            **_client_hint_headers(fp),
        }
        last_error = ""
        for attempt in range(3):
            session_url = f"{chatgpt_base}/api/auth/session?update={int(time.time() * 1000)}"
            session_headers = _headers_with_clearance(
                {**common, "referer": chatgpt_base + "/"},
                session_url,
                self.proxy,
                self.clearance_user_agent,
            )
            session_response, session_error = request_with_local_retry(
                self.session,
                "get",
                session_url,
                headers=session_headers,
                verify=_tls_verify(),
            )
            payload = _response_json(session_response)
            session_cookie = _nextauth_session_cookie(self.session)
            record = build_account_record(
                payload,
                email=email,
                password=password,
                proxy=self.proxy,
                session_cookie=session_cookie,
                browser_type=f"curl_cffi/{fp['impersonate']}",
            )
            access_token = str(record.get("access_token") or "").strip()
            account_id = str(record.get("account_id") or "").strip()
            if (
                session_response is not None
                and session_response.status_code == 200
                and access_token
                and session_cookie
                and account_id
            ):
                token_payload = parse_jwt_payload(access_token) or {}
                _validate_protocol_account_result({"email": email, "access_token": access_token,
                    "session_token": session_cookie, "account_id": account_id, "session": payload}, require_security_fields=False)
                if current_runtime_settings().verify_chatgpt_me:
                    me_url = chatgpt_base + "/backend-api/me"
                    me_headers = _headers_with_clearance(
                        {
                            **common,
                            "authorization": f"Bearer {access_token}",
                            "origin": chatgpt_base,
                            "referer": chatgpt_base + "/",
                            "oai-device-id": self.device_id,
                        },
                        me_url,
                        self.proxy,
                        self.clearance_user_agent,
                    )
                    me_response, me_error = request_with_local_retry(
                        self.session,
                        "get",
                        me_url,
                        headers=me_headers,
                        verify=_tls_verify(),
                    )
                    if me_response is None or me_response.status_code != 200:
                        last_error = me_error or f"chatgpt_me_http_{getattr(me_response, 'status_code', 'unknown')}"
                        if attempt < 2:
                            time.sleep(1.0)
                            continue
                        break
                    step(
                        index,
                        "ChatGPT 会话验证完成 · "
                        f"Account ID {account_id[:12]}… client_id="
                        f"{str(token_payload.get('client_id') or '?')}",
                    )
                else:
                    step(
                        index,
                        "ChatGPT 会话已保存 · 跳过 /backend-api/me 快速验证",
                        "yellow",
                    )
                return {
                    "access_token": access_token,
                    "session_token": session_cookie,
                    "account_id": account_id,
                    "plan_type": str(record.get("plan_type") or "free"),
                    "expires_at": str(record.get("expires_at") or ""),
                    "session": payload,
                    "cookies": _cookie_values(self.session),
                    "profile": payload.get("account")
                    if isinstance(payload.get("account"), dict)
                    else {},
                    "oauth_client_id": str(token_payload.get("client_id") or ""),
                }
            else:
                missing = []
                if not access_token:
                    missing.append("access_token")
                if not session_cookie:
                    missing.append("session_token")
                if not account_id:
                    missing.append("account_id")
                last_error = session_error or "ChatGPT session 缺少 " + ", ".join(missing)
            if attempt < 2:
                time.sleep(1.0)
        raise RuntimeError(f"chatgpt_session_incomplete: {last_error[:300]}")

    def _chatgpt_mfa_request(
        self,
        method: str,
        path: str,
        access_token: str,
        index: int,
        payload: dict[str, Any] | None = None,
    ) -> tuple[Any, str]:
        token = str(access_token or "").strip()
        if not token:
            raise RuntimeError("mfa_missing_access_token")
        fp = _browser_fingerprint(self.fingerprint)
        headers = _header_fingerprint(
            {
                "accept": "application/json",
                "authorization": f"Bearer {token}",
                "referer": f"{chatgpt_base}/",
                "oai-device-id": self.device_id,
            },
            fp,
        )
        if payload is not None:
            headers["content-type"] = "application/json"
            headers["origin"] = chatgpt_base
        url = f"{chatgpt_base}{path}"
        headers = _headers_with_clearance(
            headers,
            url,
            self.proxy,
            str(getattr(self, "clearance_user_agent", "") or ""),
        )
        kwargs: dict[str, Any] = {
            "headers": headers,
            "verify": _tls_verify(),
        }
        if payload is not None:
            kwargs["json"] = payload
        return request_with_local_retry(self.session, method, url, **kwargs)

    def _enroll_totp(self, tokens: dict[str, Any], index: int, *, checkpoint_sink=None,
                     existing_secret: str = "", existing_factor_id: str = "") -> dict[str, Any]:
        """Enroll and activate the TOTP factor observed in the security HAR."""
        access_token = str(tokens.get("access_token") or "").strip()
        info_response, info_error = self._chatgpt_mfa_request(
            "get",
            "/backend-api/accounts/mfa_info",
            access_token,
            index,
        )
        if info_response is None or info_response.status_code != 200:
            raise RuntimeError(
                info_error
                or f"mfa_info_http_{getattr(info_response, 'status_code', 'unknown')}"
            )
        initial_info = _response_json(info_response)
        if initial_info.get("mfa_enabled"):
            factors = (initial_info.get("factors") or {}).get("totp") or []
            if existing_secret and existing_factor_id and any(isinstance(row, dict) and str(row.get("id") or "") == existing_factor_id for row in factors):
                recovered = {"mfa_enabled": True, "mfa_factor_type": "totp", "mfa_factor_id": existing_factor_id,
                             "totp_secret": existing_secret, "mfa_enrollment_pending": False}
                if callable(checkpoint_sink):
                    checkpoint_sink(dict(recovered))
                return recovered
            raise RuntimeError("mfa_already_enabled_without_new_totp_secret")

        security_response, security_error = self._chatgpt_mfa_request(
            "get",
            "/backend-api/accounts/security_settings/info",
            access_token,
            index,
        )
        if security_response is None or security_response.status_code != 200:
            raise RuntimeError(
                security_error
                or "security_settings_info_http_"
                f"{getattr(security_response, 'status_code', 'unknown')}"
            )
        security_info = _response_json(security_response)
        if security_info.get("aas_eligible") is False:
            raise RuntimeError("mfa_enrollment_not_eligible")

        enroll_response, enroll_error = self._chatgpt_mfa_request(
            "post",
            "/backend-api/accounts/mfa/enroll",
            access_token,
            index,
            {"factor_type": "totp"},
        )
        if enroll_response is None or enroll_response.status_code != 200:
            raise RuntimeError(
                enroll_error
                or f"mfa_enroll_http_{getattr(enroll_response, 'status_code', 'unknown')}"
            )
        enrollment = _response_json(enroll_response)
        secret = str(enrollment.get("secret") or "").strip()
        session_id = str(enrollment.get("session_id") or "").strip()
        factor = enrollment.get("factor") if isinstance(enrollment.get("factor"), dict) else {}
        factor_id = str(factor.get("id") or "").strip()
        if not secret or not session_id or not factor_id:
            raise RuntimeError("mfa_enroll_incomplete_response")

        pending_checkpoint = {"mfa_enabled": False, "mfa_factor_type": "totp", "mfa_factor_id": factor_id,
                              "totp_secret": secret, "mfa_enrollment_pending": True}
        if callable(checkpoint_sink):
            # Fail closed if the key cannot be saved, before remote activation.
            checkpoint_sink(dict(pending_checkpoint))

        activate_response = None
        activate_error = ""
        activate_data: dict[str, Any] = {}
        previous_code = ""
        for activate_attempt in range(2):
            code = _totp_code(secret)
            if activate_attempt and code == previous_code:
                for _ in range(32):
                    if _STOP_CHECK.get()():
                        raise JobCancelled("stop requested")
                    time.sleep(1.0)
                    code = _totp_code(secret)
                    if code != previous_code:
                        break
            activate_response, activate_error = self._chatgpt_mfa_request(
                "post",
                "/backend-api/accounts/mfa/user/activate_enrollment",
                access_token,
                index,
                {
                    "code": code,
                    "factor_type": "totp",
                    "session_id": session_id,
                },
            )
            activate_data = _response_json(activate_response)
            if (
                activate_response is not None
                and activate_response.status_code == 200
                and activate_data.get("success") is True
            ):
                if callable(checkpoint_sink):
                    checkpoint_sink({**pending_checkpoint, "mfa_enabled": True})
                break
            if (
                activate_attempt == 0
                and activate_response is not None
                and activate_response.status_code == 200
            ):
                previous_code = code
                step(
                    index,
                    "TOTP 激活码被拒绝，等待下一个验证码时间窗后重试",
                    "yellow",
                )
                continue
            break
        if (
            activate_response is None
            or activate_response.status_code != 200
            or activate_data.get("success") is not True
        ):
            detail = str(activate_data.get("error") or "activation rejected")
            raise RuntimeError(
                activate_error
                or f"mfa_activate_failed: {detail[:200]}"
            )

        final_response, final_error = self._chatgpt_mfa_request(
            "get",
            "/backend-api/accounts/mfa_info",
            access_token,
            index,
        )
        final_info = _response_json(final_response)
        totp_factors = final_info.get("factors", {}).get("totp", [])
        factor_confirmed = any(
            isinstance(item, dict) and str(item.get("id") or "") == factor_id
            for item in totp_factors
        )
        if (
            final_response is None
            or final_response.status_code != 200
            or final_info.get("mfa_enabled") is not True
            or not factor_confirmed
        ):
            raise RuntimeError(
                final_error or "mfa_activation_not_confirmed"
            )
        step(index, "TOTP 2FA 已启用并完成复核")
        return {
            "mfa_enabled": True,
            "mfa_factor_type": "totp",
            "mfa_factor_id": factor_id,
            "totp_secret": secret,
            "mfa_enrollment_pending": False,
        }

    def _reset_auth_cookies(self) -> None:
        jar = getattr(self.session.cookies, "jar", self.session.cookies)
        for cookie in list(jar):
            domain = str(getattr(cookie, "domain", "") or "")
            if "auth.openai.com" not in domain and "chatgpt.com" not in domain:
                continue
            try:
                self.session.cookies.delete(
                    str(getattr(cookie, "name", "") or ""),
                    domain=domain,
                    path=str(getattr(cookie, "path", "/") or "/"),
                )
            except Exception:
                continue
        self.session.cookies.set("oai-did", self.device_id, domain=".auth.openai.com")
        self.session.cookies.set("oai-did", self.device_id, domain="auth.openai.com")

    def _authorize_continue_login(
        self,
        email: str,
        index: int,
        *,
        passwordless: bool = True,
        restart_invalid_state: bool = True,
    ) -> dict:
        step(
            index,
            (
                "提交邮箱进入 passwordless 登录验证"
                if passwordless
                else "提交邮箱作为登录账号标识（不读取邮箱验证码）"
            ),
        )
        url = f"{auth_base}/api/accounts/authorize/continue"

        def send():
            headers = self._json_headers(f"{auth_base}/log-in?usernameKind=email")
            headers["openai-sentinel-token"] = build_sentinel_token(
                self.session,
                self.device_id,
                "authorize_continue",
                self.fingerprint,
                lambda message: self._diagnostic(index, message),
            )
            headers = _headers_with_clearance(headers, url, self.proxy, self.clearance_user_agent)
            return request_with_local_retry(
                self.session,
                "post",
                url,
                json={"username": {"kind": "email", "value": email}},
                headers=headers,
                allow_redirects=False,
                verify=_tls_verify(),
            )

        resp, error = send()
        if (
            restart_invalid_state
            and resp is not None
            and resp.status_code == 409
        ):
            step(index, "登录会话过期，重新发起登录授权", "yellow")
            self._reset_auth_cookies()
            self._platform_authorize(email, index, screen_hint="login_or_signup")
            resp, error = send()
        if resp is None or resp.status_code != 200:
            detail = _response_json(resp) if resp is not None else {}
            raise RuntimeError(error or f"login_continue_http_{getattr(resp, 'status_code', 'unknown')}, detail={json.dumps(detail, ensure_ascii=False)[:300]}")
        data = _response_json(resp)
        if (
            passwordless
            and ((data.get("page") or {}).get("payload") or {}).get("passwordless_disabled")
        ):
            raise RuntimeError("当前账号不支持 passwordless 登录，请换邮箱或使用已有密码重登")
        return data

    def _send_passwordless_otp(self, index: int, *, referer: str = "") -> None:
        step(index, "发送 passwordless 登录验证码")
        url = f"{auth_base}/api/accounts/passwordless/send-otp"
        headers = self._json_headers(referer or f"{auth_base}/log-in/password")
        headers = _headers_with_clearance(headers, url, self.proxy, self.clearance_user_agent)
        # Sending an OTP has side effects even when the response is lost.
        # Replaying this POST can refresh the provider cooldown while producing
        # no additional message, so the caller owns the one deliberate resend.
        resp, error = request_with_local_retry(
            self.session,
            "post",
            url,
            retry_attempts=1,
            json={},
            headers=headers,
            allow_redirects=False,
            verify=_tls_verify(),
        )
        if resp is None or resp.status_code not in (200, 201, 204):
            detail = _response_json(resp) if resp is not None else {}
            raise RuntimeError(error or f"passwordless_send_otp_http_{getattr(resp, 'status_code', 'unknown')}, detail={json.dumps(detail, ensure_ascii=False)[:300]}")

    @staticmethod
    def _is_passwordless_invalid_state(resp) -> bool:
        if resp is None or getattr(resp, "status_code", None) != 409:
            return False
        data = _response_json(resp)
        error = data.get("error") if isinstance(data, dict) else None
        if not isinstance(error, dict):
            return False
        code = str(error.get("code") or "").strip().lower()
        message = str(error.get("message") or "").strip().lower()
        return code == "invalid_state" or "sign-in session is no longer valid" in message

    def _complete_passwordless_login(self, code: str, index: int) -> dict:
        """Validate one passwordless OTP and exchange the resulting OAuth code."""
        resp, error = validate_otp(
            self.session,
            self.device_id,
            str(code or "").strip(),
            self.fingerprint,
            lambda message: self._diagnostic(index, message),
        )
        if resp is None or resp.status_code != 200:
            body = ""
            try:
                body = (resp.text or "")[:500] if resp is not None else ""
            except Exception:
                pass
            raise RuntimeError(
                error
                or f"passwordless_validate_otp_http_"
                f"{getattr(resp, 'status_code', 'unknown')}_body={body}"
            )
        data = _response_json(resp)
        continue_url = (
            str(data.get("continue_url") or "").strip()
            or f"{auth_base}/sign-in-with-chatgpt/platform/consent"
        )
        if _url_path(continue_url) == "/about-you":
            first_name, last_name = _random_name()
            step(index, "passwordless 登录验证完成，需要完善账号资料")
            self._create_account(
                f"{first_name} {last_name}",
                _random_birthdate(),
                index,
                require_platform_callback=True,
            )
            return self._exchange_registered_tokens(index)
        exchange_errors: list[str] = []
        tokens = exchange_tokens_from_continue_url(
            self.session,
            self.device_id,
            self.code_verifier,
            continue_url,
            self.proxy,
            self.clearance_user_agent,
            exchange_errors,
            self.fingerprint,
            getattr(self, "authorization_state", ""),
        )
        if not tokens:
            detail = (
                "；".join(exchange_errors[-4:])
                if exchange_errors
                else "未返回 token"
            )
            raise RuntimeError(f"passwordless token 换取失败: {detail}")
        return tokens

    def _passwordless_login(self, email: str, mailbox: dict, index: int) -> dict:
        provider = str(mailbox.get("provider") or "").strip().lower()
        if normalize_provider_type(provider) not in CANONICAL_PROVIDER_TYPES:
            raise RuntimeError(f"OpenAI 返回登录流，但邮箱来源不支持读取登录验证码: {provider or 'unknown'}")
        step(index, f"OpenAI 返回登录流，转入 passwordless 登录[{provider}]", "yellow")
        for attempt in range(2):
            if attempt:
                step(index, "登录会话失效，重新发起 passwordless 登录", "yellow")
                self._reset_auth_cookies()
                self._platform_authorize(email, index, screen_hint="login_or_signup")
            try:
                self._authorize_continue_login(email, index)
                mark_mailbox_code_boundary(mailbox)
                self._send_passwordless_otp(index)
            except RuntimeError as error:
                if attempt == 0 and _is_auth_session_invalid(error):
                    continue
                raise
            step(index, "开始等待 passwordless 登录验证码")
            code = wait_for_code(mailbox, register_proxy=self.proxy)
            if not code:
                raise RuntimeError("等待 passwordless 登录验证码超时")
            step(index, "收到 passwordless 登录验证码")
            try:
                tokens = self._complete_passwordless_login(code, index)
                break
            except RuntimeError as error:
                if attempt == 0 and _is_auth_session_invalid(error):
                    continue
                raise
        step(index, "passwordless token 换取完成")
        return tokens

    def login(
        self, email: str, mailbox: dict, index: int, *,
        registration_password: str = "",
        registration_credential_sink: Callable[[dict[str, Any]], None] | None = None,
        registration_profile: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Log in an existing account through the HAR-observed NextAuth flow."""
        with mailbox_code_transaction(mailbox, stop_check=_STOP_CHECK.get()):
            return self._login_mailbox(
                email, mailbox, index,
                registration_password=registration_password,
                registration_credential_sink=registration_credential_sink,
                registration_profile=registration_profile,
            )

    def _login_mailbox(
        self, email: str, mailbox: dict, index: int, *,
        registration_password: str = "",
        registration_credential_sink: Callable[[dict[str, Any]], None] | None = None,
        registration_profile: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if mailbox.get("_resume_registration_profile") and str(mailbox.get("address") or "").strip().lower() != email.strip().lower():
            raise RuntimeError("注册资料补全邮箱与原账号不一致")
        step(index, "开始协议登录")
        auth_start = self._complete_chatgpt_session(
            email,
            "",
            index,
            start_only=True,
        )
        landed_url = str(auth_start.get("final_url") or "")
        path = _url_path(landed_url)
        step(index, f"协议登录认证页面 · {path or '未知'}")
        if path == "/verify-your-identity":
            raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，本次补全未完成")
        if _is_chatgpt_callback_url(landed_url):
            return self._read_chatgpt_session(email, "", index)
        if path == "/about-you" and mailbox.get("_resume_registration_profile"):
            return self._finish_pending_profile(landed_url, email, index, registration_profile=registration_profile)
        if path == "/create-account/password" and mailbox.get("_resume_registration_profile"):
            return self._finish_pending_registration_password(
                email, mailbox, index, registration_password,
                credential_sink=registration_credential_sink,
                registration_profile=registration_profile,
            )
        if path in {"/log-in", "/log-in/password"}:
            identity = self._authorize_continue_login(
                email, index, restart_invalid_state=False,
            )
            identity_url, identity_page = _auth_step_details(identity)
            if _url_path(identity_url) == "/create-account/password" and mailbox.get("_resume_registration_profile"):
                return self._finish_pending_registration_password(
                    email, mailbox, index, registration_password,
                    credential_sink=registration_credential_sink,
                    registration_profile=registration_profile,
                )
            if _url_path(identity_url) == "/about-you" and mailbox.get("_resume_registration_profile"):
                return self._finish_pending_profile(identity_url, email, index, registration_profile=registration_profile)
            if (
                _url_path(identity_url) not in {"/log-in/password", "/email-verification"}
                and identity_page not in {"password_verification", "email_otp_verification"}
            ):
                raise RuntimeError(f"协议登录未进入邮箱验证步骤: page={identity_page or '未知'}")
        elif path != "/email-verification":
            raise RuntimeError(f"协议登录未进入邮箱验证步骤: path={path or '未知'}")

        validated = self._verify_login_email_otp(mailbox, index)

        continue_url, page_type = _auth_step_details(validated)
        if not continue_url:
            raise RuntimeError("协议登录 OTP 响应缺少 continue_url")
        if _url_path(continue_url) == "/about-you" or page_type == "about_you":
            if not mailbox.get("_resume_registration_profile"):
                raise RuntimeError("邮箱验证已通过，但原账号资料未完成，需要继续原注册流程")
            return self._finish_pending_profile(continue_url, email, index, registration_profile=registration_profile)

        return self._finish_login_callback(continue_url, email, index)

    def _verify_login_email_otp(self, mailbox: dict, index: int) -> dict[str, Any]:
        """Verify fresh email OTP in the current authentication transaction."""
        # Authorization can land on email-verification without issuing a fresh
        # message (or after an old code was consumed). Explicitly send in this
        # same session, then accept only mail arriving after this request.
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        if current_runtime_settings().expired():
            raise RuntimeError("protocol_account_timeout")
        mark_mailbox_code_boundary(mailbox, grace_seconds=0)
        self._send_passwordless_otp(index)
        step(index, "本次登录验证码已发送，开始等待新邮件")
        wait_for_login_code = self._one_resend_otp_waiter(
            mailbox,
            index,
            purpose="协议登录",
            resend=lambda: self._send_passwordless_otp(index),
        )

        validated = None
        for attempt in range(3):
            code = wait_for_login_code()
            try:
                validated = self._validate_otp(code, index)
                break
            except RuntimeError as error:
                if not _is_wrong_email_otp_error(error) or attempt == 2:
                    raise
                step(index, "验证码属于其他或已失效的验证请求，已排除该码并等待下一封邮件", "yellow")

        return validated

    def _one_resend_otp_waiter(
        self,
        mailbox: dict[str, Any],
        index: int,
        *,
        purpose: str,
        resend: Callable[[], Any],
        first_resend_after: float | None = None,
    ) -> Callable[[], str]:
        """Return an OTP reader that may resend once without extending its budget."""
        mail_settings = _mail_config(self.proxy)
        # Count both polling phases of this one OTP transaction. A supplier
        # outage is not evidence that an otherwise healthy mailbox timed out.
        mailbox["_pickup_request_errors"] = 0
        mailbox["_pickup_successful_polls"] = 0
        mailbox["_pickup_transaction_infra_seen"] = False
        wait_budget = max(0.0, float(mail_settings.get("wait_timeout") or 90))
        wait_started = time.monotonic()
        wait_deadline = wait_started + wait_budget
        enforce_resend_delay = first_resend_after is not None
        resend_delay = (
            max(0.0, float(first_resend_after))
            if first_resend_after is not None
            else max(1.0, float(mail_settings.get("wait_chunk") or 60))
        )
        first_wait_deadline = min(wait_deadline, wait_started + resend_delay)
        resent = False

        def ensure_otp_running() -> None:
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")
            if current_runtime_settings().expired():
                raise RuntimeError("protocol_account_timeout")

        def wait_for_next_code() -> str:
            nonlocal resent
            while True:
                ensure_otp_running()
                phase_deadline = wait_deadline if resent else first_wait_deadline
                remaining = min(
                    phase_deadline - time.monotonic(),
                    current_runtime_settings().timeout_for(wait_budget),
                )
                code = None
                if remaining > 0:
                    # Scope the shorter first poll to this task. The total
                    # budget also includes the resend and rejected-code waits.
                    mail_token = _MAIL_CONFIG.set({**mail_settings, "wait_timeout": remaining})
                    original_stop = _STOP_CHECK.get()
                    runtime = current_runtime_settings()
                    stop_token = _STOP_CHECK.set(
                        lambda: original_stop() or runtime.expired() or time.monotonic() >= wait_deadline
                    )
                    try:
                        code = wait_for_code(mailbox, register_proxy=self.proxy)
                    finally:
                        _STOP_CHECK.reset(stop_token)
                        _MAIL_CONFIG.reset(mail_token)
                ensure_otp_running()
                now = time.monotonic()
                if now >= wait_deadline:
                    raise RuntimeError(_otp_wait_timeout_message(mailbox, purpose))
                if code:
                    return code
                if enforce_resend_delay and now < phase_deadline:
                    # A provider error can return before the scoped polling
                    # window. Never turn that into an early resend: doing so
                    # repeatedly refreshes OpenAI's mail cooldown.
                    pause_until = min(phase_deadline, now + 1.0)
                    while time.monotonic() < pause_until:
                        ensure_otp_running()
                        time.sleep(min(0.2, pause_until - time.monotonic()))
                    continue
                if (
                    resent
                    or first_wait_deadline >= wait_deadline
                    or time.monotonic() >= wait_deadline
                ):
                    raise RuntimeError(_otp_wait_timeout_message(mailbox, purpose))
                # An accepted send can produce no new mail. Ask once more in
                # this same auth transaction, retaining all rejected values.
                mark_mailbox_code_boundary(mailbox, grace_seconds=0)
                ensure_otp_running()
                resent = True
                step(index, f"首轮等待未收到新验证码，在当前{purpose}会话补发一次（总等待时限不变）", "yellow")
                runtime = current_runtime_settings()
                resend_deadline = min(
                    wait_deadline,
                    runtime.deadline if runtime.deadline is not None else wait_deadline,
                )
                with activate_runtime(runtime.with_deadline(resend_deadline)):
                    resend()
                ensure_otp_running()
                if time.monotonic() >= wait_deadline:
                    raise RuntimeError(_otp_wait_timeout_message(mailbox, purpose))

        return wait_for_next_code

    def _finish_pending_registration_password(
        self, email: str, mailbox: dict, index: int, password: str, *,
        credential_sink: Callable[[dict[str, Any]], None] | None = None,
        registration_profile: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not str(password or "").strip():
            raise RuntimeError("registration_resume_password_missing: 原邮箱注册密码尚未提供")
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        step(index, "服务端要求创建注册密码，继续原邮箱注册步骤")
        mark_mailbox_code_boundary(mailbox, grace_seconds=0, reset_seen_codes=True)
        result = self._set_registration_password(email, password, index)
        if callable(credential_sink):
            credential_sink({"password": password, "password_set": True})
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        continue_url, page_type = _auth_step_details(result)
        path = _url_path(continue_url)
        if path == "/about-you" or page_type == "about_you":
            return self._finish_pending_profile(continue_url, email, index, registration_profile=registration_profile)
        if _is_chatgpt_callback_url(continue_url) or path == "/verify-your-identity":
            return self._finish_login_callback(continue_url, email, index)
        if path in {"/api/accounts/email-otp/send", "/email-verification"}:
            response = self._navigate_auth_step(continue_url, f"{auth_base}/create-account/password", index)
            if _url_path(str(getattr(response, "url", "") or "")) == "/verify-your-identity":
                raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，本次补全未完成")
        elif not continue_url:
            self._send_otp(index)
        else:
            raise RuntimeError(f"registration_password_unexpected_step: {_safe_url_for_log(continue_url)}")
        step(index, "原邮箱注册验证码已发送，等待本次新邮件")
        wait_for_registration_code = self._one_resend_otp_waiter(
            mailbox,
            index,
            purpose="注册补全",
            resend=lambda: self._send_otp(index),
        )
        for attempt in range(3):
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")
            code = wait_for_registration_code()
            try:
                validated = self._validate_otp(code, index)
                break
            except RuntimeError as error:
                if not _is_wrong_email_otp_error(error) or attempt == 2:
                    raise
                step(index, "注册补全验证码已失效，等待下一封新邮件", "yellow")
        continue_url, page_type = _auth_step_details(validated)
        if not continue_url:
            raise RuntimeError("registration_resume_otp_missing_continue_url: 原邮箱验证码响应缺少后续步骤")
        if _url_path(continue_url) == "/about-you" or page_type == "about_you":
            return self._finish_pending_profile(continue_url, email, index, registration_profile=registration_profile)
        return self._finish_login_callback(continue_url, email, index)

    def _finish_pending_profile(
        self, continue_url: str, email: str, index: int, *,
        registration_profile: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if _url_path(continue_url) == "/verify-your-identity":
            raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，本次补全未完成")
        try:
            profile = normalize_registration_profile(registration_profile)
        except ValueError:
            raise RuntimeError(
                "registration_profile_information_required: 原邮箱仍停在姓名/出生日期资料步骤；"
                "请先保存本人已确认的真实资料，并完成任何官方身份验证后再补全"
            ) from None
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        step(index, "使用已保存的注册资料继续原账号注册步骤")
        response = self._navigate_auth_step(continue_url, f"{auth_base}/email-verification", index)
        final_url = str(getattr(response, "url", "") or "").strip()
        if _url_path(final_url) == "/verify-your-identity":
            raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，本次补全未完成")
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        # Loading about-you may finish an already-submitted profile and consume
        # its callback. Read that session instead of submitting the profile again.
        # Match the full configured origin; an unrelated host's callback path
        # is never evidence that this account has completed authentication.
        final = urlparse(_absolute_auth_url(final_url))
        chatgpt_origin = urlparse(chatgpt_base)
        auth_origin = urlparse(auth_base)
        if (
            final.scheme == chatgpt_origin.scheme == "https"
            and final.netloc.lower() == chatgpt_origin.netloc.lower()
        ):
            tokens = self._read_chatgpt_session(email, "", index)
            if not isinstance(tokens, dict):
                raise RuntimeError("registration_completion_session_empty: 注册补全未获得登录会话")
            _validate_protocol_account_result(tokens, require_security_fields=False)
            step(index, "注册资料页已跳转至 ChatGPT，已验证现有会话，跳过重复提交资料")
            return tokens
        if (
            final.scheme != auth_origin.scheme
            or final.netloc.lower() != auth_origin.netloc.lower()
            or _url_path(final_url) != "/about-you"
        ):
            raise RuntimeError(
                "registration_profile_unexpected_step: 资料页已离开，停止重复提交；"
                f"final={_safe_url_for_log(final_url)}"
            )
        result = self._create_account(profile["name"], profile["birthdate"], index)
        if not isinstance(result, dict) or result.get("error") or result.get("ok") is False or result.get("success") is False:
            raise RuntimeError("registration_profile_submission_failed: 原账号资料提交失败，记录保留待补全")
        next_url, _ = _auth_step_details(result)
        if not next_url:
            raise RuntimeError("registration_profile_missing_callback: 原账号资料提交后缺少会话回调，记录保留待补全")
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        tokens = self._finish_login_callback(next_url, email, index)
        if not isinstance(tokens, dict):
            raise RuntimeError("registration_completion_session_empty: 注册补全未获得登录会话")
        _validate_protocol_account_result(tokens, require_security_fields=False)
        return tokens

    def _finish_login_callback(self, continue_url: str, email: str, index: int) -> dict[str, Any]:
        if _url_path(continue_url) == "/verify-your-identity":
            raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，本次补全未完成")
        response = self._navigate_auth_step(
            continue_url,
            f"{auth_base}/email-verification",
            index,
        )
        final_url = str(getattr(response, "url", "") or "")
        if _url_path(final_url) == "/verify-your-identity":
            raise RuntimeError("registration_identity_verification_required: 账号仍需官方身份验证，本次补全未完成")
        if not (_is_chatgpt_callback_url(continue_url) or _is_chatgpt_callback_url(final_url)):
            raise RuntimeError(
                "协议登录未完成 OAuth callback: "
                f"continue={_safe_url_for_log(continue_url)} "
                f"final={_safe_url_for_log(final_url)}"
            )
        tokens = self._read_chatgpt_session(email, "", index)
        step(index, "协议登录完成")
        return tokens

    def build_login_record(
        self,
        email: str,
        mailbox: dict[str, Any],
        tokens: dict[str, Any],
    ) -> dict[str, Any]:
        """Build the same account-store shape as registration without a password."""
        now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        fp = _browser_fingerprint(self.fingerprint)
        return {
            "email": email,
            "password": "",
            "access_token": str(tokens.get("access_token") or "").strip(),
            "refresh_token": str(tokens.get("refresh_token") or "").strip(),
            "id_token": str(tokens.get("id_token") or "").strip(),
            "session_token": str(tokens.get("session_token") or "").strip(),
            "account_id": str(tokens.get("account_id") or "").strip(),
            "plan_type": str(tokens.get("plan_type") or "free").strip(),
            "expires_at": str(tokens.get("expires_at") or "").strip(),
            "session": tokens.get("session"),
            "cookies": tokens.get("cookies"),
            "profile": tokens.get("profile") or {},
            "oauth_client_id": str(tokens.get("oauth_client_id") or "").strip(),
            "auth_flow": "chatgpt_nextauth_login",
            "password_set": False,
            "status": "正常",
            "health_status": "alive",
            "health_checked_at": now,
            "health_error": "",
            "last_reauthenticated_at": now,
            "last_token_refresh_error": "",
            "source_type": str(mailbox.get("provider") or ""),
            "created_at": now,
            "registered_at": now,
            "login_at": now,
            "proxy": self.proxy,
            "registration_method": "protocol_login",
            "fingerprint": dict(fp),
            "browser_type": f"curl_cffi/{fp['impersonate']}",
            "tls_impersonate": fp["impersonate"],
            "user_agent": fp["user_agent"],
            "sec_ch_ua": fp["sec_ch_ua"],
            "sec_ch_ua_full_version_list": fp["sec_ch_ua_full_version_list"],
            "platform_version": fp["platform_version"],
            "accept_language": fp["accept_language"],
            "locale": str(
                fp.get("locale") or fp["accept_language"].split(",", 1)[0]
            ),
            "timezone": str(fp.get("timezone") or "Asia/Tokyo"),
            "timezone_offset_min": int(fp.get("timezone_offset_min") or 0),
            "fingerprint_country": str(fp.get("country") or ""),
            "device_id": self.device_id,
            "protocol_profile_id": str(fp.get("profile_id") or ""),
            "protocol_screen": str(fp.get("screen") or ""),
            "protocol_hardware_concurrency": str(
                fp.get("hardware_concurrency") or ""
            ),
            "protocol_device_memory": str(fp.get("device_memory") or ""),
            "protocol_platform": str(fp.get("platform") or "Win32"),
            "protocol_webgl_vendor": str(fp.get("webgl_vendor") or ""),
            "protocol_webgl_renderer": str(fp.get("webgl_renderer") or ""),
            "protocol_device_pixel_ratio": str(
                fp.get("device_pixel_ratio") or ""
            ),
            "provider_type": str(mailbox.get("provider") or ""),
            "mailbox_provider_ref": str(mailbox.get("provider_ref") or ""),
        }
    def _register_user(self, email: str, password: str, index: int) -> dict[str, Any]:
        step(index, "开始提交注册密码")
        url = f"{auth_base}/api/accounts/user/register"
        headers = self._json_headers(f"{auth_base}/create-account/password")
        headers["openai-sentinel-token"] = build_sentinel_token(
            self.session,
            self.device_id,
            "username_password_create",
            self.fingerprint,
            lambda message: self._diagnostic(index, message),
        )
        headers = _headers_with_clearance(headers, url, self.proxy, self.clearance_user_agent)
        resp, error = request_with_local_retry(self.session, "post", url, json={"username": email, "password": password}, headers=headers, verify=_tls_verify())
        if _is_cloudflare_challenge(resp):
            bundle = self._refresh_cloudflare_clearance(url, index)
            if bundle is None:
                raise RuntimeError(_cloudflare_block_message(resp, reason=self.clearance_failure_reason))
            headers = self._json_headers(f"{auth_base}/create-account/password")
            headers["openai-sentinel-token"] = build_sentinel_token(
                self.session,
                self.device_id,
                "username_password_create",
                self.fingerprint,
                lambda message: self._diagnostic(index, message),
            )
            headers = _headers_with_clearance(headers, url, self.proxy, self.clearance_user_agent)
            resp, error = request_with_local_retry(self.session, "post", url, json={"username": email, "password": password}, headers=headers, verify=_tls_verify())
            if _is_cloudflare_challenge(resp):
                raise RuntimeError(_cloudflare_block_message(resp, "Cloudflare clearance 重试仍被拦截"))
        if resp is None or resp.status_code != 200:
            data = _response_json(resp) if resp is not None else {}
            if data.get("message") == "Failed to create account. Please try again.":
                step(index, "注册失败提示: 邮箱域名很可能因滥用被封禁，请更换邮箱域名", "yellow")
            detail = f", detail={json.dumps(data, ensure_ascii=False)}" if data else ""
            raise RuntimeError(error or f"user_register_http_{getattr(resp, 'status_code', 'unknown')}{detail}")
        step(index, "提交注册密码完成")
        return _response_json(resp)

    def _set_registration_password(
        self,
        email: str,
        password: str,
        index: int,
    ) -> dict[str, Any]:
        """Submit the password and reject an application-level error response."""
        if not str(password or "").strip():
            raise RuntimeError("set_password_failed: generated password is empty")
        try:
            result = self._register_user(email, password, index)
        except RuntimeError as error:
            if (failure_kind(error) != "authorization_step" or not getattr(self, "_registration_signup_started", False)
                    or getattr(self, "_registration_step_refreshed", False)):
                raise
            self._registration_step_refreshed = True
            step(index, "当前注册授权步骤失效，重新从注册入口建立原邮箱事务（仅一次）", "yellow")
            self._reset_auth_cookies()
            refreshed = self._complete_chatgpt_session(email, "", index, start_only=True, signup=True)
            kind, _ = _registration_auth_step(refreshed)
            if kind != "password":
                raise _RegistrationAuthStepChanged(refreshed) from error
            result = self._register_user(email, password, index)
        error_data = result.get("error")
        if error_data:
            code_value = (
                str(error_data.get("code") or "")
                if isinstance(error_data, dict)
                else str(error_data)
            )
            raise RuntimeError(f"set_password_failed: {code_value or error_data}")
        return result

    def _advance_registration_auth(
        self,
        email: str,
        password_candidate: str,
        mailbox: dict[str, Any],
        index: int,
        *,
        password_sink: Callable[[str], None] | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Follow the server's email/password order in one signup transaction."""
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        if current_runtime_settings().expired():
            raise RuntimeError("protocol_account_timeout")
        current = self._complete_chatgpt_session(email, "", index, start_only=True, signup=True)
        password = ""
        previous_kind = ""
        for _ in range(7):
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")
            if current_runtime_settings().expired():
                raise RuntimeError("protocol_account_timeout")
            kind, url = _registration_auth_step(current)
            self._diagnostic(index, f"按实际注册步骤继续 · {kind} {_safe_url_for_log(url)}")
            if kind in {"profile", "callback"}:
                response = self._navigate_auth_step(url, f"{auth_base}/email-verification", index)
                final_url = str(getattr(response, "url", "") or url)
                final_kind, _ = _registration_auth_step({"final_url": final_url})
                if final_kind != kind:
                    current = {"final_url": final_url}
                    previous_kind = kind
                    continue
                return {"continue_url": final_url}, password
            if kind == "password":
                if password:
                    raise RuntimeError("registration_password_step_repeated: 服务端未推进已完成的密码步骤")
                mark_mailbox_code_boundary(mailbox, grace_seconds=0, reset_seen_codes=True)
                try:
                    current = self._set_registration_password(email, password_candidate, index)
                except _RegistrationAuthStepChanged as changed:
                    current = changed.payload
                    previous_kind = kind
                    continue
                password = password_candidate
                if callable(password_sink):
                    password_sink(password)
                if not any(_auth_step_details(current)):
                    current = {"continue_url": f"{auth_base}/api/accounts/email-otp/send"}
            else:
                if previous_kind == "email":
                    raise RuntimeError("registration_email_step_repeated: 邮箱验证后服务端未返回下一步")
                step(index, "服务端要求验证邮箱，沿用当前认证会话")
                mark_mailbox_code_boundary(mailbox, grace_seconds=0, reset_seen_codes=True)
                if _url_path(url) == "/api/accounts/email-otp/send":
                    response = self._navigate_auth_step(url, f"{auth_base}/create-account/password", index)
                    final_url = str(getattr(response, "url", "") or f"{auth_base}/email-verification")
                    final_kind, _ = _registration_auth_step({"final_url": final_url})
                    if final_kind != "email":
                        current = {"final_url": final_url}
                        previous_kind = kind
                        continue
                else:
                    self._send_otp(index)
                wait_for_registration_code = self._one_resend_otp_waiter(
                    mailbox,
                    index,
                    purpose="注册",
                    resend=lambda: self._send_otp(index),
                )
                for attempt in range(3):
                    if _STOP_CHECK.get()():
                        raise JobCancelled("stop requested")
                    step(index, f"开始等待注册验证码 ({attempt + 1}/3)")
                    code = wait_for_registration_code()
                    if _STOP_CHECK.get()():
                        raise JobCancelled("stop requested")
                    try:
                        current = self._validate_otp(code, index, allow_sentinel_retry=True)
                        # The password-add transaction starts immediately after
                        # signup.  OpenAI sometimes keeps the already-verified
                        # six-digit value valid without delivering a second
                        # message.  Keep this verified value only as a bounded
                        # fallback: wait_for_code still waits for a genuinely
                        # new message first and the server validates the value
                        # again before any password is written.
                        mailbox["_post_registration_otp_fallback"] = code
                        break
                    except RuntimeError as error:
                        if not _is_wrong_email_otp_error(error) or attempt == 2:
                            raise
                        step(index, "注册验证码已失效，等待下一封新邮件", "yellow")
            previous_kind = kind
        raise RuntimeError("registration_auth_step_limit: 注册认证步骤未能在有限次数内完成")

    def _start_password_add_authorize(self, email: str, index: int) -> str:
        """Start the post-registration password-add authentication transaction."""
        fp = _browser_fingerprint(self.fingerprint)
        common = {
            "accept": "application/json",
            "accept-language": fp["accept_language"],
            "user-agent": fp["user_agent"],
            **_client_hint_headers(fp),
        }
        home_url = f"{chatgpt_base}/"
        csrf_url = f"{chatgpt_base}/api/auth/csrf"

        def fetch_csrf() -> tuple[str, Any, str]:
            csrf_headers = _headers_with_clearance(
                {**common, "referer": home_url},
                csrf_url,
                self.proxy,
                self.clearance_user_agent,
            )
            csrf_response, csrf_error = request_with_local_retry(
                self.session,
                "get",
                csrf_url,
                headers=csrf_headers,
                verify=_tls_verify(),
            )
            token = str(
                _response_json(csrf_response).get("csrfToken") or ""
            ).strip()
            return token, csrf_response, csrf_error

        # The CSRF endpoint creates its own NextAuth cookie on the common
        # path.  Avoid downloading ChatGPT's large homepage for every account;
        # use it only when a recoverable 200/400/404 CSRF response lacks a
        # token.  Transport, WAF and rate-limit failures return to the proxy
        # scheduler without spending another large response body.
        csrf_token, csrf_response, csrf_error = fetch_csrf()
        if _is_cloudflare_challenge(csrf_response):
            bundle = self._refresh_cloudflare_clearance(csrf_url, index)
            if bundle is None:
                raise RuntimeError(
                    _cloudflare_block_message(
                        csrf_response,
                        reason=self.clearance_failure_reason,
                    )
                )
            csrf_token, csrf_response, csrf_error = fetch_csrf()
        if (
            csrf_response is None
            or csrf_response.status_code != 200
            or not csrf_token
        ):
            if not _csrf_home_preheat_allowed(csrf_response, csrf_token):
                raise RuntimeError(
                    csrf_error
                    or f"password_add_chatgpt_csrf_http_{getattr(csrf_response, 'status_code', 'unknown')}"
                )
            step(index, "补密码 CSRF fast-path 未命中，回退 ChatGPT 首页预热", "yellow")
            home_headers = _headers_with_clearance(
                {**common, "accept": "text/html,application/xhtml+xml"},
                home_url,
                self.proxy,
                self.clearance_user_agent,
            )
            home, home_error = request_with_local_retry(
                self.session,
                "get",
                home_url,
                headers=home_headers,
                allow_redirects=True,
                verify=_tls_verify(),
            )
            if _is_cloudflare_challenge(home):
                bundle = self._refresh_cloudflare_clearance(home_url, index)
                if bundle is None:
                    raise RuntimeError(
                        _cloudflare_block_message(
                            home,
                            reason=self.clearance_failure_reason,
                        )
                    )
                home_headers = _headers_with_clearance(
                    {**common, "accept": "text/html,application/xhtml+xml"},
                    home_url,
                    self.proxy,
                    self.clearance_user_agent,
                )
                home, home_error = request_with_local_retry(
                    self.session,
                    "get",
                    home_url,
                    headers=home_headers,
                    allow_redirects=True,
                    verify=_tls_verify(),
                )
            if home is None or int(getattr(home, "status_code", 0) or 0) >= 400:
                raise RuntimeError(
                    home_error
                    or f"password_add_chatgpt_home_http_{getattr(home, 'status_code', 'unknown')}"
                )
            csrf_token, csrf_response, csrf_error = fetch_csrf()
        if (
            csrf_response is None
            or csrf_response.status_code != 200
            or not csrf_token
        ):
            raise RuntimeError(
                csrf_error
                or f"password_add_chatgpt_csrf_http_{getattr(csrf_response, 'status_code', 'unknown')}"
            )

        def signin(params: dict[str, str]) -> Any:
            query = urlencode(params)
            signin_url = f"{chatgpt_base}/api/auth/signin/openai?{query}"
            signin_headers = _headers_with_clearance(
                {
                    **common,
                    "content-type": "application/x-www-form-urlencoded",
                    "origin": chatgpt_base,
                    "referer": home_url,
                },
                signin_url,
                self.proxy,
                self.clearance_user_agent,
            )
            with _PASSWORD_AUTH_FLOW_GATE:
                response, error = request_with_local_retry(
                    self.session,
                    "post",
                    signin_url,
                    headers=signin_headers,
                    data={
                        "callbackUrl": home_url,
                        "csrfToken": csrf_token,
                        "json": "true",
                    },
                    allow_redirects=False,
                    verify=_tls_verify(),
                )
                payload = _response_json(response)
                authorize_url = str(
                    payload.get("url")
                    or getattr(response, "headers", {}).get("Location")
                    or ""
                ).strip()
                if (
                    response is None
                    or response.status_code >= 400
                    or not authorize_url
                ):
                    raise RuntimeError(
                        error
                        or f"password_add_signin_http_{getattr(response, 'status_code', 'unknown')}"
                    )
                return self._navigate_auth_step(authorize_url, home_url, index)

        self._diagnostic(
            index,
            "启动注册后补密码授权 "
            "reauth=password post_login_add_password=true",
        )
        response = signin(
            {
                "connection": "password",
                "ext-oai-did": self.device_id,
                "login_hint": email,
                "max_age": "0",
                "post_login_add_password": "true",
                "reauth": "password",
            }
        )
        return str(getattr(response, "url", "") or "")

    def _complete_password_add_mfa(
        self, state: dict[str, Any], totp_secret: str, index: int
    ) -> dict[str, Any]:
        """Continue the current password transaction through its existing TOTP."""
        if not str(totp_secret or "").strip():
            raise RuntimeError("password_add_existing_mfa_secret_missing")
        factor_id, factor_type = self._totp_factor(state)
        if not factor_id or factor_type != "totp":
            raise RuntimeError("password_add_missing_totp_factor")
        next_url, _ = _auth_step_details(state)
        mfa_referer = _absolute_auth_url(next_url) or f"{auth_base}/mfa-challenge"
        step(index, "补设密码需要现有 2FA，接续本次认证事务")
        self._post_auth_json(
            f"{auth_base}/api/accounts/mfa/issue_challenge",
            f"{auth_base}/email-verification",
            {"id": factor_id, "type": "totp", "force_fresh_challenge": False},
            index,
            "mfa_issue_challenge",
        )
        remaining = 30 - time.time() % 30
        if remaining < 8:
            deadline = time.monotonic() + remaining + 0.2
            while time.monotonic() < deadline:
                if _STOP_CHECK.get()():
                    raise JobCancelled("stop requested")
                time.sleep(min(0.2, max(0, deadline - time.monotonic())))
        if _STOP_CHECK.get()():
            raise JobCancelled("stop requested")
        result = self._post_auth_json(
            f"{auth_base}/api/accounts/mfa/verify",
            mfa_referer,
            {
                "id": factor_id,
                "type": "totp",
                "code": totp_code(totp_secret),
            },
            index,
            "mfa_verify",
        )
        step(index, "补设密码的现有 2FA 验证通过")
        return result

    def _start_forgot_password_authorize(self, email: str, index: int) -> str:
        """Enter the explicit forgot-password route without reusing add-password state."""
        started = self._complete_chatgpt_session(
            email,
            "route-only",
            index,
            start_only=True,
        )
        landed = str(started.get("final_url") or "").strip()
        if _url_path(landed) == "/log-in/password":
            return landed
        decision = self._authorize_continue_login(
            email,
            index,
            passwordless=False,
            restart_invalid_state=False,
        )
        next_url, page = _auth_step_details(decision)
        if _auth_step_requires_password(next_url, page):
            return next_url
        if "password" not in _auth_login_method_types(decision):
            raise RuntimeError("password_reset_password_fallback_unavailable")
        password_page = self._navigate_auth_step(
            f"{auth_base}/log-in/password",
            next_url or landed or f"{auth_base}/email-verification",
            index,
        )
        result_url = str(getattr(password_page, "url", "") or "")
        if _url_path(result_url) != "/log-in/password":
            raise RuntimeError("password_reset_password_page_unavailable")
        return result_url

    def _send_password_reset_otp(
        self,
        index: int,
        *,
        referer: str | None = None,
    ) -> dict[str, Any]:
        """Request the email OTP used by the existing-password reset route."""
        step(index, "已有密码未知，开始发送密码重置验证码", "yellow")
        url = f"{auth_base}/api/accounts/password/send-otp"
        headers = _headers_with_clearance(
            self._json_headers(referer or f"{auth_base}/log-in/password"),
            url,
            self.proxy,
            self.clearance_user_agent,
        )
        headers["x-access-flow-invocation-id"] = str(uuid.uuid4())
        with _PASSWORD_AUTH_FLOW_GATE:
            resp, error = request_with_local_retry(
                self.session,
                "post",
                url,
                retry_attempts=1,
                headers=headers,
                verify=_tls_verify(),
            )
        if resp is None or resp.status_code != 200:
            data = _response_json(resp) if resp is not None else {}
            detail = f", detail={json.dumps(data, ensure_ascii=False)}" if data else ""
            raise RuntimeError(
                error
                or f"password_reset_send_otp_http_{getattr(resp, 'status_code', 'unknown')}{detail}"
            )
        step(index, "密码重置验证码已发送")
        return _response_json(resp)

    def _add_password(
        self,
        password: str,
        index: int,
        *,
        reset_existing: bool = False,
    ) -> dict[str, Any]:
        """Add a new password or reset an existing password after email OTP."""
        if not str(password or "").strip():
            raise RuntimeError("set_password_failed: generated password is empty")
        action = "重置" if reset_existing else "补充"
        step(index, f"开始{action}账号密码")
        endpoint = "reset" if reset_existing else "add"
        url = f"{auth_base}/api/accounts/password/{endpoint}"
        referer = f"{auth_base}/reset-password/new-password"

        def send():
            headers = self._json_headers(referer)
            headers["x-access-flow-invocation-id"] = str(uuid.uuid4())
            headers.update(_build_sentinel_headers(
                self.session,
                self.device_id,
                "password_reset",
                self.fingerprint,
                lambda message: self._diagnostic(index, message),
            ))
            headers = _headers_with_clearance(
                headers, url, self.proxy, self.clearance_user_agent
            )
            with _PASSWORD_AUTH_FLOW_GATE:
                return request_with_local_retry(
                    self.session,
                    "post",
                    url,
                    retry_attempts=1,
                    json={"password": password},
                    headers=headers,
                    verify=_tls_verify(),
                )

        resp, error = send()
        if _is_cloudflare_challenge(resp):
            bundle = self._refresh_cloudflare_clearance(url, index)
            if bundle is None:
                raise RuntimeError(
                    _cloudflare_block_message(
                        resp, reason=self.clearance_failure_reason
                    )
                )
            resp, error = send()
            if _is_cloudflare_challenge(resp):
                raise RuntimeError(
                    _cloudflare_block_message(resp, "Cloudflare clearance 重试仍被拦截")
                )
        if resp is None or resp.status_code != 200:
            data = _response_json(resp) if resp is not None else {}
            detail = f", detail={json.dumps(data, ensure_ascii=False)}" if data else ""
            operation = "password_reset" if reset_existing else "password_add"
            raise RuntimeError(
                error
                or f"{operation}_http_{getattr(resp, 'status_code', 'unknown')}{detail}"
            )
        step(index, f"{action}账号密码完成")
        return _response_json(resp)

    def _complete_post_registration_password(
        self,
        email: str,
        password: str,
        mailbox: dict[str, Any],
        index: int,
        *,
        totp_secret: str = "",
        skip_existing_password: bool = False,
        credential_sink: Callable[[dict[str, Any]], None] | None = None,
        password_checkpoint: Callable[[str, str], None] | None = None,
        password_boundary: Callable[[dict[str, Any]], None] | None = None,
        verify_reset_login: bool = True,
        direct_password_reset: bool = False,
        allow_password_add_fallback: bool = False,
    ) -> str:
        """Run the second OTP transaction used by the password-add HAR flow."""
        password_add_fallback_used = False
        def reset_transaction_identity() -> None:
            # A fresh auth transaction must not become a fresh account
            # identity. Keep the account fingerprint and oai device id; only
            # discard transaction cookies/state before retrying.
            self._reset_auth_cookies()
            self._sync_session_identity()

        def start_with_retry(*, fresh: bool) -> str:
            nonlocal direct_password_reset, password_add_fallback_used
            if fresh:
                reset_transaction_identity()
            # A new password transaction may legitimately reuse the same
            # six-digit value. The timestamp boundary, rather than value
            # deduplication, separates it from the registration transaction.
            mark_mailbox_code_boundary(
                mailbox,
                grace_seconds=0,
                reset_seen_codes=True,
            )
            if callable(password_boundary):
                password_boundary(mailbox)
            for authorize_attempt in range(2):
                try:
                    return (
                        self._start_forgot_password_authorize(email, index)
                        if direct_password_reset
                        else self._start_password_add_authorize(email, index)
                    )
                except RuntimeError as error:
                    if authorize_attempt >= 1:
                        raise
                    if (
                        direct_password_reset
                        and "password_reset_password_fallback_unavailable" in str(error)
                    ):
                        if not allow_password_add_fallback:
                            raise
                        # No password login method means the saved checkpoint
                        # has not proved that a password exists. Try the
                        # add-password route once for this same account.
                        direct_password_reset = False
                        password_add_fallback_used = True
                        step(index, "未发现已有密码登录方式，改试补设密码", "yellow")
                    if _auth_error_has_code(error, "rate_limit_exceeded"):
                        # Let the outer transaction apply the longer backoff;
                        # retrying here would issue six auth starts per account.
                        raise
                    reset_transaction_identity()
                    mark_mailbox_code_boundary(
                        mailbox,
                        grace_seconds=0,
                        reset_seen_codes=True,
                    )
                    if callable(password_boundary):
                        password_boundary(mailbox)
                    delay = (
                        random.uniform(2.0, 4.0)
                        if _auth_error_has_code(error, "rate_limit_exceeded")
                        else 1.0
                    )
                    step(
                        index,
                        f"补密码授权启动失败，{delay:.1f}s 后重建认证事务",
                        "yellow",
                    )
                    time.sleep(delay)
            raise RuntimeError("password_authorize_start_exhausted")

        def run_transaction(
            *,
            fresh: bool,
            force_password_reset: bool,
        ) -> tuple[dict[str, Any], bool]:
            start_url = start_with_retry(fresh=fresh)
            if direct_password_reset and _url_path(start_url) != "/log-in/password":
                raise RuntimeError("password_reset_password_page_unavailable")
            reset_existing = (
                (force_password_reset and not password_add_fallback_used)
                or _url_path(start_url) == "/log-in/password"
            )
            if reset_existing:
                if direct_password_reset:
                    reset_page = self._navigate_auth_step(
                        f"{auth_base}/reset-password",
                        start_url,
                        index,
                    )
                    if _url_path(str(getattr(reset_page, "url", "") or "")) != "/reset-password":
                        raise RuntimeError("password_reset_page_unavailable")
                self._diagnostic(
                    index,
                    (
                        "补密码授权识别到已有密码，注册任务直接跳过，"
                        "不发送密码重置验证码"
                        if skip_existing_password
                        else "补密码授权识别到已有密码，切换邮箱 OTP 密码重置协议"
                    ),
                )
                if skip_existing_password:
                    raise PasswordResetRequired(
                        f"existing_password_route={_url_path(start_url) or '/log-in/password'}",
                        email=email,
                    )
                if direct_password_reset:
                    if callable(password_boundary):
                        password_boundary(mailbox)
                    mark_mailbox_code_boundary(
                        mailbox,
                        grace_seconds=35,
                        reset_seen_codes=True,
                    )
                self._send_password_reset_otp(
                    index,
                    referer=(
                        f"{auth_base}/reset-password"
                        if direct_password_reset
                        else None
                    ),
                )
            elif _url_path(start_url) == "/email-verification":
                # The settings page's browser code normally sends this OTP.
                # Navigating to the page alone never performs that action.
                step(index, "补密码授权已就绪，发送本轮新的邮箱验证码")
                self._send_passwordless_otp(index, referer=f"{auth_base}/email-verification")

            resend_password_code = (
                (
                    lambda: self._send_password_reset_otp(
                        index,
                        referer=(
                            f"{auth_base}/reset-password"
                            if direct_password_reset
                            else None
                        ),
                    )
                )
                if reset_existing
                else (
                    lambda: self._send_passwordless_otp(
                        index,
                        referer=f"{auth_base}/email-verification",
                    )
                )
            )
            wait_for_password_code = self._one_resend_otp_waiter(
                mailbox,
                index,
                purpose="补密码",
                resend=resend_password_code,
                # Keep the total 180-second budget, but only make the one
                # deliberate resend after OpenAI's observed mail cooldown.
                first_resend_after=float(
                    _mail_config(self.proxy).get(
                        "password_otp_resend_delay",
                        125,
                    )
                ),
            )

            validated: dict[str, Any] | None = None
            max_otp_attempts = 3
            for otp_attempt in range(max_otp_attempts):
                step(index, f"开始等待补密码验证码 ({otp_attempt + 1}/{max_otp_attempts})")
                code = wait_for_password_code()
                if mailbox.pop("_post_registration_otp_fallback_used", False):
                    step(
                        index,
                        "补密码邮件未产生新验证码，复用本轮已验证的注册验证码",
                        "yellow",
                    )
                step(index, "收到补密码验证码")
                try:
                    validated = self._validate_otp(
                        code,
                        index,
                        allow_sentinel_retry=True,
                    )
                    break
                except RuntimeError as error:
                    if (
                        _is_wrong_email_otp_error(error)
                        and otp_attempt + 1 < max_otp_attempts
                    ):
                        step(
                            index,
                            "补密码验证码被服务端判定错误，已排除本次候选并继续等待新码",
                            "yellow",
                        )
                        continue
                    raise
            if not isinstance(validated, dict):
                raise RuntimeError("password_add_otp_validate_empty_response")
            continue_url, page_type = _auth_step_details(validated)
            if page_type == "mfa_challenge":
                validated = self._complete_password_add_mfa(
                    validated,
                    totp_secret,
                    index,
                )
                continue_url, page_type = _auth_step_details(validated)
            self._diagnostic(
                index,
                "补密码 OTP 后认证分支 "
                f"page_type={page_type or '?'} continue={_safe_url_for_log(continue_url)}",
            )
            if _url_path(continue_url) != "/reset-password/new-password":
                raise RuntimeError(
                    "password_add_unexpected_auth_step: "
                    f"{_safe_url_for_log(continue_url)}"
                )
            # Submit directly after OTP validation. Reloading the new-password
            # page rotates auth-session cookies on some servers and turns a
            # valid transaction into a 409 invalid_state response.
            if callable(password_checkpoint):
                password_checkpoint(password, "prepared")
            elif callable(credential_sink):
                credential_sink({
                    "security_password_candidate": password,
                    "security_password_change_pending": True,
                    "security_password_change_phase": "prepared",
                })
            password_result = (
                self._add_password(password, index, reset_existing=True)
                if reset_existing
                else self._add_password(password, index)
            )
            if callable(password_checkpoint):
                password_checkpoint(password, "submitted")
            elif callable(credential_sink):
                credential_sink({
                    "password": password,
                    "password_set": True,
                    "security_password_candidate": password,
                    "security_password_change_pending": True,
                    "security_password_change_phase": "submitted",
                })
            return password_result, reset_existing

        force_password_reset = direct_password_reset
        password_result: dict[str, Any] | None = None
        reset_existing = False
        password_submission_prepared = False
        for transaction_attempt in range(3):
            try:
                password_submission_prepared = False
                original_checkpoint = password_checkpoint
                if callable(original_checkpoint):
                    def tracked_checkpoint(candidate: str, phase: str) -> None:
                        nonlocal password_submission_prepared
                        original_checkpoint(candidate, phase)
                        if phase == "prepared":
                            password_submission_prepared = True
                    password_checkpoint = tracked_checkpoint
                password_result, reset_existing = run_transaction(
                    fresh=transaction_attempt > 0,
                    force_password_reset=force_password_reset,
                )
                break
            except RuntimeError as error:
                password_already_set = _auth_error_has_code(
                    error,
                    "password_already_set",
                )
                if password_submission_prepared and not password_already_set:
                    # The password POST may have reached the server even when
                    # its response was lost. Reconcile the saved candidate in
                    # a fresh task; never replay a state-changing request here.
                    raise
                invalid_state = _is_auth_session_invalid(error)
                auth_rate_limited = _auth_error_has_code(
                    error,
                    "rate_limit_exceeded",
                )
                auth_error_page = _auth_error_has_code(
                    error,
                    "auth_step_error_page",
                )
                if transaction_attempt >= 2 or not (
                    invalid_state
                    or password_already_set
                    or auth_rate_limited
                    or auth_error_page
                ):
                    raise
                if password_already_set:
                    if password_add_fallback_used:
                        raise RuntimeError(
                            "password_state_conflict_after_fallback: 补设密码仍提示已有密码，停止自动尝试"
                        ) from error
                    if skip_existing_password:
                        raise PasswordResetRequired(
                            "password_already_set", email=email
                        ) from error
                    force_password_reset = True
                    step(
                        index,
                        "账号密码已存在，正在重建认证事务并切换密码重置",
                        "yellow",
                    )
                elif auth_rate_limited:
                    delay = random.uniform(10.0, 14.0) * (2 ** transaction_attempt)
                    step(
                        index,
                        f"补密码授权触发频率限制，{delay:.1f}s 后重建认证事务",
                        "yellow",
                    )
                    time.sleep(delay)
                elif auth_error_page:
                    step(
                        index,
                        "补密码授权进入错误页，正在重建整段认证事务",
                        "yellow",
                    )
                else:
                    step(
                        index,
                        "补密码认证状态已失效，正在重建整段认证事务",
                        "yellow",
                    )
        if not isinstance(password_result, dict):
            raise RuntimeError("password_transaction_empty_response")
        error_data = password_result.get("error")
        if error_data:
            code_value = (
                str(error_data.get("code") or "")
                if isinstance(error_data, dict)
                else str(error_data)
            )
            raise RuntimeError(f"set_password_failed: {code_value or error_data}")
        if reset_existing:
            if not verify_reset_login:
                step(
                    index,
                    "邮箱验证码重置密码已获服务端确认；账密登录留待独立事务复核",
                )
                return password
            if str(totp_secret or "").strip():
                step(
                    index,
                    "密码重置已提交，正在用保存的 TOTP 验证新密码",
                    "yellow",
                )
                credential_tokens = self.login_with_password_totp(
                    email,
                    password,
                    totp_secret,
                    index,
                )
                if callable(credential_sink):
                    credential_sink(dict(credential_tokens or {}))
                return password
            next_url, next_page_type = _auth_step_details(password_result)
            normalized_next_page = (
                str(next_page_type or "").strip().lower().replace("-", "_")
            )
            if (
                normalized_next_page == "mfa_challenge"
                or "/mfa-challenge" in str(next_url or "").lower()
            ):
                raise RuntimeError(
                    "password_reset_existing_mfa_secret_missing: "
                    f"{_safe_url_for_log(next_url)}"
                )
            if next_url:
                self._navigate_auth_step(
                    next_url,
                    f"{auth_base}/reset-password/new-password",
                    index,
                )
            step(index, "密码重置完成，继续建立会话并创建 TOTP")
            return password
        if not verify_reset_login:
            step(
                index,
                "邮箱验证码补设密码已获服务端确认；账密登录留待独立事务复核",
            )
            return password
        next_url, next_page_type = _auth_step_details(password_result)
        normalized_next_page = str(next_page_type or "").strip().lower().replace("-", "_")
        if (
            str(totp_secret or "").strip()
            and (
                normalized_next_page == "mfa_challenge"
                or "/mfa-challenge" in str(next_url or "").lower()
            )
        ):
            step(
                index,
                "密码已提交，认证进入现有 MFA challenge，正在用保存的 TOTP 完成确认",
                "yellow",
            )
            credential_tokens = self.login_with_password_totp(
                email,
                password,
                totp_secret,
                index,
            )
            if callable(credential_sink):
                credential_sink(dict(credential_tokens or {}))
            return password
        if not next_url or not _is_chatgpt_callback_url(next_url):
            raise RuntimeError(
                "password_add_missing_callback: "
                f"{_safe_url_for_log(next_url)}"
            )
        self._navigate_auth_step(
            next_url,
            f"{auth_base}/reset-password/new-password",
            index,
        )
        return password

    def _send_otp(self, index: int) -> None:
        step(index, "开始发送验证码")
        url = f"{auth_base}/api/accounts/email-otp/send"
        headers = _headers_with_clearance(self._navigate_headers(f"{auth_base}/create-account/password"), url, self.proxy, self.clearance_user_agent)
        resp, error = request_with_local_retry(self.session, "get", url, headers=headers, allow_redirects=True, verify=_tls_verify())
        if _is_cloudflare_challenge(resp):
            bundle = self._refresh_cloudflare_clearance(url, index)
            if bundle is None:
                raise RuntimeError(_cloudflare_block_message(resp, reason=self.clearance_failure_reason))
            headers = _headers_with_clearance(self._navigate_headers(f"{auth_base}/create-account/password"), url, self.proxy, self.clearance_user_agent)
            resp, error = request_with_local_retry(self.session, "get", url, headers=headers, allow_redirects=True, verify=_tls_verify())
            if _is_cloudflare_challenge(resp):
                raise RuntimeError(_cloudflare_block_message(resp, "Cloudflare clearance 重试仍被拦截"))
        if resp is None or resp.status_code not in (200, 302):
            raise RuntimeError(error or f"send_otp_http_{getattr(resp, 'status_code', 'unknown')}")
        step(index, "发送验证码完成")

    def _validate_otp(
        self,
        code: str,
        index: int,
        *,
        allow_sentinel_retry: bool = True,
    ) -> dict[str, Any]:
        step(index, "开始校验验证码")
        resp, error = validate_otp(
            self.session,
            self.device_id,
            code,
            self.fingerprint,
            lambda message: self._diagnostic(index, message),
            allow_sentinel_retry=allow_sentinel_retry,
        )
        if resp is None or resp.status_code != 200:
            body = ""
            try:
                body = (resp.text or "")[:500] if resp is not None else ""
            except Exception:
                pass
            raise RuntimeError(error or f"validate_otp_http_{getattr(resp, 'status_code', 'unknown')}_body={body}")
        step(index, "验证码校验完成")
        return _response_json(resp)

    def _create_account(
        self,
        name: str,
        birthdate: str,
        index: int,
        *,
        require_platform_callback: bool = False,
    ) -> dict[str, Any]:
        step(index, "开始创建账号资料")
        url = f"{auth_base}/api/accounts/create_account"
        headers = self._json_headers(f"{auth_base}/about-you")

        # 使用新的 Sentinel 函数，同时获取 Sentinel Token 和 SO Token
        fp = _browser_fingerprint(self.fingerprint)
        sentinel_token, so_token, _oai_sc = build_sentinel_with_so_token(
            self.session,
            self.device_id,
            "oauth_create_account",
            user_agent=fp["user_agent"],
            sec_ch_ua=fp["sec_ch_ua"],
            diagnostic=lambda message: self._diagnostic(index, message),
            sid=str(fp.get("sentinel_sid") or ""),
            device_profile=fp,
        )
        _set_oai_sc_cookie(self.session, _oai_sc)

        headers["openai-sentinel-token"] = sentinel_token
        if so_token:
            headers["openai-sentinel-so-token"] = so_token

        headers = _headers_with_clearance(headers, url, self.proxy, self.clearance_user_agent)
        resp, error = request_with_local_retry(self.session, "post", url, json={"name": name, "birthdate": birthdate}, headers=headers, verify=_tls_verify())
        if _is_cloudflare_challenge(resp):
            bundle = self._refresh_cloudflare_clearance(url, index)
            if bundle is None:
                raise RuntimeError(_cloudflare_block_message(resp, reason=self.clearance_failure_reason))
            headers = self._json_headers(f"{auth_base}/about-you")

            # 重新生成 Sentinel Token 和 SO Token
            sentinel_token, so_token, _oai_sc = build_sentinel_with_so_token(
                self.session,
                self.device_id,
                "oauth_create_account",
                user_agent=fp["user_agent"],
                sec_ch_ua=fp["sec_ch_ua"],
                diagnostic=lambda message: self._diagnostic(index, message),
                sid=str(fp.get("sentinel_sid") or ""),
                device_profile=fp,
            )
            _set_oai_sc_cookie(self.session, _oai_sc)

            headers["openai-sentinel-token"] = sentinel_token
            if so_token:
                headers["openai-sentinel-so-token"] = so_token

            headers = _headers_with_clearance(headers, url, self.proxy, self.clearance_user_agent)
            resp, error = request_with_local_retry(self.session, "post", url, json={"name": name, "birthdate": birthdate}, headers=headers, verify=_tls_verify())
            if _is_cloudflare_challenge(resp):
                raise RuntimeError(_cloudflare_block_message(resp, "Cloudflare clearance 重试仍被拦截"))
        if resp is None or resp.status_code not in (200, 302):
            data = _response_json(resp) if resp is not None else {}
            create_error = data.get("error") if isinstance(data, dict) else None
            error_code = (
                str(create_error.get("code") or "").strip()
                if isinstance(create_error, dict)
                else str(create_error or "").strip()
            )
            if error_code in {
                "invalid_auth_step",
                "user_already_exists",
                "username_already_exists",
            }:
                step(
                    index,
                    f"创建账号资料返回可恢复状态: {error_code}",
                    "yellow",
                )
                return data
            if data.get("message") == "Failed to create account. Please try again.":
                step(index, "创建账号失败提示: 邮箱域名很可能因滥用被封禁，请更换邮箱域名", "yellow")
            detail = f", detail={json.dumps(data, ensure_ascii=False)}" if data else ""
            raise RuntimeError(error or f"create_account_http_{getattr(resp, 'status_code', 'unknown')}{detail}")
        data = _response_json(resp)
        callback_params = (
            extract_oauth_callback_params_from_url(str(data.get("continue_url") or "").strip())
            or extract_oauth_callback_params_from_url(str(getattr(resp, "headers", {}).get("Location") or "").strip())
            or extract_oauth_callback_params_from_url(str(getattr(resp, "url", "") or "").strip())
        )
        if callback_params and not _callback_state_matches(
            callback_params, getattr(self, "authorization_state", "")
        ):
            raise RuntimeError("create_account_callback_state_mismatch")
        self.platform_auth_code = str((callback_params or {}).get("code") or "").strip()
        if require_platform_callback and not self.platform_auth_code:
            continue_hint = str(data.get("continue_url") or getattr(resp, "headers", {}).get("Location") or getattr(resp, "url", "") or "")
            raise RuntimeError(f"create_account_missing_callback: continue={_safe_url_for_log(continue_hint)}")
        step(index, "创建账号资料完成")
        return data

    def _exchange_registered_tokens(self, index: int) -> dict:
        step(index, "开始换 token")
        if not self.platform_auth_code:
            raise RuntimeError("token换取失败: 缺少 OAuth callback code")
        exchange_errors: list[str] = []
        tokens = request_platform_oauth_token(self.session, self.platform_auth_code, self.code_verifier, exchange_errors, self.fingerprint)
        if not tokens:
            detail = "；".join(exchange_errors[-3:]) if exchange_errors else "未返回 token"
            raise RuntimeError(f"token换取失败: {detail}")
        step(index, "token 换取完成")
        return tokens

    def _build_registration_record(
        self,
        email: str,
        password: str,
        tokens: dict[str, Any],
        mfa_result: dict[str, Any],
        source_type: str,
        mailbox: dict[str, Any],
        *,
        registration_state: str = "complete",
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        fp = _browser_fingerprint(self.fingerprint)
        record = {
            "email": email,
            "password": password,
            "access_token": str(tokens.get("access_token") or "").strip(),
            "refresh_token": str(tokens.get("refresh_token") or "").strip(),
            "id_token": str(tokens.get("id_token") or "").strip(),
            "session_token": str(tokens.get("session_token") or "").strip(),
            "account_id": str(tokens.get("account_id") or "").strip(),
            "plan_type": str(tokens.get("plan_type") or "free").strip(),
            "expires_at": str(tokens.get("expires_at") or "").strip(),
            "session": tokens.get("session"),
            "cookies": tokens.get("cookies"),
            "profile": tokens.get("profile") or {},
            "oauth_client_id": str(tokens.get("oauth_client_id") or "").strip(),
            "auth_flow": "chatgpt_nextauth",
            "password_set": bool(password),
            "mfa_enabled": bool(mfa_result.get("mfa_enabled")),
            "mfa_factor_type": str(mfa_result.get("mfa_factor_type") or ""),
            "mfa_factor_id": str(mfa_result.get("mfa_factor_id") or ""),
            "totp_secret": str(mfa_result.get("totp_secret") or ""),
            "mfa_enrollment_pending": bool(mfa_result.get("mfa_enrollment_pending")),
            "registration_state": registration_state,
            "source_type": source_type,
            "created_at": now,
            "registered_at": now,
            "proxy": self.proxy,
            "network_exit": dict(self.network_exit),
            "registration_method": "protocol",
            # Persist the complete account-scoped identity as one object. The
            # flattened fields below remain for backwards compatibility, but
            # retries and later security recovery must restore this exact
            # profile, including profile_id/sentinel_sid.
            "fingerprint": dict(fp),
            "browser_type": f"curl_cffi/{fp['impersonate']}",
            "tls_impersonate": fp["impersonate"],
            "user_agent": fp["user_agent"],
            "sec_ch_ua": fp["sec_ch_ua"],
            "sec_ch_ua_full_version_list": fp["sec_ch_ua_full_version_list"],
            "platform_version": fp["platform_version"],
            "accept_language": fp["accept_language"],
            "locale": str(
                fp.get("locale") or fp["accept_language"].split(",", 1)[0]
            ),
            "timezone": str(fp.get("timezone") or "Asia/Tokyo"),
            "timezone_offset_min": int(fp.get("timezone_offset_min") or 0),
            "fingerprint_country": str(fp.get("country") or ""),
            "device_id": self.device_id,
            "protocol_profile_id": str(fp.get("profile_id") or ""),
            "protocol_screen": str(fp.get("screen") or ""),
            "protocol_hardware_concurrency": str(fp.get("hardware_concurrency") or ""),
            "protocol_device_memory": str(fp.get("device_memory") or ""),
            "protocol_platform": str(fp.get("platform") or "Win32"),
            "protocol_webgl_vendor": str(fp.get("webgl_vendor") or ""),
            "protocol_webgl_renderer": str(fp.get("webgl_renderer") or ""),
            "protocol_device_pixel_ratio": str(
                fp.get("device_pixel_ratio") or ""
            ),
            "provider_type": str(mailbox.get("provider") or ""),
            "mailbox_provider_ref": str(mailbox.get("provider_ref") or ""),
        }
        if getattr(self, "phone_verification_meta", None):
            record.update(dict(self.phone_verification_meta))
        if mailbox.get("_registration_remote_created"):
            try:
                registration_profile = normalize_registration_profile(
                    mailbox.get("_registration_profile")
                )
            except ValueError:
                registration_profile = None
            if registration_profile is not None:
                record.update(
                    registration_profile=registration_profile,
                    registration_profile_required=False,
                    remote_profile_created=True,
                )
        return record

    def register(
        self,
        index: int,
        *,
        partial_sink: Callable[[dict[str, Any]], None] | None = None,
    ) -> dict:
        def ensure_running() -> None:
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")

        ensure_running()
        self._log_identity(index)
        step(index, "开始创建邮箱")
        mailbox = create_mailbox(_FIXED_EMAIL.get(), register_proxy=self.proxy)
        mailbox["_allow_serialized_scope_code"] = True
        try:
            with account_operation(str(mailbox.get("address") or ""), stop_check=_STOP_CHECK.get()):
                with mailbox_code_transaction(mailbox, stop_check=_STOP_CHECK.get()):
                    return self._register_mailbox(index, mailbox, partial_sink=partial_sink)
        except Exception:
            if not mailbox.get("_registration_auth_started"):
                release_mailbox(mailbox)
            raise

    def _register_mailbox(self, index: int, mailbox: dict, *, partial_sink=None) -> dict:
        def ensure_running() -> None:
            if _STOP_CHECK.get()():
                raise JobCancelled("stop requested")

        email = str(mailbox.get("address") or "").strip()
        if not email:
            release_mailbox(mailbox)
            raise RuntimeError("邮箱服务未返回 address")
        label = str(mailbox.get("label") or "")
        step(index, f"邮箱创建完成[{label}]: {email}", email=email)
        try:
            password_candidate = _random_password()
            password = ""
            mfa_result: dict[str, Any] = {}
            first_name, last_name = _random_name()
            birthdate = _random_birthdate()
            mailbox["_registration_profile"] = normalize_registration_profile({
                "name": f"{first_name} {last_name}",
                "birthdate": birthdate,
                "source": "generated_test",
                "test_confirmed": True,
                "confirmed": False,
            })
            source_type = (
                "microsoft"
                if str(mailbox.get("provider") or "") == "outlook_token"
                else "web"
            )
            defer_security = bool(
                current_runtime_settings().defer_security_after_account_created
            )

            def persist_security_pending(
                snapshot_tokens: dict[str, Any] | None = None,
                *,
                announce: bool = False,
                progress: dict[str, Any] | None = None,
            ) -> None:
                snapshot = snapshot_tokens or {}
                if not callable(partial_sink) or not (
                    mailbox.get("_registration_remote_created") or mailbox.get("_registration_session_established")
                ):
                    return
                record = self._build_registration_record(
                        email,
                        password,
                        snapshot,
                        mfa_result,
                        source_type,
                        mailbox,
                        registration_state="security_pending",
                    )
                if mailbox.get("_registration_remote_created"):
                    record.update(
                        remote_account_created=True,
                        remote_profile_created=True,
                        registration_profile=dict(mailbox["_registration_profile"]),
                        registration_profile_required=False,
                    )
                if not mailbox.get("_registration_session_established"):
                    record["registration_state"] = "registration_incomplete"
                record.update(progress or {})
                partial_sink(record)
                if announce:
                    step(
                        index,
                        "已保存当前注册凭据和进度；中断后可继续补全密码与 TOTP 2FA",
                        "yellow",
                    )

            def remember_password(confirmed_password: str) -> None:
                nonlocal password
                password = confirmed_password
                persist_security_pending(announce=True)

            def remember_password_progress(update: dict[str, Any]) -> None:
                nonlocal password
                confirmed = str(update.get("password") or "").strip()
                if confirmed and update.get("password_set") is True:
                    password = confirmed
                persist_security_pending(progress=update)

            def remember_password_checkpoint(candidate: str, phase: str) -> None:
                update: dict[str, Any] = {
                    "security_password_candidate": candidate,
                    "security_password_change_pending": True,
                    "security_password_change_phase": phase,
                }
                if phase == "submitted":
                    update.update(password=candidate, password_set=True)
                remember_password_progress(update)

            mark_mailbox_code_boundary(mailbox)
            mailbox["_registration_auth_started"] = True
            verified_step, password = self._advance_registration_auth(
                email,
                password_candidate,
                mailbox,
                index,
                password_sink=remember_password,
            )
            ensure_running()
            continue_url, _ = _auth_step_details(verified_step)
            if _is_chatgpt_callback_url(continue_url):
                tokens = self._read_chatgpt_session(email, password, index)
                mailbox["_registration_session_established"] = True
                persist_security_pending(tokens, announce=True)
                ensure_running()
                if not password and not defer_security:
                    password = self._complete_post_registration_password(
                        email,
                        password_candidate,
                        mailbox,
                        index,
                        skip_existing_password=True,
                        credential_sink=remember_password_progress,
                        password_checkpoint=remember_password_checkpoint,
                    )
                    ensure_running()
                    persist_security_pending(tokens, announce=True)
                    tokens = self._read_chatgpt_session(email, password, index)
            else:
                create_result = self._create_account(
                    f"{first_name} {last_name}",
                    birthdate,
                    index,
                )
                create_error = create_result.get("error")
                if create_error:
                    error_code = (
                        str(create_error.get("code") or "")
                        if isinstance(create_error, dict)
                        else str(create_error)
                    )
                    raise RuntimeError(f"create_account_failed: {error_code or create_error}")
                # Preserve the server-confirmed profile creation before a
                # cancellation or callback failure can lose this identity.
                mailbox["_registration_remote_created"] = True
                persist_security_pending(announce=True)
                ensure_running()
                kind, create_continue = _registration_auth_step(create_result)
                if kind == "add_phone":
                    step(index, "注册流程要求手机验证，开始 Hero-SMS 自动接码", "yellow")
                    create_continue = self._complete_add_phone(create_continue, index)
                    if not create_continue:
                        raise RuntimeError("phone_verification_missing_continue_url")
                    response = self._navigate_auth_step(
                        create_continue,
                        f"{auth_base}/phone-verification",
                        index,
                    )
                elif kind == "callback":
                    response = self._navigate_auth_step(
                        create_continue,
                        f"{auth_base}/about-you",
                        index,
                    )
                else:
                    raise RuntimeError(f"registration_profile_unexpected_step: {_safe_url_for_log(create_continue)}")
                final_kind, final_url = _registration_auth_step({
                    "final_url": str(getattr(response, "url", "") or create_continue),
                })
                if final_kind != "callback":
                    raise RuntimeError(f"registration_profile_unexpected_step: {_safe_url_for_log(final_url)}")
                ensure_running()
                tokens = self._read_chatgpt_session(email, password, index)
                mailbox["_registration_session_established"] = True
                persist_security_pending(tokens, announce=True)
                if not password and not defer_security:
                    password = self._complete_post_registration_password(
                        email, password_candidate, mailbox, index, skip_existing_password=True,
                        credential_sink=remember_password_progress,
                        password_checkpoint=remember_password_checkpoint,
                    )
                    ensure_running()
                    persist_security_pending(tokens, announce=True)
                    tokens = self._read_chatgpt_session(email, password, index)
            persist_security_pending(tokens)
            if defer_security:
                step(
                    index,
                    "账号和会话已建立；主线程立即释放，密码与 TOTP 交副线程补全",
                    "green",
                )
            elif current_runtime_settings().enable_totp_after_register:
                def remember_mfa(update: dict) -> None:
                    mfa_result.update(update)
                    persist_security_pending(tokens)
                mfa_result = self._enroll_totp(tokens, index, checkpoint_sink=remember_mfa)
            else:
                step(
                    index,
                    "协议注册已跳过即时 TOTP 2FA，账号以 security_pending 保存，后续可批量补全",
                    "yellow",
                )
            tokens["refresh_token"] = ""
            tokens["id_token"] = ""
        except JobCancelled:
            if mailbox.get("_registration_auth_started"):
                mark_mailbox_result(
                    mailbox,
                    success=False,
                    error="partial_registration_otp_already_sent",
                )
            else:
                release_mailbox(mailbox)
            raise
        except PasswordResetRequired as error:
            mark_mailbox_result(
                mailbox,
                success=False,
                error=PasswordResetRequired.code,
            )
            step(
                index,
                "检测到账号已有密码，已跳过注册（未发送密码重置验证码）",
                "yellow",
            )
            raise
        except Exception as error:
            if _registration_waf_retryable(error):
                # A 403 from the OpenAI edge says nothing about mailbox
                # validity. Release the reservation so this exact address can
                # continue on the next proxy instead of entering bad-mail or
                # recycle queues.
                release_mailbox(mailbox)
            else:
                mark_mailbox_result(mailbox, success=False, error=error)
            if mailbox.get("_registration_session_established") or mailbox.get("_registration_remote_created"):
                raise RuntimeError(f"post_registration_security_pending: 账号已建立，密码或二步验证待补全；{error}") from error
            raise
        mark_mailbox_result(mailbox, success=True)
        final_state = (
            "security_pending"
            if defer_security
            else "complete"
            if current_runtime_settings().enable_totp_after_register
            else "security_pending"
        )
        return self._build_registration_record(
            email,
            password,
            tokens,
            mfa_result,
            source_type,
            mailbox,
            registration_state=final_state,
        )


def repair_security_one(
    index: int,
    *,
    account: dict[str, Any],
    mail_config: dict[str, Any],
    proxy: str = "",
    provider_type: str | None = None,
    stop_check: Callable[[], bool] | None = None,
    task_event=None,
    proxy_config: dict[str, Any] | None = None,
    sms_config: dict[str, Any] | None = None,
    partial_sink: Callable[[dict[str, Any]], None] | None = None,
    protocol_runtime: ProtocolRuntimeSettings | None = None,
    force_password_confirmation: bool = False,
    password_checkpoint: Callable[[str, str], None] | None = None,
    password_boundary: Callable[[dict[str, Any]], None] | None = None,
    existing_mailbox: dict[str, Any] | None = None,
    verify_reset_login: bool = True,
    direct_password_reset: bool = False,
    password_add_only: bool = False,
    probe_health: bool = False,
) -> dict[str, Any]:
    """Complete browser security in one protocol session.

    Browser registration is followed by one email-code protocol login. The
    resulting session is used to set the password and enroll TOTP; the final
    AT is then read from that same session without a second password/TOTP
    login.
    """
    if password_add_only and direct_password_reset:
        raise ValueError("仅补设密码与重置已有密码不能同时启用")
    email = str(account.get("email") or "").strip()
    if not email:
        raise RuntimeError("安全字段补全缺少邮箱")

    existing_password = str(account.get("password") or "").strip()
    existing_totp = str(account.get("totp_secret") or "").strip()
    profile_required = account.get("registration_profile_required") is True
    registration_profile = None
    if profile_required or account.get("registration_profile") is not None:
        try:
            registration_profile = normalize_registration_profile(account.get("registration_profile"))
        except ValueError:
            raise RuntimeError(
                "registration_profile_information_required: 请先保存本人已确认的真实姓名和出生日期，再补全原账号"
            ) from None
    recovering_registration = is_registration_incomplete(account) or profile_required
    is_browser_registration = (
        str(account.get("registration_method") or "").strip().lower()
        == "browser"
    )
    # A browser registration may contain a generated candidate that was never
    # submitted. Only an explicit server-confirmed flag makes it reusable.
    needs_password = (
        bool(force_password_confirmation)
        or not existing_password
        or account.get("password_set") is not True
    )
    needs_totp = not existing_totp or account.get("mfa_enabled") is not True or bool(account.get("mfa_enrollment_pending"))
    if not needs_password and not needs_totp and not recovering_registration:
        return {
            "password": existing_password,
            "password_set": True,
            "totp_secret": existing_totp,
            "mfa_enabled": bool(account.get("mfa_enabled")) or bool(existing_totp),
        }
    if needs_totp and bool(account.get("mfa_enabled")) and not existing_totp:
        raise RuntimeError("mfa_secret_missing_remote_factor_already_enabled")

    stop = stop_check if callable(stop_check) else (lambda: False)
    event_token = _TASK_EVENT.set(task_event if callable(task_event) else None)
    stop_token = _STOP_CHECK.set(stop)
    email_token = _FIXED_EMAIL.set(email)
    provider_token = _PROVIDER_TYPE.set(provider_type)
    mail_config_token = _MAIL_CONFIG.set(dict(mail_config))
    proxy_config_token = _PROXY_CONFIG.set(dict(proxy_config or {}))
    sms_config_token = _SMS_CONFIG.set(dict(sms_config or {}))
    runtime_context = activate_runtime(protocol_runtime or ProtocolRuntimeSettings())
    runtime_context.__enter__()
    registrar: PlatformRegistrar | None = None
    mailbox: dict[str, Any] | None = (
        dict(existing_mailbox) if isinstance(existing_mailbox, dict) else None
    )
    fields: dict[str, Any] = {}
    protocol_tokens: dict[str, Any] = {}
    established_fingerprint = _account_fingerprint(account, proxy)
    established_device_id = str(
        account.get("protocol_initial_device_id")
        or account.get("device_id")
        or uuid.uuid5(
            uuid.NAMESPACE_URL,
            "gpt-register-fp:"
            + str(account.get("account_id") or email).strip().lower(),
        )
    )

    def new_registrar() -> PlatformRegistrar:
        instance = PlatformRegistrar(
            proxy,
            fingerprint=established_fingerprint,
            device_id=established_device_id,
        )
        # Credential login can be redirected to an email OTP step. Reuse the
        # mailbox already reserved by this recovery instead of asking the
        # allocator for the same physical inbox a second time and deadlocking
        # on our own in_use reservation.
        instance._reserved_mailbox = mailbox
        return instance

    def ensure_running() -> None:
        if stop():
            raise JobCancelled("stop requested")

    def save_partial(update: dict[str, Any]) -> None:
        fields.update(update)
        if callable(partial_sink):
            partial_sink(dict(update))

    def save_registration_password(update: dict[str, Any]) -> None:
        nonlocal existing_password, needs_password
        existing_password = str(update["password"])
        needs_password = False
        save_partial({
            "password": existing_password, "password_set": True,
            "registration_state": "registration_incomplete",
            "health_status": "registration_incomplete",
        })

    pickup_diagnostic_token = PICKUP_DIAGNOSTIC_SINK.set(lambda text: log(f"[任务{index}] {text}"))
    try:
        ensure_running()
        if not isinstance(account.get("fingerprint"), dict) or not account.get("fingerprint"):
            save_partial({
                "fingerprint": dict(established_fingerprint),
                "device_id": established_device_id,
                "fingerprint_country": str(established_fingerprint.get("country") or ""),
            })
        if needs_password or is_browser_registration or recovering_registration:
            mailbox = mailbox or create_mailbox(
                email,
                register_proxy=proxy,
                allow_used=True,
            )
            if str(mailbox.get("address") or "").strip().lower() != email.lower():
                raise RuntimeError("安全字段补全邮箱池未返回目标邮箱")
            # Some iCloud pickup bridges publish a fresh server-timestamped
            # OTP before the alias recipient metadata.  Recovery already owns
            # the exact account and the password transaction below takes the
            # shared pickup lock.  Enable the same conservative fallback used
            # by new registration: it is accepted only while that lock is
            # held, no other-recipient message exists and the code is proven
            # fresh for this transaction.
            mailbox["_allow_serialized_scope_code"] = True
        registrar = new_registrar()
        registrar.log_network_exit(index)
        # Reuse the original authenticated session even when its password is
        # the missing field. Previously cookies were restored only *after*
        # the password had already been completed.
        stored_cookies = account.get("cookies")
        if isinstance(stored_cookies, dict):
            for name, value in stored_cookies.items():
                if str(name or "").strip() and value is not None:
                    registrar.session.cookies.set(str(name), str(value))
        if account.get("session_token"):
            registrar.session.cookies.set("__Secure-next-auth.session-token", str(account["session_token"]), domain=".chatgpt.com", path="/")
        if account.get("account_id") and (account.get("access_token") or account.get("session_token")) and mailbox is not None:
            mailbox["_registration_session_established"] = True
        if recovering_registration:
            ensure_running()
            mailbox["_resume_registration_profile"] = True
            step(index, "先恢复原邮箱注册资料及登录会话，再补全安全字段")
            protocol_tokens = registrar.login(
                email, mailbox, index,
                registration_password=existing_password or _random_password(),
                registration_credential_sink=save_registration_password,
                registration_profile=registration_profile,
            )
            if not isinstance(protocol_tokens, dict):
                raise RuntimeError("registration_completion_session_empty: 注册补全未获得登录会话")
            _validate_protocol_account_result(protocol_tokens, require_security_fields=False)
            ensure_running()
            save_partial({
                **{
                    key: protocol_tokens[key]
                    for key in (
                        "access_token", "session_token", "account_id", "refresh_token",
                        "id_token", "plan_type", "expires_at", "session", "cookies",
                        "profile", "oauth_client_id",
                    )
                    if protocol_tokens.get(key) not in (None, "", {})
                },
                "registration_state": "security_pending",
                "registration_profile_required": False,
                "health_status": "unknown", "health_error": "", "health_probe_error": "",
            })
            mailbox["_registration_session_established"] = True
        elif is_browser_registration:
            ensure_running()
            step(index, "浏览器注册完成，开始协议邮箱登录")
            protocol_tokens = registrar.login(
                email, mailbox, index,
                **({"registration_profile": registration_profile} if registration_profile is not None else {}),
            )
            if not isinstance(protocol_tokens, dict):
                raise RuntimeError("browser_protocol_login_empty_result")
        elif not needs_password:
            stored_cookies = account.get("cookies")
            if isinstance(stored_cookies, dict):
                for name, value in stored_cookies.items():
                    if str(name or "").strip() and value is not None:
                        try:
                            registrar.session.cookies.set(str(name), str(value))
                        except Exception:
                            continue

        if needs_password:
            password = str(
                account.get("security_password_candidate") or ""
            ).strip() or _random_password()
            password_kwargs: dict[str, Any] = {
                "totp_secret": existing_totp,
                "credential_sink": save_partial,
            }
            if callable(password_checkpoint):
                password_kwargs["password_checkpoint"] = password_checkpoint
            if callable(password_boundary):
                password_kwargs["password_boundary"] = password_boundary
            if not verify_reset_login:
                password_kwargs["verify_reset_login"] = False
            if direct_password_reset:
                password_kwargs["direct_password_reset"] = True
                password_kwargs["allow_password_add_fallback"] = (
                    not existing_password and account.get("password_set") is not True
                )
            if password_add_only:
                password_kwargs["skip_existing_password"] = True
            with mailbox_code_transaction(mailbox or {}, stop_check=stop):
                password = registrar._complete_post_registration_password(
                    email,
                    password,
                    mailbox or {},
                    index,
                    **password_kwargs,
                )
            ensure_running()
            confirmed_fields: dict[str, Any] = {
                "password": password,
                "password_set": True,
            }
            if force_password_confirmation:
                confirmed_fields["password_verified_at"] = datetime.now(
                    timezone.utc
                ).isoformat().replace("+00:00", "Z")
            save_partial(confirmed_fields)

        if needs_totp:
            ensure_running()
            tokens = dict(protocol_tokens) if protocol_tokens else {
                "access_token": str(account.get("access_token") or "").strip(),
                "session_token": str(account.get("session_token") or "").strip(),
                "account_id": str(account.get("account_id") or "").strip(),
            }
            password_for_session = str(
                fields.get("password") or existing_password
            ).strip()
            if password_for_session and (not recovering_registration or needs_password):
                try:
                    session_tokens = registrar._read_chatgpt_session(
                        email,
                        password_for_session,
                        index,
                    )
                except RuntimeError as session_error:
                    if is_browser_registration:
                        raise RuntimeError(
                            "browser_protocol_session_lost_after_password: "
                            f"{str(session_error)[:240]}"
                        ) from session_error
                    step(
                        index,
                        (
                            "现有 ChatGPT 会话已失效，优先使用已保存密码重建会话"
                            if password_for_session
                            else "现有 ChatGPT 会话已失效，使用邮箱 OTP 重建协议会话"
                        ),
                        "yellow",
                    )
                    if mailbox is None:
                        mailbox = create_mailbox(
                            email,
                            register_proxy=proxy,
                            allow_used=True,
                        )
                    else:
                        mark_mailbox_code_boundary(mailbox, grace_seconds=0)
                    if registrar is not None:
                        registrar.close()
                    registrar = new_registrar()
                    registrar.log_network_exit(index)
                    if recovering_registration or str(account.get("registration_state") or "").lower() == "security_pending":
                        mailbox["_resume_registration_profile"] = True
                    login_totp = (
                        existing_totp
                        if account.get("mfa_enabled") is True
                        and not bool(account.get("mfa_enrollment_pending"))
                        else ""
                    )
                    session_tokens = (
                        registrar.login_with_password_totp(
                            email,
                            password_for_session,
                            login_totp,
                            index,
                        )
                        if password_for_session
                        else registrar.login(
                            email,
                            mailbox,
                            index,
                            **(
                                {"registration_profile": registration_profile}
                                if registration_profile is not None
                                else {}
                            ),
                        )
                    )
                if (
                    not is_browser_registration
                    and str(account.get("registration_state") or "").strip().lower()
                    == "security_pending"
                ):
                    resumed_tokens = (
                        session_tokens if isinstance(session_tokens, dict) else {}
                    )
                    missing_tokens = [
                        key for key in ("access_token", "session_token", "account_id")
                        if not str(resumed_tokens.get(key) or "").strip()
                    ]
                    if missing_tokens:
                        raise RuntimeError(
                            "security_pending_session_incomplete: "
                            + ", ".join(missing_tokens)
                        )
                    # Save the recovered session before TOTP enrollment so an
                    # interrupted repair retains its AT and can resume again.
                    # Session responses must not replace password/TOTP fields.
                    save_partial({
                        key: resumed_tokens[key]
                        for key in (
                            "access_token", "session_token", "account_id",
                            "refresh_token", "id_token", "plan_type", "expires_at",
                            "session", "cookies", "profile", "oauth_client_id",
                        )
                        if resumed_tokens.get(key) not in (None, "", {})
                    })
                if str(session_tokens.get("access_token") or "").strip():
                    tokens = session_tokens
            try:
                mfa = registrar._enroll_totp(tokens, index, checkpoint_sink=save_partial,
                    existing_secret=existing_totp, existing_factor_id=str(account.get("mfa_factor_id") or ""))
            except RuntimeError as mfa_error:
                if str(mfa_error).strip() not in {
                    "mfa_info_http_401",
                    "security_settings_info_http_401",
                    "mfa_enroll_http_401",
                }:
                    raise
                # A readable ChatGPT session can still be rejected by MFA.
                # Reauthenticate once, only before enrollment has returned a
                # secret; activation/confirmation failures must not be replayed.
                ensure_running()
                step(index, "MFA 接口拒绝当前会话，使用原邮箱重新登录后仅重试一次", "yellow")
                if mailbox is None:
                    mailbox = create_mailbox(
                        email, register_proxy=proxy, allow_used=True,
                    )
                if str(mailbox.get("address") or "").strip().lower() != email.lower():
                    raise RuntimeError("安全字段补全邮箱池未返回目标邮箱")
                mark_mailbox_code_boundary(mailbox, grace_seconds=0)
                if recovering_registration or str(account.get("registration_state") or "").strip().lower() == "security_pending":
                    mailbox["_resume_registration_profile"] = True
                ensure_running()
                registrar.close()
                registrar = new_registrar()
                registrar.log_network_exit(index)
                ensure_running()
                login_totp = (
                    existing_totp
                    if account.get("mfa_enabled") is True
                    and not bool(account.get("mfa_enrollment_pending"))
                    else ""
                )
                renewed_tokens = (
                    registrar.login_with_password_totp(
                        email,
                        password_for_session,
                        login_totp,
                        index,
                    )
                    if password_for_session
                    else registrar.login(
                        email,
                        mailbox,
                        index,
                        **(
                            {"registration_profile": registration_profile}
                            if registration_profile is not None
                            else {}
                        ),
                    )
                )
                ensure_running()
                if not isinstance(renewed_tokens, dict):
                    raise RuntimeError("mfa_reauthentication_session_empty")
                _validate_protocol_account_result(renewed_tokens, require_security_fields=False)
                session_payload = renewed_tokens.get("session")
                session_user = session_payload.get("user") if isinstance(session_payload, dict) else None
                token_payload = parse_jwt_payload(renewed_tokens["access_token"]) or {}
                token_profile = token_payload.get("https://api.openai.com/profile")
                returned_emails = [
                    str(value or "").strip().lower()
                    for value in (
                        renewed_tokens.get("email"),
                        session_user.get("email") if isinstance(session_user, dict) else None,
                        token_payload.get("email"),
                        token_profile.get("email") if isinstance(token_profile, dict) else None,
                    )
                    if str(value or "").strip()
                ]
                if not returned_emails or any(value != email.lower() for value in returned_emails):
                    raise RuntimeError("mfa_reauthentication_email_mismatch: 重新登录会话无法确认属于原邮箱")
                renewed_session = {
                    key: renewed_tokens[key]
                    for key in (
                        "access_token", "session_token", "account_id", "refresh_token",
                        "id_token", "plan_type", "expires_at", "session", "cookies",
                        "profile", "oauth_client_id",
                    )
                    if renewed_tokens.get(key) not in (None, "", {})
                }
                save_partial(renewed_session)
                protocol_tokens.update(renewed_session)
                ensure_running()
                mfa = registrar._enroll_totp(renewed_session, index, checkpoint_sink=save_partial,
                    existing_secret=existing_totp, existing_factor_id=str(account.get("mfa_factor_id") or ""))
            save_partial(mfa)

        if recovering_registration:
            ensure_running()
            final_password = str(fields.get("password") or existing_password).strip()
            final_tokens = registrar._read_chatgpt_session(email, final_password, index)
            _validate_protocol_account_result(final_tokens, require_security_fields=False)
            save_partial({
                key: final_tokens[key]
                for key in (
                    "access_token", "session_token", "account_id", "refresh_token",
                    "id_token", "plan_type", "expires_at", "session", "cookies",
                    "profile", "oauth_client_id",
                )
                if final_tokens.get(key) not in (None, "", {})
            })
            _validate_protocol_account_result({**account, **fields})

        # The browser AT is only a bootstrap credential. Read the final AT from
        # the authenticated protocol session after password/TOTP setup. This
        # does not perform another password + TOTP login.
        final_password = str(fields.get("password") or existing_password).strip()
        final_totp = str(fields.get("totp_secret") or existing_totp).strip()
        if is_browser_registration and not recovering_registration:
            if not final_password or not final_totp:
                raise RuntimeError("browser_security_session_missing_credentials")
            ensure_running()
            step(index, "密码和 TOTP 已完成，从当前协议会话读取最终 AT")
            refreshed = registrar._read_chatgpt_session(email, final_password, index)
            if not isinstance(refreshed, dict):
                raise RuntimeError("browser_security_session_empty_result")
            required_tokens = (
                "access_token",
                "session_token",
                "account_id",
            )
            missing_tokens = [
                key for key in required_tokens
                if not str(refreshed.get(key) or "").strip()
            ]
            if missing_tokens:
                raise RuntimeError(
                    "browser_security_session_incomplete: "
                    + ", ".join(missing_tokens)
                )
            token_fields: dict[str, Any] = {
                "access_token": str(refreshed.get("access_token") or "").strip(),
                "session_token": str(refreshed.get("session_token") or "").strip(),
                "account_id": str(refreshed.get("account_id") or "").strip(),
            }
            for key in ("plan_type", "expires_at", "oauth_client_id"):
                value = str(refreshed.get(key) or "").strip()
                if value:
                    token_fields[key] = value
            for key in ("session", "cookies", "profile"):
                value = refreshed.get(key)
                if value:
                    token_fields[key] = value
            # The session endpoint does not return OAuth refresh/id tokens;
            # retain the browser-minted renewable values when present.
            for key in ("refresh_token", "id_token"):
                value = str(refreshed.get(key) or account.get(key) or "").strip()
                if value:
                    token_fields[key] = value
            save_partial(token_fields)
            fields.setdefault("password", final_password)
            fields["password_set"] = True
            fields.setdefault("totp_secret", final_totp)
            fields["mfa_enabled"] = True
        elif force_password_confirmation and not recovering_registration:
            required_tokens = ("access_token", "session_token", "account_id")
            missing_tokens = [
                key for key in required_tokens
                if not str(protocol_tokens.get(key) or "").strip()
            ]
            if missing_tokens:
                raise RuntimeError(
                    "credential_confirmation_session_incomplete: "
                    + ", ".join(missing_tokens)
                )
            token_fields = {
                key: protocol_tokens[key]
                for key in (
                    "access_token",
                    "session_token",
                    "account_id",
                    "plan_type",
                    "expires_at",
                    "session",
                    "cookies",
                    "profile",
                    "oauth_client_id",
                    "mfa_factor_id",
                    "mfa_factor_type",
                )
                if protocol_tokens.get(key) not in (None, "", {})
            }
            token_fields.update(
                {
                    "totp_secret": final_totp,
                    "mfa_enabled": True,
                    "totp_verified_at": datetime.now(timezone.utc)
                    .isoformat()
                    .replace("+00:00", "Z"),
                }
            )
            save_partial(token_fields)
        if registrar is not None:
            fields["network_exit"] = registrar.ensure_success_network_exit(index)
        if mailbox is not None:
            mark_mailbox_result(mailbox, success=True)
        if probe_health and registrar is not None and not stop():
            try:
                checked = probe_registered_session(
                    {**account, **fields, "email": email}, registrar.session
                )
                fields.update({
                    key: checked[key]
                    for key in (
                        "status", "health_status", "health_checked_at",
                        "health_error", "health_probe_error",
                        "reauth_blocked_reason", "last_invalid_at",
                    )
                    if key in checked
                })
            except Exception as error:
                fields.update(
                    status="待复测", health_status="unknown", health_error="",
                    health_probe_error=f"补全后测活未确认：{str(error)[:240]}",
                )
        return dict(fields)
    except JobCancelled:
        if mailbox is not None:
            release_mailbox(mailbox)
        raise
    except Exception as error:
        if mailbox is not None:
            mark_mailbox_result(mailbox, success=False, error=error)
        raise
    finally:
        PICKUP_DIAGNOSTIC_SINK.reset(pickup_diagnostic_token)
        if registrar is not None:
            registrar.close()
        runtime_context.__exit__(None, None, None)
        _PROXY_CONFIG.reset(proxy_config_token)
        _SMS_CONFIG.reset(sms_config_token)
        _MAIL_CONFIG.reset(mail_config_token)
        _PROVIDER_TYPE.reset(provider_token)
        _FIXED_EMAIL.reset(email_token)
        _STOP_CHECK.reset(stop_token)
        _TASK_EVENT.reset(event_token)


def _validate_protocol_account_result(
    result: dict[str, Any],
    *,
    require_security_fields: bool = True,
) -> None:
    required = {
        "access_token": "Access Token",
        "session_token": "ChatGPT Session",
        "account_id": "Account ID",
    }
    missing = [label for key, label in required.items() if not str(result.get(key) or "").strip()]
    if missing:
        raise RuntimeError(
            "protocol_registration_incomplete: 缺少 " + ", ".join(missing)
        )
    access_token = str(result.get("access_token") or "").strip()
    payload = parse_jwt_payload(access_token)
    if not isinstance(payload, dict):
        raise RuntimeError("protocol_registration_incomplete: Access Token 不是有效 JWT")
    client_id = str(payload.get("client_id") or "").strip()
    if client_id != chatgpt_oauth_client_id:
        raise RuntimeError(
            "protocol_registration_wrong_oauth_client: "
            f"expected={chatgpt_oauth_client_id}, actual={client_id or 'missing'}"
        )
    auth_claim = payload.get("https://api.openai.com/auth")
    claim_account_id = (
        str(auth_claim.get("chatgpt_account_id") or "").strip()
        if isinstance(auth_claim, dict)
        else ""
    )
    if not claim_account_id:
        raise RuntimeError(
            "protocol_registration_incomplete: Access Token 缺少 chatgpt_account_id"
        )
    if claim_account_id != str(result.get("account_id") or "").strip():
        raise RuntimeError("protocol_registration_incomplete: Account ID 与 Token 不一致")
    expected_email = str(result.get("email") or "").strip().lower()
    session_payload = result.get("session") if isinstance(result.get("session"), dict) else {}
    session_user = session_payload.get("user") if isinstance(session_payload.get("user"), dict) else {}
    token_profile = payload.get("https://api.openai.com/profile")
    token_profile = token_profile if isinstance(token_profile, dict) else {}
    returned_emails = [str(value).strip().lower() for value in (payload.get("email"), token_profile.get("email"), session_user.get("email")) if value]
    if expected_email and any(value != expected_email for value in returned_emails):
        raise RuntimeError("protocol_registration_incomplete: 会话邮箱与目标邮箱不一致，未保存其他地址的凭据")
    if require_security_fields:
        security_missing = []
        if not str(result.get("password") or "").strip():
            security_missing.append("账号密码")
        if result.get("password_set") is not True:
            security_missing.append("密码设置状态")
        if not str(result.get("totp_secret") or "").strip():
            security_missing.append("TOTP 密钥")
        if result.get("mfa_enabled") is not True:
            security_missing.append("2FA 启用状态")
        if result.get("mfa_enrollment_pending"):
            security_missing.append("2FA 激活复核")
        if security_missing:
            raise RuntimeError(
                "protocol_registration_incomplete: 缺少 "
                + ", ".join(security_missing)
            )


def _validate_protocol_login_result(result: dict[str, Any]) -> None:
    """Validate a login result before it is persisted."""
    try:
        _validate_protocol_account_result(result, require_security_fields=False)
    except RuntimeError as error:
        message = str(error)
        if message.startswith("protocol_registration_"):
            message = "protocol_login_" + message[len("protocol_registration_") :]
        raise RuntimeError(message) from error


def login_with_password_totp_one(
    index: int,
    *,
    email: str,
    password: str,
    totp_secret: str = "",
    proxy: str = "",
    stop_check: Callable[[], bool] | None = None,
    task_event=None,
    error_sink: Callable[[str], None] | None = None,
    proxy_config: dict[str, Any] | None = None,
    protocol_runtime: ProtocolRuntimeSettings | None = None,
    mail_config: dict[str, Any] | None = None,
    provider_type: str | None = None,
    fingerprint: dict[str, Any] | None = None,
    device_id: str = "",
    require_password_method: bool = False,
    allow_quarantined_mailbox: bool = False,
    sms_config: dict[str, Any] | None = None,
    confirm_phone: bool = False,
    sms_rent_guard: Callable[[dict[str, Any]], bool] | None = None,
    sms_activation_event: Callable[[dict[str, Any]], Any] | None = None,
    silent_log: bool = False,
    probe_health: bool = False,
) -> dict[str, Any] | None:
    """Run one credential login; TOTP is optional until the server requests it."""
    start = time.time()
    stop = stop_check if callable(stop_check) else (lambda: False)
    event_token = _TASK_EVENT.set(task_event if callable(task_event) else None)
    stop_token = _STOP_CHECK.set(stop)
    email_token = _FIXED_EMAIL.set(email)
    proxy_config_token = _PROXY_CONFIG.set(dict(proxy_config or {}))
    mail_config_token = _MAIL_CONFIG.set(dict(mail_config) if mail_config is not None else None)
    provider_token = _PROVIDER_TYPE.set(provider_type)
    sms_config_token = _SMS_CONFIG.set(dict(sms_config or {}))
    sms_rent_guard_token = _SMS_RENT_GUARD.set(
        sms_rent_guard if callable(sms_rent_guard) else None
    )
    sms_activation_event_token = _SMS_ACTIVATION_EVENT.set(
        sms_activation_event if callable(sms_activation_event) else None
    )
    silent_log_token = _SILENT_LOG.set(bool(silent_log))
    runtime_context = activate_runtime(
        protocol_runtime or ProtocolRuntimeSettings()
    )
    runtime_context.__enter__()
    registrar = None

    try:
        if not str(password or "").strip():
            raise RuntimeError("协议凭据登录缺少密码")
        registrar = PlatformRegistrar(
            proxy,
            fingerprint=(dict(fingerprint) if isinstance(fingerprint, dict) else None),
            device_id=str(device_id or "") or None,
        )
        registrar.log_network_exit(index)
        login_label = "密码 + TOTP" if str(totp_secret or "").strip() else "密码"
        if callable(task_event):
            task_event(
                index,
                "running",
                proxy=proxy_brief(proxy),
                email=str(email or "").strip(),
                step=f"{login_label}协议登录启动",
            )
        tokens = registrar.login_with_password_totp(
            str(email or "").strip(),
            password,
            totp_secret,
            index,
            allow_quarantined_mailbox=allow_quarantined_mailbox,
        )
        method = str((tokens or {}).get("credential_login_method") or "")
        if require_password_method and not method.startswith("password"):
            raise RuntimeError(
                "credential_login_password_not_verified: 当前事务仅完成邮箱验证，"
                "未确认保存的密码"
            )
        if confirm_phone:
            phone_status, phone_tokens = registrar.confirm_phone_requirement_after_login(
                str(email or "").strip(),
                password,
                index,
            )
            tokens = {**dict(tokens or {}), **dict(phone_tokens or {})}
            tokens["phone_verification_status"] = phone_status
            tokens["phone_verified"] = phone_status == "verified"
            tokens.update(
                dict(getattr(registrar, "phone_verification_meta", {}) or {})
            )
        # Return the exact identity used for this session so reauthentication
        # can replace stale browser metadata from an older Chrome account.
        fp = _browser_fingerprint(registrar.fingerprint)
        tokens = dict(tokens or {})
        tokens.update(
            {
                "fingerprint": dict(fp),
                "browser_type": f"curl_cffi/{fp['impersonate']}",
                "tls_impersonate": fp["impersonate"],
                "user_agent": fp["user_agent"],
                "sec_ch_ua": fp["sec_ch_ua"],
                "sec_ch_ua_full_version_list": fp["sec_ch_ua_full_version_list"],
                "platform_version": fp["platform_version"],
                "accept_language": fp["accept_language"],
                "locale": str(
                    fp.get("locale")
                    or fp["accept_language"].split(",", 1)[0]
                ),
                "timezone": str(fp.get("timezone") or "Asia/Tokyo"),
                "timezone_offset_min": int(fp.get("timezone_offset_min") or 0),
                "fingerprint_country": str(fp.get("country") or ""),
                "protocol_screen": str(fp.get("screen") or ""),
                "protocol_hardware_concurrency": str(fp.get("hardware_concurrency") or ""),
                "protocol_device_memory": str(fp.get("device_memory") or ""),
                "protocol_platform": str(fp.get("platform") or "Win32"),
                "protocol_webgl_vendor": str(fp.get("webgl_vendor") or ""),
                "protocol_webgl_renderer": str(fp.get("webgl_renderer") or ""),
                "protocol_device_pixel_ratio": str(
                    fp.get("device_pixel_ratio") or ""
                ),
                "device_id": registrar.device_id,
                "protocol_profile_id": str(fp.get("profile_id") or ""),
            }
        )
        if probe_health and not stop():
            try:
                checked = probe_registered_session(
                    {**tokens, "email": email}, registrar.session
                )
                tokens.update({
                    key: checked[key]
                    for key in (
                        "status", "health_status", "health_checked_at",
                        "health_error", "health_probe_error",
                        "reauth_blocked_reason", "last_invalid_at",
                    )
                    if key in checked
                })
            except Exception as error:
                tokens.update(
                    status="待复测", health_status="unknown", health_error="",
                    health_probe_error=f"登录后测活未确认：{str(error)[:240]}",
                )
        cost = time.time() - start
        log(f"{email} {login_label}协议登录成功，本次耗时{cost:.1f}s", "green")
        if callable(task_event):
            task_event(index, "success", email=email, step=f"{login_label}协议登录完成")
        return tokens
    except JobCancelled:
        raise
    except Exception as error:
        if callable(error_sink):
            try:
                error_sink(str(error))
            except Exception:
                pass
        cost = time.time() - start
        transport_error = is_proxy_transport_error(error)
        if transport_error:
            reason = str(error).replace("\r", " ").replace("\n", " ")[:240]
            log(
                f"任务{index} 当前代理传输失败，本次耗时{cost:.1f}s，"
                f"代理={proxy_brief(proxy)}，原因: {reason}；等待调度器重试代理连接",
                "yellow",
            )
        else:
            log(f"任务{index} 凭据协议登录失败，本次耗时{cost:.1f}s，原因: {error}", "red")
        if callable(task_event):
            task_event(
                index,
                "running" if transport_error and not stop() else "failed",
                **({"step": "当前代理连接失败，等待代理连接重试"}
                   if transport_error and not stop()
                   else {"error": str(error)[:300], "step": str(error)[:160]}),
            )
        return None
    finally:
        if registrar is not None:
            registrar.close()
        runtime_context.__exit__(None, None, None)
        _PROVIDER_TYPE.reset(provider_token)
        _MAIL_CONFIG.reset(mail_config_token)
        _SMS_ACTIVATION_EVENT.reset(sms_activation_event_token)
        _SMS_RENT_GUARD.reset(sms_rent_guard_token)
        _SMS_CONFIG.reset(sms_config_token)
        _SILENT_LOG.reset(silent_log_token)
        _PROXY_CONFIG.reset(proxy_config_token)
        _FIXED_EMAIL.reset(email_token)
        _STOP_CHECK.reset(stop_token)
        _TASK_EVENT.reset(event_token)


def login_one(
    index: int,
    *,
    mail_config: dict[str, Any],
    proxy: str = "",
    fixed_email: str | None = None,
    provider_type: str | None = None,
    stop_check: Callable[[], bool] | None = None,
    task_event=None,
    error_sink: Callable[[str], None] | None = None,
    proxy_config: dict[str, Any] | None = None,
    protocol_runtime: ProtocolRuntimeSettings | None = None,
) -> dict[str, Any] | None:
    """Run one standalone NextAuth protocol login and persist the session."""
    start = time.time()
    stop = stop_check if callable(stop_check) else (lambda: False)
    event_token = _TASK_EVENT.set(task_event if callable(task_event) else None)
    stop_token = _STOP_CHECK.set(stop)
    email_token = _FIXED_EMAIL.set(fixed_email)
    provider_token = _PROVIDER_TYPE.set(provider_type)
    mail_config_token = _MAIL_CONFIG.set(dict(mail_config))
    proxy_config_token = _PROXY_CONFIG.set(dict(proxy_config or {}))
    runtime_context = activate_runtime(
        protocol_runtime or ProtocolRuntimeSettings()
    )
    runtime_context.__enter__()
    registrar = None
    mailbox: dict[str, Any] | None = None
    try:
        mailbox = create_mailbox(
            _FIXED_EMAIL.get(),
            register_proxy=proxy,
            allow_used=True,
        )
        email = str(mailbox.get("address") or "").strip()
        if not email:
            raise RuntimeError("协议登录邮箱池未返回 address")
        registrar = PlatformRegistrar(proxy)
        registrar.log_network_exit(index)
        if callable(task_event):
            task_event(
                index,
                "running",
                proxy=proxy_brief(proxy),
                email=email,
                step="协议登录任务启动",
            )
        tokens = registrar.login(email, mailbox, index)
        result = registrar.build_login_record(email, mailbox, tokens)
        _validate_protocol_login_result(result)
        mark_mailbox_result(mailbox, success=True)
        _append_account(result)
        cost = time.time() - start
        log(f"{email} 协议登录成功，本次耗时{cost:.1f}s", "green")
        if callable(task_event):
            task_event(index, "success", email=email, step="协议登录完成")
        return result
    except JobCancelled:
        if mailbox is not None:
            mark_mailbox_result(mailbox, success=False, error="stop requested")
        raise
    except Exception as error:
        if mailbox is not None:
            mark_mailbox_result(mailbox, success=False, error=error)
        if callable(error_sink):
            try:
                error_sink(str(error))
            except Exception:
                pass
        transport_error = is_proxy_transport_error(error)
        cost = time.time() - start
        if transport_error:
            log(
                f"任务{index} 当前代理传输失败，本次耗时{cost:.1f}s，等待调度器重试代理连接",
                "yellow",
            )
        else:
            log(f"任务{index} 协议登录失败，本次耗时{cost:.1f}s，原因: {error}", "red")
        if callable(task_event):
            task_event(
                index,
                "running" if transport_error and not stop() else "failed",
                **({"step": "当前代理连接失败，等待代理连接重试"}
                   if transport_error and not stop()
                   else {"error": str(error)[:300], "step": str(error)[:160]}),
            )
        return None
    finally:
        if registrar is not None:
            registrar.close()
        runtime_context.__exit__(None, None, None)
        _PROXY_CONFIG.reset(proxy_config_token)
        _MAIL_CONFIG.reset(mail_config_token)
        _PROVIDER_TYPE.reset(provider_token)
        _FIXED_EMAIL.reset(email_token)
        _STOP_CHECK.reset(stop_token)
        _TASK_EVENT.reset(event_token)


def _post_registration_security_pending(error: BaseException | str | None) -> bool:
    return str(error or "").strip().lower().startswith(
        "post_registration_security_pending:"
    )


def _registration_mailbox_delivery_retryable(
    error: BaseException | str | None,
) -> bool:
    text = str(error or "").lower()
    return any(marker in text for marker in (
        "等待注册验证码超时",
        "email_otp_timeout",
        "no_fresh_email_code",
        "no_fresh_otp",
        "pickup_recipient_metadata_required",
    ))


def _registration_waf_retryable(
    error: BaseException | str | None,
) -> bool:
    """Treat explicit OpenAI edge/WAF responses as a route failure.

    These machine-readable errors are raised before the mailbox itself is
    rejected. Retrying the same address through a fresh proxy is therefore
    safe, while marking the address failed permanently poisons healthy stock.
    """
    text = str(error or "").strip().lower()
    return any(marker in text for marker in (
        "chatgpt_authorize_http_403",
        "platform_authorize_http_403",
        "auth_step_http_403",
        "password_add_chatgpt_home_http_403",
    ))


def _post_registration_proxy_transport_error(
    error: BaseException | str | None,
) -> bool:
    return _post_registration_security_pending(error) and is_proxy_transport_error(error)


def _post_registration_fast_retryable_error(
    error: BaseException | str | None,
) -> bool:
    """Retry an established account only for a fresh-route service failure."""
    if not _post_registration_security_pending(error):
        return False
    text = str(error or "").strip().lower()
    if any(marker in text for marker in (
        "identity_verification_required",
        "registration_profile_information_required",
        "等待补密码验证码超时",
        "等待注册补全验证码超时",
        "pickup_rate_limited",
        "pickup_recipient_metadata_required",
    )):
        return False
    return bool(
        is_proxy_transport_error(text)
        or any(marker in text for marker in (
            "被 cloudflare 拦截",
            "cloudflare clearance",
            "flaresolverr",
            "status=403",
            "sentinel_invalid_json",
            "sentinel 返回无效 json",
            "http_500",
            "http_502",
            "http_503",
            "http_504",
            "protocol_account_timeout",
            "mfa_activate_failed",
            "mfa_activation_not_confirmed",
        ))
    )


def _registration_proxy_transport_error(error: BaseException | str | None) -> bool:
    return (
        _registration_waf_retryable(error)
        or (
            is_proxy_transport_error(error)
            and (
                _post_registration_proxy_transport_error(error)
                or not registration_requires_manual_review(error)
            )
        )
        or _post_registration_fast_retryable_error(error)
    )


def _serialize_registration_identity(function):
    @wraps(function)
    def guarded(index: int, **kwargs):
        email = str(kwargs.get("fixed_email") or "").strip().lower()
        callback = kwargs.get("task_event")
        stop_check = kwargs.get("stop_check")

        def on_wait():
            if callable(callback):
                callback(index, "queued", email=email, step="等待该邮箱当前操作完成")

        with account_operation(
            email,
            stop_check=stop_check if callable(stop_check) else lambda: False,
            on_wait=on_wait,
        ):
            return function(index, **kwargs)
    return guarded


@_serialize_registration_identity
def register_one(
    index: int,
    *,
    mail_config: dict[str, Any],
    proxy: str = "",
    fixed_email: str | None = None,
    provider_type: str | None = None,
    stop_check: Callable[[], bool] | None = None,
    task_event=None,
    proxy_config: dict[str, Any] | None = None,
    sms_config: dict[str, Any] | None = None,
    group_id: str = "",
    post_register_health_check: bool = True,
    protocol_runtime: ProtocolRuntimeSettings | None = None,
    registration_metrics: RegistrationMetrics | None = None,
    batch_stats: dict[str, Any] | None = None,
    batch_stats_lock: Any | None = None,
    allow_planned_email_fallback: bool = False,
    wait_for_mailbox_supply: bool = False,
    resume_security_account: dict[str, Any] | None = None,
    fingerprint: dict[str, Any] | None = None,
    device_id: str = "",
) -> dict[str, Any] | None:
    start = time.time()
    metrics = registration_metrics or RegistrationMetrics()
    active_stats = batch_stats if isinstance(batch_stats, dict) else stats
    active_stats_lock = batch_stats_lock or stats_lock
    stop = stop_check if callable(stop_check) else (lambda: False)
    trace = RegistrationTrace(
        index,
        proxy=proxy,
        provider=provider_type or "",
        fixed_email=fixed_email or "",
    )
    trace_token = _REGISTRATION_TRACE.set(trace)

    def traced_task_event(event_index: int, status: str | None = None, **fields: Any) -> None:
        if status in {"success", "failed", "skipped", "cancelled", "pending"}:
            fields.setdefault("registration_metrics", metrics.snapshot())
        fields.setdefault("registration_trace_file", str(trace.path.relative_to(trace.path.parents[2])))
        trace.event(status, **fields)
        if callable(task_event):
            task_event(event_index, status, **fields)

    traced_task_event._persists_registration_trace = True

    event_token = _TASK_EVENT.set(traced_task_event)
    stop_token = _STOP_CHECK.set(stop)
    email_token = _FIXED_EMAIL.set(fixed_email)
    fallback_token = _ALLOW_PLANNED_EMAIL_FALLBACK.set(
        bool(allow_planned_email_fallback)
    )
    mailbox_supply_token = _WAIT_FOR_MAILBOX_SUPPLY.set(
        bool(wait_for_mailbox_supply)
    )
    provider_token = _PROVIDER_TYPE.set(provider_type)
    mail_config_token = _MAIL_CONFIG.set(dict(mail_config))
    proxy_config_token = _PROXY_CONFIG.set(dict(proxy_config or {}))
    sms_config_token = _SMS_CONFIG.set(dict(sms_config or {}))
    runtime_context = activate_runtime(
        protocol_runtime or ProtocolRuntimeSettings()
    )
    runtime_context.__enter__()
    registrar = None
    partial_account: dict[str, Any] = {}
    resume_account = (
        dict(resume_security_account)
        if isinstance(resume_security_account, dict)
        else {}
    )
    if resume_account:
        partial_account.update(resume_account)

    def persist_partial(record: dict[str, Any]) -> None:
        """Keep password/session credentials when TOTP is the remaining step."""
        if not isinstance(record, dict):
            return
        partial_account.update(record)
        email = str(partial_account.get("email") or "").strip()
        if not email:
            return
        if registrar is not None:
            partial_account.setdefault("fingerprint", dict(registrar.fingerprint))
            partial_account.setdefault("device_id", str(registrar.device_id or ""))
            partial_account.setdefault(
                "fingerprint_country",
                str(registrar.fingerprint.get("country") or ""),
            )
        partial_account["group_id"] = str(group_id or "").strip()
        partial_account.setdefault("health_status", "unknown")
        partial_account.setdefault("health_checked_at", "")
        partial_account.setdefault("health_error", "")
        partial_account["registration_state"] = str(record.get("registration_state") or partial_account.get("registration_state") or "security_pending")
        partial_account["updated_at"] = datetime.now(timezone.utc).isoformat().replace(
            "+00:00", "Z"
        )
        try:
            upsert_account_record(dict(partial_account), ACCOUNTS_FILE)
        except Exception as error:
            log(
                f"{email} 中间凭据保存失败，已停止后续安全设置",
                "yellow",
            )
            raise RuntimeError("registration_checkpoint_save_failed: 中间凭据未保存，已停止后续安全设置") from error

    traffic_token = TRAFFIC_SINK.set(metrics)
    pickup_diagnostic_token = PICKUP_DIAGNOSTIC_SINK.set(lambda text: log(f"[任务{index}] {text}"))
    try:
        if resume_account:
            initial_device_id = str(
                resume_account.get("protocol_initial_device_id")
                or resume_account.get("device_id")
                or ""
            )
            if callable(task_event):
                traced_task_event(
                    index,
                    "running",
                    email=str(resume_account.get("email") or fixed_email or ""),
                    proxy=proxy_brief(proxy),
                    step="账号已建立，已切换代理继续补全安全步骤",
                )
            step(index, "账号已建立，跳过重复注册并从保存的检查点继续补全", "yellow")
            try:
                repaired = repair_security_one(
                    index,
                    account=dict(resume_account),
                    mail_config=mail_config,
                    proxy=proxy,
                    provider_type=provider_type,
                    stop_check=stop,
                    task_event=traced_task_event,
                    proxy_config=proxy_config,
                    partial_sink=persist_partial,
                    probe_health=post_register_health_check,
                    protocol_runtime=current_runtime_settings(),
                )
            except JobCancelled:
                raise
            except Exception as error:
                raise RuntimeError(
                    "post_registration_security_pending: "
                    f"账号已建立，密码或二步验证待补全；{error}"
                ) from error
            result = {
                **resume_account,
                **partial_account,
                **dict(repaired or {}),
                "registration_state": "complete",
                "security_completion_error": "",
                "recovery_next_attempt_at": 0,
                "auto_recovery_attempts": 0,
                "identity_recovery_attempts": 0,
                "secondary_recovery_attempts": 0,
                "recovery_proxy_failures": 0,
                "recovery_disposition": "",
                "recovery_failure_kind": "",
            }
            _validate_protocol_account_result(
                result,
                require_security_fields=(
                    str(result.get("registration_state") or "complete").lower()
                    == "complete"
                ),
            )
        else:
            registrar = PlatformRegistrar(
                proxy,
                fingerprint=(dict(fingerprint) if isinstance(fingerprint, dict) else None),
                device_id=str(device_id or ""),
            )
            registrar.log_network_exit(index)
            initial_device_id = registrar.device_id
            trace.identity(registrar.fingerprint, device_id=initial_device_id)
            if callable(task_event):
                traced_task_event(index, "running", proxy=proxy_brief(proxy), step="纯协议任务启动")
            step(index, "任务启动")
            result = registrar.register(index, partial_sink=persist_partial)
            _validate_protocol_account_result(
                result,
                require_security_fields=(
                    str(result.get("registration_state") or "complete").lower()
                    == "complete"
                ),
            )
            result["network_exit"] = registrar.ensure_success_network_exit(index)
        final_device_id = str(
            result.get("device_id") or getattr(registrar, "device_id", "") or ""
        ).strip()
        result["protocol_initial_device_id"] = initial_device_id
        result["protocol_final_device_id"] = final_device_id
        trace.device_sync(initial_device_id=initial_device_id, final_device_id=final_device_id)
        result["group_id"] = str(group_id or "").strip()
        result["registration_trace_file"] = str(trace.path.relative_to(trace.path.parents[2]))
        result.setdefault("health_status", "unknown")
        result.setdefault("health_checked_at", "")
        result.setdefault("health_error", "")
        result["registration_metrics"] = metrics.snapshot()
        cost = result["registration_metrics"]["elapsed_seconds"]
        _append_account(result)
        if stop():
            log(f'{result["email"]} 注册已完成，停止后跳过测活，本次耗时{cost:.1f}s', "green")
            if callable(task_event):
                traced_task_event(index, "success", email=result.get("email"), step="注册完成；已停止后续测活", registration_metrics=result["registration_metrics"])
            trace.finish("success", email=result.get("email"), result=result)
            return result
        if post_register_health_check and registrar is not None:
            try:
                result = probe_registered_session(result, registrar.session)
                result["registration_metrics"] = metrics.snapshot()
                _append_account(result)
            except Exception as error:
                # The account was already saved. A failed probe write cannot
                # change a successful registration into a failed one.
                result.update(
                    status="待复测",
                    health_status="unknown",
                    health_probe_error=f"注册后测活结果保存失败：{str(error)[:240]}",
                )
            if result.get("health_status") == "alive":
                step(index, "账号已保存并完成即时测活", "green")
            elif result.get("health_status") == "invalid":
                step(index, "账号已保存；官方状态检查确认账号已停用", "yellow")
            else:
                step(index, f"账号已保存；即时测活未确认：{result.get('health_probe_error') or result.get('health_error') or '待复测'}", "yellow")
        else:
            step_text = (
                "账号已建立并保存；密码与 TOTP 已交副线程，远程测活已延后"
                if str(result.get("registration_state") or "").lower() == "security_pending"
                else "账号已保存；测活待确认"
            )
            step(index, step_text, "green")
        cost = result["registration_metrics"]["elapsed_seconds"]
        with active_stats_lock:
            active_stats["done"] = int(active_stats.get("done") or 0) + 1
            active_stats["success"] = int(active_stats.get("success") or 0) + 1
            avg = (
                time.time() - float(active_stats.get("start_time") or start)
            ) / max(1, int(active_stats["success"]))
        measured_bytes = result["registration_metrics"]["total_bytes"]
        traffic_text = f"HTTP 正文流量 {measured_bytes / 1024:.1f} KiB" if measured_bytes is not None else "HTTP 流量未统计"
        if measured_bytes is not None and not result["registration_metrics"]["complete"]:
            traffic_text += "（部分统计）"
        handoff = str(result.get("registration_state") or "").lower() == "security_pending"
        outcome_text = "账号建立成功并已交副线程" if handoff else "注册成功"
        log(f'{result["email"]} {outcome_text}，本次耗时{cost:.1f}s，{traffic_text}，本批平均每个号注册耗时{avg:.1f}s', "green")
        if callable(task_event):
            completion = (
                "注册完成并已测活"
                if result.get("health_status") == "alive"
                else "注册完成；账号已停用"
                if result.get("health_status") == "invalid"
                else "注册完成；测活待确认"
            )
            traced_task_event(index, "success", email=result.get("email"), step=completion, registration_metrics=result["registration_metrics"])
        trace.finish("success", email=result.get("email"), result=result)
        return result
    except PasswordResetRequired as error:
        cost = time.time() - start
        with active_stats_lock:
            active_stats["done"] = int(active_stats.get("done") or 0) + 1
            active_stats["skipped"] = int(active_stats.get("skipped") or 0) + 1
        log(
            f"任务{index} 检测到已有密码，已跳过注册，本次耗时{cost:.1f}s",
            "yellow",
        )
        if callable(task_event):
            traced_task_event(
                index,
                "skipped",
                email=error.email or None,
                group_id=str(group_id or "").strip(),
                skip_reason=PasswordResetRequired.code,
                step="账号已有密码，已跳过；未执行密码重置",
            )
        trace.finish("skipped", email=error.email, error=error)
        return None
    except Exception as e:
        cost = time.time() - start
        transport_error = _registration_proxy_transport_error(e)
        security_pending = _post_registration_security_pending(e)
        post_registration_transport = _post_registration_fast_retryable_error(e)
        delivery_retry = bool(
            not security_pending
            and _ALLOW_PLANNED_EMAIL_FALLBACK.get()
            and _registration_mailbox_delivery_retryable(e)
        )
        mailbox_supply_wait = (
            _WAIT_FOR_MAILBOX_SUPPLY.get()
            and _generic_mailbox_pool_exhaustion(e)
        )
        if security_pending and partial_account:
            try:
                persist_partial({"registration_metrics": metrics.snapshot(), "security_completion_error": str(e)[:300]})
            except Exception:
                log(f"任务{index} 自动处理进度的追加保存失败，已保留先前保存的凭据", "yellow")
        with active_stats_lock:
            if not transport_error and not mailbox_supply_wait and not delivery_retry:
                active_stats["done"] = int(active_stats.get("done") or 0) + 1
                if not security_pending:
                    active_stats["fail"] = int(active_stats.get("fail") or 0) + 1
        if mailbox_supply_wait:
            log(
                f"任务{index} 暂无可领取邮箱，本工位等待 CDK 补货，不计失败",
                "yellow",
            )
        elif post_registration_transport:
            log(
                f"任务{index} 账号已建立，当前代理传输失败，正在切换代理继续补全，本阶段耗时{cost:.1f}s",
                "yellow",
            )
        elif transport_error:
            log(
                f"任务{index} 当前代理传输失败，本次耗时{cost:.1f}s，等待调度器重试代理连接",
                "yellow",
            )
        elif security_pending:
            log(f"任务{index} 账号已建立，剩余步骤已转入闲时自动处理，本阶段耗时{cost:.1f}s，原因: {e}", "yellow")
        elif delivery_retry:
            log(
                f"任务{index} 本次邮箱未收到验证码，正在切换备用邮箱或转副线程复查，"
                f"本阶段耗时{cost:.1f}s",
                "yellow",
            )
        else:
            log(f"任务{index} 注册失败，本次耗时{cost:.1f}s，原因: {e}", "red")
        if callable(task_event):
            status = "cancelled" if stop() else (
                "queued" if mailbox_supply_wait
                else "running" if post_registration_transport
                else "pending" if security_pending
                else "running" if transport_error
                else "running" if delivery_retry
                else "failed"
            )
            fields = (
                {
                    "mailbox_wait_reason": str(e)[:300],
                    "step": "邮箱库存暂时不足，等待 CDK 补货",
                }
                if mailbox_supply_wait and not stop()
                else
                {
                    "error": str(e)[:300],
                    "step": "当前代理连接失败，等待代理连接重试",
                }
                if transport_error and not stop()
                else {"error": str(e)[:300], "step": str(e)[:160]}
            )
            if security_pending and partial_account.get("email"):
                fields["email"] = str(partial_account.get("email") or "")
            traced_task_event(index, status, **fields)
        trace.finish(
            "mailbox_wait" if mailbox_supply_wait
            else "pending" if security_pending
            else "transport_retry" if transport_error
            else "mailbox_retry" if delivery_retry
            else "failed",
            email=partial_account.get("email"),
            error=e,
        )
        return None
    finally:
        PICKUP_DIAGNOSTIC_SINK.reset(pickup_diagnostic_token)
        if registrar is not None:
            registrar.close()
        runtime_context.__exit__(None, None, None)
        _SMS_CONFIG.reset(sms_config_token)
        _PROXY_CONFIG.reset(proxy_config_token)
        _MAIL_CONFIG.reset(mail_config_token)
        _PROVIDER_TYPE.reset(provider_token)
        _WAIT_FOR_MAILBOX_SUPPLY.reset(mailbox_supply_token)
        _ALLOW_PLANNED_EMAIL_FALLBACK.reset(fallback_token)
        _FIXED_EMAIL.reset(email_token)
        _STOP_CHECK.reset(stop_token)
        _TASK_EVENT.reset(event_token)
        _REGISTRATION_TRACE.reset(trace_token)
        TRAFFIC_SINK.reset(traffic_token)


def worker(index: int) -> dict:
    result = register_one(
        index,
        mail_config=config["mail"],
        proxy=str(config.get("proxy") or ""),
        proxy_config=config.get("proxy_config"),
    )
    return {"ok": bool(result), "index": index, "result": result}


async def run_protocol_register(
    app_config: dict[str, Any],
    *,
    total: int | None = None,
    concurrency: int | None = None,
    fixed_email: str | None = None,
    provider_type: str | None = None,
    stop_check=None,
    drain_check=None,
    pause_check=None,
    cancel_event: asyncio.Event | None = None,
    task_event=None,
    group_id: str = "",
    group_plan: list[str] | None = None,
    proxy_config_loader=None,
    mailbox_wait_check=None,
    mailbox_wakeup: asyncio.Event | None = None,
) -> list[dict[str, Any]]:
    """Run the copied chatgpt2api protocol registrar with this project's pools."""
    from mail import (
        available_emails_with_responsive_pickup,
        count_pool_capacity,
        release_stale_in_use,
    )

    reg_cfg = app_config.get("registration") if isinstance(app_config.get("registration"), dict) else {}
    source_mail = app_config.get("mail") if isinstance(app_config.get("mail"), dict) else {}
    mail_config = dict(source_mail)
    mail_config["wait_timeout"] = max(
        10,
        int(reg_cfg.get("protocol_otp_timeout") or source_mail.get("wait_timeout") or 90),
    )
    mail_config["wait_chunk"] = max(
        30,
        min(45, int(reg_cfg.get("protocol_otp_poll_chunk") or 45)),
    )
    mail_config["request_timeout"] = max(
        15,
        int(source_mail.get("request_timeout") or 30),
    )
    proxy_cfg = app_config.get("proxy") if isinstance(app_config.get("proxy"), dict) else {}
    sms_cfg = app_config.get("sms") if isinstance(app_config.get("sms"), dict) else {}
    stop = stop_check if callable(stop_check) else (lambda: False)
    drain = drain_check if callable(drain_check) else (lambda: False)
    paused = pause_check if callable(pause_check) else (lambda: False)
    n = max(1, int(total if total is not None else reg_cfg.get("total") or 1))
    conc = max(1, int(concurrency if concurrency is not None else reg_cfg.get("threads") or 1))
    max_retries = (
        0 if reg_cfg.get("_retry_exact_email")
        else max(0, int(reg_cfg.get("max_transient_retries") or 0))
    )
    post_register_health_check = _truthy(
        reg_cfg.get("post_register_health_check"), True
    )

    release_stale_in_use()
    capacity = count_pool_capacity(
        mail_config,
        provider_type=provider_type if str(provider_type or "auto").lower() not in {"", "auto", "any", "all"} else None,
        fixed_email=fixed_email,
        fixed_alias_count=1 if fixed_email else None,
    )
    available = int(capacity.get("available") or 0)
    available_emails = [
        str(email or "").strip().lower()
        for email in (capacity.get("emails") or [])
        if str(email or "").strip()
    ]
    if available_emails:
        available_emails, unreachable_pickup_slots = await asyncio.to_thread(
            available_emails_with_responsive_pickup, mail_config, available_emails,
        )
        if unreachable_pickup_slots:
            available = min(available, len(available_emails))
            print(
                "  [协议调度] 取件来源无响应，已跳过 "
                f"{unreachable_pickup_slots} 个邮箱槽位"
            )
            if not available_emails:
                raise RuntimeError(
                    "pickup_service_unavailable: 当前可用邮箱的取件来源均无响应，"
                    "本轮未发起注册，请先检查取件服务"
                )
    retry_exact_email = str(reg_cfg.get("_retry_exact_email") or "").strip().lower()
    if retry_exact_email and (
        retry_exact_email != str(fixed_email or "").strip().lower()
        or capacity.get("fixed_email_mode") not in {"exact_primary", "exact_alias"}
        or retry_exact_email not in available_emails
    ):
        raise RuntimeError("original_retry_mailbox_unavailable: 原邮箱状态已变化，禁止分配新邮箱或别名")
    fixed_alias_batch = bool(
        fixed_email
        and str(capacity.get("fixed_email_mode") or "") == "alias_batch"
    )
    if available <= 0:
        print(f"  [协议调度] 无可用邮箱 (池内={capacity.get('total')} used={capacity.get('used')})")
        return []
    if fixed_alias_batch:
        n = min(1, available)
        conc = 1
        print(
            f"  [协议调度] 指定主邮箱别名批次 → "
            f"单别名启动 总数={n} 并发={conc}"
        )
    elif fixed_email:
        n = conc = 1
    else:
        n = min(n, available)
        conc = min(conc, n, available)

    planned_emails: list[str] = []
    if not fixed_email or fixed_alias_batch:
        planned_emails = _claim_planned_mailboxes(available_emails, n)
        if not planned_emails:
            print("  [协议调度] 可用邮箱均已被其他滚动批次预留，等待下一轮")
            return []
        if len(planned_emails) < n:
            n = len(planned_emails)
            conc = min(conc, n)
        owner_task = asyncio.current_task()
        if owner_task is not None:
            owner_task.add_done_callback(
                lambda _task, values=tuple(planned_emails):
                _release_planned_mailboxes(values)
            )

    base_proxy_pool = resolve_proxy_pool(proxy_cfg)
    fallback_proxy = normalize_proxy_url(str(proxy_cfg.get("url") or "")) if proxy_cfg.get("enabled") else ""
    if not base_proxy_pool and fallback_proxy:
        base_proxy_pool = [fallback_proxy]
    # Keep retry slots beyond every first-choice slot. With only five spare
    # nodes, task 6 of a ten-wide wave wraps onto task 1's still-busy proxy
    # and can wait for that entire registration before its retry even starts.
    proxy_retry_headroom = proxy_retry_budget(reg_cfg, max(5, max_retries))
    if _truthy(reg_cfg.get("economy_mode"), False):
        try:
            waf_retry_headroom = max(
                proxy_retry_headroom,
                min(8, int(reg_cfg.get("economy_waf_proxy_retries", 3))),
            )
        except (TypeError, ValueError):
            waf_retry_headroom = max(proxy_retry_headroom, 3)
    else:
        waf_retry_headroom = max(proxy_retry_headroom, 8)
    proxy_slot_count = max(n, conc, 1) + conc * max(0, waf_retry_headroom) + 5
    proxy_pool = resolve_rotating_proxy_pool(proxy_cfg, count=proxy_slot_count, advance=n)
    if not proxy_pool and fallback_proxy:
        proxy_pool = [fallback_proxy]
    if proxy_cfg.get("enabled") and not proxy_pool:
        _release_planned_mailboxes(planned_emails)
        raise RuntimeError(
            "registration_proxy_pool_unavailable: 代理已启用但没有可用线路；"
            "本轮未发起注册，请检查代理池"
        )
    rotate = bool(proxy_pool)
    proxy_retry_limit = max(
        max_retries,
        min(5, max(0, len(proxy_pool) - 1)),
    )
    proxy_retry_limit = proxy_retry_budget(reg_cfg, proxy_retry_limit)
    # A rejected authorize request consumes only a few KiB and does not touch
    # the mailbox. Give that route-specific WAF case a few fresh nodes, but in
    # economy mode keep the cap explicit so a bad pool cannot burn traffic
    # across eight different exits for one account.
    waf_cap = 8
    if _truthy(reg_cfg.get("economy_mode"), False):
        try:
            waf_cap = max(
                proxy_retry_limit,
                min(8, int(reg_cfg.get("economy_waf_proxy_retries", 3))),
            )
        except (TypeError, ValueError):
            waf_cap = max(proxy_retry_limit, 3)
    waf_proxy_retry_limit = max(
        proxy_retry_limit,
        min(waf_cap, max(0, len(proxy_pool) - 1)),
    )
    try:
        mailbox_delivery_retry_limit = max(
            0,
            min(3, int(reg_cfg.get("mailbox_delivery_retries") or 2)),
        )
    except (TypeError, ValueError):
        mailbox_delivery_retry_limit = 2
    try:
        transient_retry_limit = max(
            max_retries,
            min(3, int(reg_cfg.get("transient_slot_retries") or 2)),
        )
    except (TypeError, ValueError):
        transient_retry_limit = max(max_retries, 2)
    attempt_limit = max(
        waf_proxy_retry_limit,
        proxy_retry_limit,
        transient_retry_limit,
        mailbox_delivery_retry_limit,
    )
    proxy_start_offset = 0
    proxy_refresh_lock = threading.Lock()
    proxy_refresh_key = (
        tuple(base_proxy_pool),
        fallback_proxy,
        rotate,
        bool(proxy_cfg.get("enabled")),
    )
    proxy_refresh_offset = proxy_start_offset
    proxy_refresh_pool = list(proxy_pool)

    def current_proxy_snapshot() -> tuple[dict[str, Any], list[str], str, bool, int]:
        """Read a newer panel proxy pool between attempts when available."""
        nonlocal proxy_refresh_key, proxy_refresh_offset, proxy_refresh_pool
        latest_cfg = proxy_cfg
        if callable(proxy_config_loader):
            try:
                loaded = proxy_config_loader()
                if isinstance(loaded, dict):
                    latest_cfg = dict(loaded)
            except Exception as error:
                print(f"  [代理调度] 刷新代理配置失败，继续使用当前池: {str(error)[:160]}")

        enabled = bool(latest_cfg.get("enabled"))
        latest_base_pool = resolve_proxy_pool(latest_cfg) if enabled else []
        latest_fallback = (
            normalize_proxy_url(str(latest_cfg.get("url") or ""))
            if enabled
            else ""
        )
        if not latest_base_pool and latest_fallback:
            latest_base_pool = [latest_fallback]
        # A temporarily incomplete saved pool must not turn an active batch
        # into direct connections; keep the last known working pool instead.
        if enabled and not latest_base_pool and proxy_refresh_pool:
            latest_cfg = proxy_cfg
            latest_base_pool = list(base_proxy_pool)
            latest_fallback = fallback_proxy
            enabled = bool(proxy_cfg.get("enabled"))
        latest_rotate = bool(latest_base_pool)
        key = (tuple(latest_base_pool), latest_fallback, latest_rotate, enabled)
        with proxy_refresh_lock:
            changed = key != proxy_refresh_key
            if changed:
                proxy_refresh_key = key
                proxy_refresh_pool = resolve_rotating_proxy_pool(
                    latest_cfg,
                    count=proxy_slot_count,
                    advance=n,
                )
                if not proxy_refresh_pool and latest_fallback:
                    proxy_refresh_pool = [latest_fallback]
                proxy_refresh_offset = 0
            latest_pool = list(proxy_refresh_pool)
            latest_offset = proxy_refresh_offset
        controller = DISPATCH_CONTROLLER.get()
        if controller:
            controller.set_proxy_capacity((len(set(latest_pool)) if latest_rotate else min(1, len(latest_pool))) if latest_cfg.get("enabled") else None)
        if changed:
            print(
                f"  [代理调度] 已刷新代理配置 · mode={str(latest_cfg.get('mode') or 'single_proxy')} "
                f"可用代理={len(latest_pool)} 轮换={latest_rotate}"
            )
        return latest_cfg, latest_pool, latest_fallback, latest_rotate, latest_offset
    protocol_runtime = ProtocolRuntimeSettings.from_config(reg_cfg)
    try:
        dispatch_interval = max(
            0.0,
            float(reg_cfg.get("protocol_dispatch_interval_ms") or 0) / 1000.0,
        )
    except (TypeError, ValueError):
        dispatch_interval = 0.0
    try:
        dispatch_interval_max = max(
            dispatch_interval,
            float(reg_cfg.get("protocol_dispatch_interval_max_ms") or 0)
            / 1000.0,
        )
    except (TypeError, ValueError):
        dispatch_interval_max = dispatch_interval
    dispatch_pacing_lock = asyncio.Lock()
    next_dispatch_at = 0.0

    async def run_initial_registration_thread(function, /, *args, **kwargs):
        """Pace the moment a pool thread actually begins the first attempt.

        Pacing only the coroutine submission is insufficient when the executor
        is busy: several queued calls can become runnable together later.  A
        short thread-to-loop handshake keeps the configured live width while
        ensuring the next initial call is not admitted until this one has
        reached its worker thread.
        """
        nonlocal next_dispatch_at
        if dispatch_interval <= 0:
            return await run_registration_thread(function, *args, **kwargs)
        loop = asyncio.get_running_loop()
        started = asyncio.Event()

        def mark_started(*worker_args, **worker_kwargs):
            loop.call_soon_threadsafe(started.set)
            return function(*worker_args, **worker_kwargs)

        worker_task: asyncio.Task | None = None
        async with dispatch_pacing_lock:
            current = time.monotonic()
            if next_dispatch_at > current:
                await asyncio.sleep(next_dispatch_at - current)
            worker_task = asyncio.create_task(
                run_registration_thread(mark_started, *args, **kwargs)
            )
            try:
                await started.wait()
            except asyncio.CancelledError:
                worker_task.cancel()
                try:
                    await worker_task
                except (asyncio.CancelledError, Exception):
                    pass
                raise
            next_dispatch_at = time.monotonic() + random.uniform(
                dispatch_interval,
                dispatch_interval_max,
            )
        return await worker_task
    batch_stats_lock = threading.Lock()
    batch_stats: dict[str, Any] = {
        "done": 0,
        "success": 0,
        "fail": 0,
        "skipped": 0,
        "start_time": time.time(),
    }

    print(f"  GPT 纯协议注册  总数={n} 并发={conc} 邮箱可用={available}")
    results: list[dict[str, Any] | None] = [None] * n
    # Retry candidates must be claimed through the same process-wide registry
    # as the first plan.  Rolling batches overlap by design, so a positional
    # slice can contain an address that a newer batch has already reserved.
    retry_emails = list(
        available_emails if (not fixed_email or fixed_alias_batch) else []
    )
    retry_email_lock = threading.Lock()
    batch_bad_proxies: set[str] = set()
    batch_bad_proxy_lock = threading.Lock()
    schedule_emails = planned_emails or [str(fixed_email or "")] * n
    task_waves = build_registration_waves(
        schedule_emails,
        conc,
        fixed_alias_batch=fixed_alias_batch,
    )
    released_planned_indices: set[int] = set()

    def release_planned_indices(indices) -> None:
        values = []
        for index in indices:
            if index in released_planned_indices:
                continue
            released_planned_indices.add(index)
            if index <= len(planned_emails):
                values.append(planned_emails[index - 1])
        if values:
            _release_planned_mailboxes(values)

    has_alias_pairs = any(is_pair for _indices, is_pair in task_waves)
    semaphore = asyncio.Semaphore(conc)
    proxy_limiter = ProxyConcurrencyLimiter()
    if proxy_pool:
        print("  [代理调度] 每条代理最多执行 1 个注册任务；共用代理的任务自动排队")
    if has_alias_pairs and not fixed_alias_batch:
        print("  [协议调度] 双别名按主邮箱分波执行；每对完整注册结束后再启动下一对")
        if callable(task_event):
            first_wave = set(task_waves[0][0]) if task_waves else set()
            for task_index, email in enumerate(schedule_emails, start=1):
                if task_index in first_wave:
                    continue
                task_group_id = (
                    str(group_plan[task_index - 1] or "").strip()
                    if isinstance(group_plan, list) and task_index <= len(group_plan)
                    else str(group_id or "").strip()
                )
                task_event(
                    task_index,
                    "queued",
                    email=email,
                    group_id=task_group_id,
                    step="等待前一双别名完整注册",
                )

    def claim_retry_email(current: str | None) -> str | None:
        """Reserve a current spare, including stock added after batch start."""
        with retry_email_lock:
            candidates = list(retry_emails)
            try:
                latest_capacity = count_pool_capacity(
                    mail_config,
                    provider_type=(
                        provider_type
                        if str(provider_type or "auto").lower()
                        not in {"", "auto", "any", "all"}
                        else None
                    ),
                )
                fresh_emails, _unreachable = available_emails_with_responsive_pickup(
                    mail_config, list(latest_capacity.get("emails") or [])
                )
                candidates.extend(fresh_emails)
            except Exception:
                pass
            seen: set[str] = set()
            for candidate in candidates:
                email = str(candidate or "").strip().lower()
                if (
                    not email
                    or email in seen
                    or email == str(current or "").strip().lower()
                ):
                    continue
                seen.add(email)
                claimed = _claim_planned_mailboxes([email], 1)
                if not claimed:
                    continue
                # This callback belongs to the individual run_task coroutine,
                # so every exit path (success, cancellation or exception)
                # releases its replacement reservation.
                owner_task = asyncio.current_task()
                if owner_task is not None:
                    owner_task.add_done_callback(
                        lambda _task, values=tuple(claimed):
                        _release_planned_mailboxes(values)
                    )
                return claimed[0]
            return None

    def bad_proxy_snapshot(local: set[str]) -> set[str]:
        with batch_bad_proxy_lock:
            return set(batch_bad_proxies) | set(local)

    def quarantine_proxy(proxy: str) -> int:
        if not proxy:
            return 0
        with batch_bad_proxy_lock:
            batch_bad_proxies.add(proxy)
            return len(batch_bad_proxies)

    def alias_proxy_retryable(detail: str) -> bool:
        text = str(detail or "").lower()
        if any(
            marker in text
            for marker in (
                "rate_limit_exceeded",
                "invalid_auth_step",
                "invalid_state",
                "password_add_http_409",
            )
        ):
            return False
        return any(
            marker in text
            for marker in (
                "curl: (7)",
                "curl: (28)",
                "curl: (35)",
                "curl: (56)",
                "curl: (97)",
                "cannot complete socks5 connection",
                "tls connect error",
                "wrong_version_number",
                "could not resolve proxy",
                "proxy connect",
                "proxyerror",
                "connection reset by peer",
                "connection closed abruptly",
            )
        )

    def mailbox_delivery_retryable(detail: str) -> bool:
        return _registration_mailbox_delivery_retryable(detail)

    def stopped() -> bool:
        return bool(stop()) or (
            cancel_event is not None and cancel_event.is_set()
        )

    async def wait_until_resumed(index: int, task_group_id: str, task_email: str | None) -> bool:
        logged = False
        while paused():
            if stopped():
                return False
            if not logged and callable(task_event):
                task_event(
                    index,
                    "paused",
                    group_id=task_group_id,
                    email=task_email,
                    step="任务派发已暂停",
                )
                logged = True
            await asyncio.sleep(0.25)
        if logged and callable(task_event):
            task_event(
                index,
                "queued",
                group_id=task_group_id,
                email=task_email,
                step="任务派发已继续",
            )
        return not stopped()

    def mailbox_wait_enabled() -> bool:
        if not callable(mailbox_wait_check):
            return False
        try:
            return bool(mailbox_wait_check())
        except Exception:
            return False

    async def wait_for_mailbox_restock(
        index: int,
        task_group_id: str,
        task_email: str | None,
        wait_count: int,
    ) -> bool:
        """Sleep without occupying a registration thread until supply changes."""
        delay = min(5.0, 0.5 * (2 ** min(4, max(0, wait_count - 1))))
        if callable(task_event):
            task_event(
                index,
                "queued",
                group_id=task_group_id,
                email=task_email,
                step="邮箱库存暂时不足，等待 CDK 补货",
            )
        sleepers: set[asyncio.Task] = {
            asyncio.create_task(asyncio.sleep(delay))
        }
        supply_waiter = None
        cancel_waiter = None
        if isinstance(mailbox_wakeup, asyncio.Event):
            supply_waiter = asyncio.create_task(mailbox_wakeup.wait())
            sleepers.add(supply_waiter)
        if isinstance(cancel_event, asyncio.Event):
            cancel_waiter = asyncio.create_task(cancel_event.wait())
            sleepers.add(cancel_waiter)
        done, pending = await asyncio.wait(
            sleepers,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for waiter in pending:
            waiter.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        if supply_waiter is not None and supply_waiter in done:
            mailbox_wakeup.clear()
        if cancel_waiter is not None and cancel_waiter in done:
            return False
        return not stopped() and not drain() and mailbox_wait_enabled()

    async def claim_delivery_replacement(
        index: int,
        task_group_id: str,
        current_email: str | None,
    ) -> str | None:
        """Give an in-flight OTP failure priority over a brand-new task.

        In rolling unlimited mode the dispatcher may reserve newly supplied
        inboxes while this coroutine is still unwinding the failed attempt.
        Waiting briefly keeps the same registration station alive and lets the
        dedicated mailbox thread publish its reserve instead of turning a
        temporary delivery miss into a hard failure.
        """
        replacement = claim_retry_email(current_email)
        if replacement or not mailbox_wait_enabled():
            return replacement
        try:
            wait_budget = max(
                5.0,
                min(
                    60.0,
                    float(reg_cfg.get("mailbox_replacement_wait_seconds") or 30),
                ),
            )
        except (TypeError, ValueError):
            wait_budget = 30.0
        deadline = time.monotonic() + wait_budget
        wait_count = 0
        announced = False
        while time.monotonic() < deadline and not stopped() and not drain():
            if not announced and callable(task_event):
                task_event(
                    index,
                    "running",
                    group_id=task_group_id,
                    email=current_email,
                    step="本次邮箱未收到验证码，优先等待邮箱线程补充备用邮箱",
                )
                announced = True
            wait_count += 1
            if not await wait_for_mailbox_restock(
                index,
                task_group_id,
                current_email,
                wait_count,
            ):
                break
            replacement = claim_retry_email(current_email)
            if replacement:
                return replacement
        return None

    async def run_task(
        index: int,
        start_barrier: asyncio.Barrier | None = None,
        paired_alias: bool = False,
    ) -> None:
        async with semaphore:
            task_group_id = (
                str(group_plan[index - 1] or "").strip()
                if isinstance(group_plan, list) and index <= len(group_plan)
                else str(group_id or "").strip()
            )
            task_email = (
                planned_emails[index - 1]
                if index <= len(planned_emails)
                else fixed_email
            )
            # A pair is admitted as one wave so a stop request cannot leave
            # one alias waiting forever at the two-task start barrier.
            if drain() and not paired_alias:
                if callable(task_event):
                    task_event(
                        index,
                        "cancelled",
                        group_id=task_group_id,
                        email=task_email,
                        step="已停止派发，任务未启动",
                    )
                return
            if not await wait_until_resumed(index, task_group_id, task_email):
                if callable(task_event):
                    task_event(index, "cancelled", group_id=task_group_id, email=task_email, step="已跳过")
                return
            if callable(task_event):
                task_event(index, "queued", group_id=task_group_id, email=task_email, step="等待协议任务")
            record = None
            last_error = ""
            skipped = False
            task_metrics = None
            failed_proxies: set[str] = set()
            mailbox_wait_count = 0
            mailbox_wait_cancelled = False
            resume_security_account: dict[str, Any] = {}
            # One email address is one account identity. Proxy rotation may
            # rebuild the HTTP session, but every retry for the same email must
            # reuse this exact fingerprint/device pair. A replacement email
            # receives a new pair because it is a different account.
            identity_by_email: dict[str, tuple[dict[str, Any], str]] = {}
            attempt_fingerprint: dict[str, Any] = {}
            attempt_device_id = ""
            initial_auth_dispatch = True

            def identity_for(email: str | None, proxy: str) -> tuple[dict[str, Any], str]:
                key = str(email or "").strip().lower() or f"task:{index}"
                existing = identity_by_email.get(key)
                if existing is None:
                    existing = (_make_browser_fingerprint(proxy), str(uuid.uuid4()))
                    identity_by_email[key] = existing
                return dict(existing[0]), existing[1]

            if start_barrier is not None:
                if callable(task_event):
                    task_event(
                        index,
                        "queued",
                        group_id=task_group_id,
                        email=task_email,
                        step="双别名已就绪，等待同步启动",
                    )
                try:
                    await asyncio.wait_for(start_barrier.wait(), timeout=3.0)
                except (asyncio.TimeoutError, asyncio.BrokenBarrierError):
                    if stopped():
                        return
                    raise RuntimeError("dual_alias_start_barrier_timeout")
            for attempt in range(attempt_limit + 1):
                if not await wait_until_resumed(index, task_group_id, task_email):
                    break
                attempt_error = ""
                (
                    attempt_proxy_cfg,
                    attempt_proxy_pool,
                    attempt_fallback,
                    attempt_rotate,
                    attempt_offset,
                ) = current_proxy_snapshot()

                def attempt_event(
                    event_index: int,
                    status: str | None = None,
                    **fields: Any,
                ) -> None:
                    nonlocal attempt_error, last_error, skipped, task_email
                    actual_email = str(fields.get("email") or "").strip().lower()
                    if actual_email:
                        # If the provider reports the concrete address after
                        # the attempt starts, bind the identity already used by
                        # that attempt to the concrete account key.
                        if attempt_fingerprint and actual_email not in identity_by_email:
                            identity_by_email[actual_email] = (
                                dict(attempt_fingerprint),
                                attempt_device_id,
                            )
                        task_email = actual_email
                    mailbox_wait_reason = str(
                        fields.get("mailbox_wait_reason") or ""
                    ).strip()
                    detail = str(fields.get("error") or mailbox_wait_reason).strip()
                    if detail:
                        attempt_error = detail
                        last_error = detail
                    if status == "skipped" or str(fields.get("skip_reason") or "").strip() == PasswordResetRequired.code:
                        skipped = True
                    if callable(task_event):
                        forwarded = dict(fields)
                        forwarded.pop("mailbox_wait_reason", None)
                        forwarded.setdefault("email", task_email)
                        retryable_slot_failure = bool(
                            fixed_email is None
                            and detail
                            and (
                                mailbox_delivery_retryable(detail)
                                or (
                                    not registration_requires_manual_review(detail)
                                    and retryable_registration_failure(detail)
                                )
                            )
                        )
                        if _registration_proxy_transport_error(detail):
                            forwarded.pop("error", None)
                            forwarded["step"] = "当前代理连接失败，等待代理连接重试"
                            status = "running"
                        elif retryable_slot_failure:
                            # register_one reports the individual attempt. The
                            # rolling panel must not consume this slot or count
                            # a failure before the scheduler has tried a fresh
                            # mailbox. A final failed event is emitted below
                            # only after replacement attempts are exhausted.
                            forwarded.pop("error", None)
                            forwarded["step"] = (
                                "本次邮箱未收到验证码，正在切换新邮箱重试"
                                if mailbox_delivery_retryable(detail)
                                else "服务瞬时失败，正在切换新邮箱重试"
                            )
                            status = "running"
                        task_event(event_index, status, **forwarded)

                proxy = _protocol_proxy_for_task(
                    attempt_proxy_pool,
                    index,
                    attempt,
                    rotate=attempt_rotate or bool(failed_proxies),
                    start_offset=attempt_offset,
                    retry_stride=max(1, conc),
                    excluded=bad_proxy_snapshot(failed_proxies),
                )
                if not proxy and attempt_fallback:
                    proxy = attempt_fallback
                attempt_fingerprint, attempt_device_id = identity_for(
                    task_email,
                    proxy,
                )

                def proxy_wait_event() -> None:
                    if callable(task_event):
                        task_event(
                            index,
                            "queued",
                            group_id=task_group_id,
                            email=task_email,
                            proxy=proxy_brief(proxy),
                            step="等待当前代理空闲（每条代理并发上限 1）",
                        )

                job_cancelled = False
                while True:
                    attempt_error = ""
                    wait_this_attempt = (
                        mailbox_wait_enabled()
                        and fixed_email is None
                        and not paired_alias
                    )
                    try:
                        async with proxy_limiter.slot(
                            proxy, stop_check=stopped, on_wait=proxy_wait_event
                        ):
                            if not await wait_until_resumed(index, task_group_id, task_email):
                                job_cancelled = True
                                break
                            task_runtime = protocol_runtime.for_proxy_attempt(attempt).with_deadline(
                                time.monotonic() + protocol_runtime.account_timeout
                            )
                            if task_metrics is None:
                                task_metrics = RegistrationMetrics()
                            registration_runner = (
                                run_initial_registration_thread
                                if initial_auth_dispatch
                                else run_registration_thread
                            )
                            initial_auth_dispatch = False
                            record = await registration_runner(
                                register_one,
                                index,
                                mail_config=mail_config,
                                proxy=proxy,
                                fixed_email=task_email,
                                provider_type=provider_type,
                                stop_check=stopped,
                                task_event=attempt_event,
                                proxy_config=attempt_proxy_cfg,
                                sms_config=sms_cfg,
                                group_id=task_group_id,
                                post_register_health_check=post_register_health_check,
                                protocol_runtime=task_runtime,
                                registration_metrics=task_metrics,
                                batch_stats=batch_stats,
                                batch_stats_lock=batch_stats_lock,
                                allow_planned_email_fallback=(
                                    fixed_email is None and not paired_alias
                                ),
                                wait_for_mailbox_supply=wait_this_attempt,
                                resume_security_account=(
                                    dict(resume_security_account)
                                    if resume_security_account
                                    else None
                                ),
                                fingerprint=dict(attempt_fingerprint),
                                device_id=attempt_device_id,
                            )
                    except JobCancelled:
                        job_cancelled = True
                        break
                    if (
                        wait_this_attempt
                        and _generic_mailbox_pool_exhaustion(attempt_error)
                    ):
                        mailbox_wait_count += 1
                        if not await wait_for_mailbox_restock(
                            index,
                            task_group_id,
                            task_email,
                            mailbox_wait_count,
                        ):
                            mailbox_wait_cancelled = True
                            break
                        continue
                    break
                if job_cancelled or mailbox_wait_cancelled:
                    break
                if skipped:
                    break
                if str(attempt_error or "").lower().find(PasswordResetRequired.code) >= 0:
                    skipped = True
                    break
                if record:
                    break
                post_registration_proxy_failed = (
                    _post_registration_fast_retryable_error(attempt_error)
                )
                if post_registration_proxy_failed:
                    latest_checkpoint = find_account_record(task_email or "")
                    if not latest_checkpoint:
                        break
                    if protocol_runtime.defer_security_after_account_created:
                        checkpoint_state = str(
                            latest_checkpoint.get("registration_state") or ""
                        ).lower()
                        checkpoint_has_session = bool(
                            str(latest_checkpoint.get("access_token") or "").strip()
                            and str(latest_checkpoint.get("account_id") or "").strip()
                        )
                        if checkpoint_state == "security_pending" and checkpoint_has_session:
                            record = dict(latest_checkpoint)
                            record["registration_metrics"] = (
                                task_metrics.snapshot()
                                if task_metrics is not None
                                else None
                            )
                            if callable(task_event):
                                task_event(
                                    index,
                                    "success",
                                    group_id=task_group_id,
                                    email=task_email,
                                    step=(
                                        "账号已建立；当前线路的安全补全失败，"
                                        "已立即交副线程继续"
                                    ),
                                    registration_metrics=record["registration_metrics"],
                                )
                        # Never spend another foreground proxy attempt on
                        # password/TOTP after account creation in throughput
                        # mode. A checkpoint without a session remains pending
                        # for the recovery workers instead of being counted as
                        # a successful established account.
                        break
                    resume_security_account = dict(latest_checkpoint)
                elif (
                    registration_requires_manual_review(attempt_error)
                    and not mailbox_delivery_retryable(attempt_error)
                ):
                    break
                proxy_failed = _registration_proxy_transport_error(attempt_error)
                if (
                    not proxy_failed
                    and (
                        failure_kind(attempt_error) == "authorization_step"
                        or "username_already_exists" in str(attempt_error)
                    )
                ):
                    # Keep the original mailbox and its failure available for
                    # explicit retry/login instead of replacing the card's email.
                    break
                delivery_failed = mailbox_delivery_retryable(attempt_error)
                transient_failed = retryable_registration_failure(attempt_error)
                alias_pinned = fixed_alias_batch or paired_alias
                if (
                    alias_pinned
                    and not alias_proxy_retryable(attempt_error)
                    and not (paired_alias and (delivery_failed or transient_failed))
                ):
                    break
                if proxy_failed and proxy:
                    failed_proxies.add(proxy)
                    cooled = quarantine_proxy(proxy)
                    print(
                        f"  [协议调度] 任务{index} 本批次冷却代理 "
                        f"{proxy_brief(proxy)} · 原因={attempt_error[:180]} · 冷却数={cooled}"
                    )
                waf_failed = _registration_waf_retryable(attempt_error)
                proxy_retry_cap = (
                    waf_proxy_retry_limit if waf_failed else proxy_retry_limit
                )
                if proxy_failed and attempt < proxy_retry_cap:
                    next_proxy = _protocol_proxy_for_task(
                        attempt_proxy_pool,
                        index,
                        attempt + 1,
                        rotate=True,
                        start_offset=attempt_offset,
                        retry_stride=max(1, conc),
                        excluded=bad_proxy_snapshot(failed_proxies),
                    )
                    retry_action = (
                        "重建当前代理连接" if next_proxy == proxy else "切换下一条代理"
                    )
                    print(
                        f"  [协议调度] 任务{index} "
                        f"{'授权节点返回 403' if waf_failed else '当前代理 TLS/连接失败'}，"
                        f"{retry_action}重试 {attempt + 2}/{proxy_retry_cap + 1}"
                    )
                    if callable(task_event):
                        task_event(
                            index,
                            "running",
                            group_id=task_group_id,
                            email=task_email,
                            proxy=proxy_brief(next_proxy),
                            step=(
                                f"授权节点受阻，{retry_action}重试 {attempt + 2}/{proxy_retry_cap + 1}"
                                if waf_failed
                                else f"代理连接失败，{retry_action}重试 {attempt + 2}/{proxy_retry_cap + 1}"
                            ),
                        )
                    await asyncio.sleep(1.5 if waf_failed else 0.5)
                    continue
                if (
                    fixed_email is None
                    and not proxy_failed
                    and delivery_failed
                    and attempt < mailbox_delivery_retry_limit
                ):
                    replacement = await claim_delivery_replacement(
                        index,
                        task_group_id,
                        task_email,
                    )
                    if replacement and replacement != task_email:
                        previous = task_email
                        task_email = replacement
                        print(
                            f"  [协议调度] 任务{index} 邮箱槽位失败，"
                            f"切换备用槽位 {task_email}"
                        )
                        if callable(task_event):
                            task_event(
                                index,
                                "running",
                                group_id=task_group_id,
                                email=task_email,
                                step=(
                                    "邮箱槽位失败，已切换备用别名"
                                    if "+" in task_email.rsplit("@", 1)[0]
                                    else "邮箱槽位失败，已切换备用邮箱"
                                ),
                                previous_email=previous,
                            )
                        await asyncio.sleep(0.25)
                        continue
                    else:
                        # The original mailbox may already be quarantined by an
                        # OTP timeout.  Retrying that same address only fails at
                        # allocation and hides the useful original error behind
                        # a misleading "领取邮箱" failure.
                        break
                if (
                    fixed_email is None
                    and not proxy_failed
                    and transient_failed
                    and attempt < transient_retry_limit
                ):
                    replacement = claim_retry_email(task_email)
                    if replacement and replacement != task_email:
                        previous = task_email
                        task_email = replacement
                        print(
                            f"  [协议调度] 任务{index} 瞬时服务故障，"
                            f"切换备用槽位 {task_email}"
                        )
                        if callable(task_event):
                            task_event(
                                index,
                                "running",
                                group_id=task_group_id,
                                email=task_email,
                                step="服务瞬时超时，已切换新邮箱继续注册",
                                previous_email=previous,
                            )
                        await asyncio.sleep(0.5)
                        continue
                    break
                if attempt >= max_retries:
                    break
                if fixed_email is None and not proxy_failed and not paired_alias:
                    replacement = claim_retry_email(task_email)
                    if replacement and replacement != task_email:
                        previous = task_email
                        task_email = replacement
                        print(
                            f"  [协议调度] 任务{index} 邮箱槽位失败，"
                            f"切换备用槽位 {task_email}"
                        )
                        if callable(task_event):
                            task_event(
                                index,
                                "running",
                                group_id=task_group_id,
                                email=task_email,
                                step=(
                                    "邮箱槽位失败，已切换备用别名"
                                    if "+" in task_email.rsplit("@", 1)[0]
                                    else "邮箱槽位失败，已切换备用邮箱"
                                ),
                                previous_email=previous,
                            )
                    else:
                        break
                await asyncio.sleep(1.5)
            results[index - 1] = record
            if skipped:
                return
            if not record:
                if stopped() or mailbox_wait_cancelled:
                    if callable(task_event):
                        task_event(
                            index,
                            "cancelled",
                            group_id=task_group_id,
                            email=task_email,
                            step=(
                                "已停止等待邮箱"
                                if mailbox_wait_cancelled and not stopped()
                                else "已停止"
                            ),
                        )
                    return
                transport_error = _registration_proxy_transport_error(last_error)
                waf_pending = _registration_waf_retryable(last_error)
                security_pending = _post_registration_security_pending(last_error)
                delivery_pending = mailbox_delivery_retryable(last_error)
                if transport_error:
                    with batch_stats_lock:
                        batch_stats["done"] = int(batch_stats.get("done") or 0) + 1
                if callable(task_event):
                    task_event(
                        index,
                        "pending" if (security_pending or delivery_pending or transport_error) else "failed",
                        group_id=task_group_id,
                        email=task_email,
                        error=last_error or "protocol_register_failed",
                        step=(
                            "账号已建立；前台换代理续办用尽，已交副线程继续补全"
                            if security_pending and transport_error
                            else "账号已建立，已交副线程继续补全"
                            if security_pending
                            else "邮箱验证码暂未送达，已交副线程按 10 分钟间隔复查"
                            if delivery_pending
                            else "授权节点连续返回 403，邮箱未标坏并已释放给后续主线程重试"
                            if waf_pending
                            else "代理线路连续不可用，邮箱未标坏并已释放给后续主线程重试"
                            if transport_error
                            else
                            f"代理重试用尽：{last_error[:140]}"
                            if transport_error
                            else (last_error[:160] or "协议注册失败")
                        ),
                    )

    for wave_number, (indices, is_alias_pair) in enumerate(task_waves, start=1):
        controller = DISPATCH_CONTROLLER.get()
        if controller:
            controller.set_wave(len(indices), is_alias_pair)
        if stopped():
            release_planned_indices(range(1, len(planned_emails) + 1))
            break
        if drain():
            for remaining_indices, _remaining_pair in task_waves[wave_number - 1:]:
                for index in remaining_indices:
                    task_group_id = (
                        str(group_plan[index - 1] or "").strip()
                        if isinstance(group_plan, list) and index <= len(group_plan)
                        else str(group_id or "").strip()
                    )
                    task_email = (
                        planned_emails[index - 1]
                        if index <= len(planned_emails)
                        else fixed_email
                    )
                    if callable(task_event):
                        task_event(
                            index,
                            "cancelled",
                            group_id=task_group_id,
                            email=task_email,
                            step="已停止派发，任务未启动",
                        )
                    release_planned_indices([index])
            break
        if is_alias_pair and wave_number > 1:
            print(
                f"  [协议调度] 上一双别名已完整结束，启动下一对 "
                f"({indices[0]}-{indices[-1]}/{n})"
            )
        barrier = asyncio.Barrier(2) if is_alias_pair and len(indices) == 2 and conc >= 2 else None
        try:
            await asyncio.gather(
                *(run_task(index, barrier, is_alias_pair) for index in indices)
            )
        finally:
            release_planned_indices(indices)
    return [item for item in results if item]


async def run_protocol_login(
    app_config: dict[str, Any],
    *,
    total: int | None = None,
    concurrency: int | None = None,
    fixed_email: str | None = None,
    provider_type: str | None = None,
    stop_check=None,
    cancel_event: asyncio.Event | None = None,
    task_event=None,
) -> list[dict[str, Any]]:
    """Run standalone ChatGPT NextAuth email-code logins."""
    from mail import release_stale_in_use

    reg_cfg = (
        app_config.get("registration")
        if isinstance(app_config.get("registration"), dict)
        else {}
    )
    source_mail = app_config.get("mail") if isinstance(app_config.get("mail"), dict) else {}
    mail_config = dict(source_mail)
    mail_config["wait_timeout"] = max(
        10,
        int(
            reg_cfg.get("protocol_login_otp_timeout")
            or reg_cfg.get("protocol_otp_timeout")
            or source_mail.get("wait_timeout")
            or 90
        ),
    )
    mail_config["wait_chunk"] = max(
        30,
        min(
            45,
            int(
                reg_cfg.get("protocol_login_poll_chunk")
                or reg_cfg.get("protocol_otp_poll_chunk")
                or 45
            ),
        ),
    )
    mail_config["request_timeout"] = max(
        15,
        int(source_mail.get("request_timeout") or 30),
    )
    proxy_cfg = app_config.get("proxy") if isinstance(app_config.get("proxy"), dict) else {}
    stop = stop_check if callable(stop_check) else (lambda: False)
    if not str(fixed_email or "").strip():
        raise ValueError("协议登录必须指定 fixed_email / --email，避免重复登录同一邮箱")
    n = conc = 1
    max_retries = max(0, int(reg_cfg.get("protocol_login_retries") or 1))

    release_stale_in_use()
    proxy_pool = resolve_rotating_proxy_pool(
        proxy_cfg,
        count=max(2, max_retries + 1),
        advance=n,
    )
    fallback_proxy = (
        normalize_proxy_url(str(proxy_cfg.get("url") or ""))
        if proxy_cfg.get("enabled")
        else ""
    )
    if not proxy_pool and fallback_proxy:
        proxy_pool = [fallback_proxy]
    rotate = bool(proxy_pool)
    proxy_retry_limit = max(
        max_retries,
        min(5, max(0, len(set(proxy_pool)) - 1)),
    )
    proxy_retry_limit = proxy_retry_budget(reg_cfg, proxy_retry_limit)
    protocol_runtime = ProtocolRuntimeSettings.from_config(reg_cfg)
    proxy_start_offset = 0

    print(f"  GPT 协议登录  总数={n} 并发={conc}")
    semaphore = asyncio.Semaphore(conc)
    results: list[dict[str, Any] | None] = [None] * n

    async def run_task(index: int) -> None:
        async with semaphore:
            if stop() or (cancel_event is not None and cancel_event.is_set()):
                if callable(task_event):
                    task_event(index, "cancelled", step="已跳过")
                return
            record = None
            last_error = ""
            failed_proxies: set[str] = set()

            def capture_event(_index, _status=None, **fields):
                nonlocal last_error
                detail = str(fields.get("error") or "").strip()
                if detail:
                    last_error = detail
                if callable(task_event):
                    forwarded = dict(fields)
                    transport_error = is_proxy_transport_error(detail)
                    if transport_error:
                        forwarded.pop("error", None)
                        forwarded["step"] = "当前代理连接失败，正在切换下一条代理"
                        _status = "running"
                    forwarded.setdefault("email", str(fixed_email or "").strip())
                    task_event(_index, _status, **forwarded)

            for attempt in range(proxy_retry_limit + 1):
                if stop() or (cancel_event is not None and cancel_event.is_set()):
                    break
                if failed_proxies and len(failed_proxies) >= len(set(proxy_pool)):
                    break
                proxy = _protocol_proxy_for_task(
                    proxy_pool,
                    index,
                    attempt,
                    rotate=rotate or bool(failed_proxies),
                    start_offset=proxy_start_offset,
                    excluded=failed_proxies,
                )
                task_runtime = protocol_runtime.for_proxy_attempt(attempt).with_deadline(
                    time.monotonic() + protocol_runtime.account_timeout
                )
                record = await asyncio.to_thread(
                    login_one,
                    index,
                    mail_config=mail_config,
                    proxy=proxy,
                    fixed_email=fixed_email,
                    provider_type=provider_type,
                    stop_check=stop,
                    task_event=capture_event,
                    error_sink=lambda detail: capture_event(index, "running", error=detail),
                    proxy_config=proxy_cfg,
                    protocol_runtime=task_runtime,
                )
                if record:
                    break
                if "account_deactivated" in last_error.lower():
                    break
                transport_error = is_proxy_transport_error(last_error)
                if transport_error and proxy:
                    failed_proxies.add(proxy)
                if transport_error and proxy and attempt < proxy_retry_limit:
                    if len(failed_proxies) >= len(set(proxy_pool)):
                        break
                    next_proxy = _protocol_proxy_for_task(
                        proxy_pool,
                        index,
                        attempt + 1,
                        rotate=True,
                        start_offset=proxy_start_offset,
                        excluded=failed_proxies,
                    )
                    print(
                        f"  [协议调度] 登录任务{index} 当前代理 TLS/连接失败，"
                        f"切换代理重试 {attempt + 2}/{proxy_retry_limit + 1}"
                    )
                    if callable(task_event):
                        task_event(
                            index,
                            "running",
                            email=str(fixed_email or "").strip(),
                            proxy=proxy_brief(next_proxy),
                            step=f"代理连接失败，已切换下一条代理重试 {attempt + 2}/{proxy_retry_limit + 1}",
                        )
                    await asyncio.sleep(0.5)
                    continue
                if attempt < max_retries:
                    await asyncio.sleep(1.5)
                else:
                    break
            results[index - 1] = record
            if not record and callable(task_event):
                task_event(
                    index,
                    "failed",
                    email=str(fixed_email or "").strip(),
                    error=last_error or "protocol_login_failed",
                    step=(
                        f"代理重试用尽：{last_error[:160]}"
                        if is_proxy_transport_error(last_error)
                        else (last_error[:180] or "协议登录失败")
                    ),
                )

    await asyncio.gather(*(run_task(i) for i in range(1, n + 1)))
    return [item for item in results if item]


def _protocol_mailbox_provider_map(mail_config: dict[str, Any]) -> dict[str, str]:
    """Index configured mailbox addresses so batch login can preflight them."""
    result: dict[str, str] = {}
    providers = mail_config.get("providers")
    if not isinstance(providers, list):
        return result
    for provider in providers:
        if not isinstance(provider, dict):
            continue
        provider_type = normalize_provider_type(str(provider.get("type") or ""))
        if provider_type not in CANONICAL_PROVIDER_TYPES:
            continue
        lines = str(provider.get("mailboxes") or provider.get("pool") or "")
        if provider_type in {"domain_api", "maddy_webui"}:
            parser = parse_domain_mailboxes
        else:
            parser = parse_icloud_credentials if provider_type == "icloud_api" else parse_outlook_credentials
        try:
            entries = parser(lines)
        except Exception:
            continue
        for entry in entries:
            email = str(entry.get("email") or "").strip().lower()
            if email:
                result.setdefault(email, provider_type)
    return result


def _protocol_relogin_candidates(
    accounts: list[dict[str, Any]],
    mailbox_providers: dict[str, str],
) -> tuple[list[tuple[dict[str, Any], str]], dict[str, int]]:
    """Select accounts with both stored credentials for direct protocol login."""
    from common.account_store import normalized_health_status

    candidates: list[tuple[dict[str, Any], str]] = []
    skipped = {
        "healthy_transient_error": 0,
        "account_deactivated": 0,
        "mailbox_missing": 0,
        "credentials_missing": 0,
        "unsupported_state": 0,
    }
    for account in accounts:
        state = normalized_health_status(account)
        account_status = str(account.get("status") or "").strip()
        email = str(account.get("email") or "").strip().lower()
        blocked = str(account.get("reauth_blocked_reason") or "").strip().lower()
        health_error = str(account.get("health_error") or "").strip().lower()
        if blocked == "account_deactivated" or "account_deactivated" in health_error:
            skipped["account_deactivated"] += 1
            continue

        needs_login = state in {"invalid", "reauth_required"}
        # A normal account with a transport error needs a health retry later,
        # not an OTP login that would rotate a valid session unnecessarily.
        if state == "error":
            needs_login = account_status == "异常"
            if not needs_login:
                skipped["healthy_transient_error"] += 1
        if not needs_login:
            skipped["unsupported_state"] += 1
            continue
        provider_type = mailbox_providers.get(
            email,
            str(account.get("provider_type") or "").strip(),
        )
        if not email or not str(account.get("password") or "").strip() or not str(account.get("totp_secret") or "").strip():
            skipped["credentials_missing"] += 1
            continue
        candidates.append((account, provider_type or ""))
    return candidates, skipped


async def run_protocol_relogin(
    app_config: dict[str, Any],
    *,
    total: int | None = None,
    concurrency: int | None = None,
    stop_check=None,
    cancel_event: asyncio.Event | None = None,
    task_event=None,
) -> dict[str, Any]:
    """Re-login all locally recorded accounts requiring a new session."""
    from common.account_store import load_accounts, upsert_account_record
    from mail import release_stale_in_use

    source_mail = app_config.get("mail") if isinstance(app_config.get("mail"), dict) else {}
    mail_config = dict(source_mail)
    reg_cfg = app_config.get("registration") if isinstance(app_config.get("registration"), dict) else {}
    mail_config["wait_timeout"] = max(
        10,
        int(
            reg_cfg.get("protocol_login_otp_timeout")
            or reg_cfg.get("protocol_otp_timeout")
            or source_mail.get("wait_timeout")
            or 90
        ),
    )
    mail_config["wait_chunk"] = max(
        30,
        min(
            45,
            int(
                reg_cfg.get("protocol_login_poll_chunk")
                or reg_cfg.get("protocol_otp_poll_chunk")
                or 45
            ),
        ),
    )
    mail_config["request_timeout"] = max(
        15,
        int(source_mail.get("request_timeout") or 30),
    )
    proxy_cfg = app_config.get("proxy") if isinstance(app_config.get("proxy"), dict) else {}
    stop = stop_check if callable(stop_check) else (lambda: False)
    release_stale_in_use()

    mailbox_providers = _protocol_mailbox_provider_map(mail_config)
    candidates, skipped = _protocol_relogin_candidates(load_accounts(), mailbox_providers)
    if total is not None:
        candidates = candidates[: max(0, int(total))]

    max_concurrency = max(1, int(concurrency if concurrency is not None else 1))
    max_retries = max(0, int(reg_cfg.get("protocol_login_retries") or 1))
    proxy_pool = resolve_rotating_proxy_pool(
        proxy_cfg,
        count=max(len(candidates), max_concurrency, max_retries + 1, 1) + 2,
        advance=len(candidates),
    )
    fallback_proxy = (
        normalize_proxy_url(str(proxy_cfg.get("url") or ""))
        if proxy_cfg.get("enabled")
        else ""
    )
    if not proxy_pool and fallback_proxy:
        proxy_pool = [fallback_proxy]
    rotate = bool(proxy_pool)
    protocol_runtime = ProtocolRuntimeSettings.from_config(reg_cfg)
    proxy_start_offset = 0
    proxy_retry_limit = max(
        max_retries,
        min(5, max(0, len(set(proxy_pool)) - 1)),
    )
    results: dict[str, Any] = {
        "selected": len(candidates),
        "attempted": 0,
        "succeeded": 0,
        "failed": 0,
        "skipped": skipped,
        "success_emails": [],
        "failed_emails": [],
    }
    if not candidates:
        print("  GPT 协议批量重登录：没有匹配到待处理账号")
        return results

    print(
        f"  GPT 协议批量重登录  总数={len(candidates)} "
        f"并发={max_concurrency} 重试={max_retries}"
    )
    semaphore = asyncio.Semaphore(max_concurrency)
    result_lock = asyncio.Lock()

    async def run_task(index: int, account: dict[str, Any], provider_type: str) -> None:
        email = str(account.get("email") or "").strip()
        async with semaphore:
            async with result_lock:
                results["attempted"] += 1
            if stop() or (cancel_event is not None and cancel_event.is_set()):
                async with result_lock:
                    results["failed"] += 1
                    results["failed_emails"].append(email)
                if callable(task_event):
                    task_event(index, "cancelled", email=email, step="已跳过")
                return

            last_error = ""

            def capture_event(_index, _status=None, **fields):
                nonlocal last_error
                detail = str(fields.get("error") or "").strip()
                if detail and len(detail) >= len(last_error):
                    last_error = detail
                if callable(task_event):
                    forwarded = dict(fields)
                    if is_proxy_transport_error(detail):
                        forwarded.pop("error", None)
                        forwarded["step"] = "当前代理连接失败，正在切换下一条代理"
                        _status = "running"
                    forwarded.setdefault("email", email)
                    task_event(_index, _status, **forwarded)

            record = None
            failed_proxies: set[str] = set()

            for attempt in range(proxy_retry_limit + 1):
                if stop() or (cancel_event is not None and cancel_event.is_set()):
                    break
                if failed_proxies and len(failed_proxies) >= len(set(proxy_pool)):
                    break
                proxy = _protocol_proxy_for_task(
                    proxy_pool,
                    index,
                    attempt,
                    rotate=rotate or bool(failed_proxies),
                    start_offset=proxy_start_offset,
                    excluded=failed_proxies,
                )
                task_runtime = protocol_runtime.with_deadline(
                    time.monotonic() + protocol_runtime.account_timeout
                )
                record = await asyncio.to_thread(
                    login_with_password_totp_one,
                    index,
                    email=email,
                    password=str(account.get("password") or "").strip(),
                    totp_secret=str(account.get("totp_secret") or "").strip(),
                    proxy=proxy,
                    stop_check=stop,
                    task_event=capture_event,
                    error_sink=lambda detail: capture_event(index, "failed", error=detail),
                    proxy_config=proxy_cfg,
                    protocol_runtime=task_runtime,
                )
                if record:
                    break
                if "account_deactivated" in last_error.lower():
                    break
                transport_error = is_proxy_transport_error(last_error)
                if transport_error and proxy:
                    failed_proxies.add(proxy)
                if transport_error and proxy and attempt < proxy_retry_limit:
                    if len(failed_proxies) >= len(set(proxy_pool)):
                        break
                    next_proxy = _protocol_proxy_for_task(
                        proxy_pool,
                        index,
                        attempt + 1,
                        rotate=True,
                        start_offset=proxy_start_offset,
                        excluded=failed_proxies,
                    )
                    if callable(task_event):
                        task_event(
                            index,
                            "running",
                            email=email,
                            proxy=proxy_brief(next_proxy),
                            step=f"代理连接失败，已切换下一条代理重试 {attempt + 2}/{proxy_retry_limit + 1}",
                        )
                    await asyncio.sleep(0.5)
                    continue
                if attempt < max_retries:
                    await asyncio.sleep(1.5)
                else:
                    break

            async with result_lock:
                deactivated = "account_deactivated" in last_error.lower()
                if deactivated:
                    skipped["account_deactivated"] += 1
                elif record:
                    results["succeeded"] += 1
                    results["success_emails"].append(email)
                else:
                    results["failed"] += 1
                    results["failed_emails"].append(email)
            if deactivated:
                upsert_account_record(
                    {
                        **account,
                        "status": "已封号",
                        "health_status": "invalid",
                        "health_checked_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                        "health_error": "account_deactivated: account has been deleted or deactivated",
                        "reauth_blocked_reason": "account_deactivated",
                        "updated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                    }
                )
                log(f"{email} 已标记为已封号，跳过后续重试", "yellow")
            if not record and last_error:
                if not deactivated:
                    log(f"{email} 批量重登录最终失败: {last_error[:240]}", "red")
            if not record and callable(task_event):
                task_event(
                    index,
                    "failed",
                    email=email,
                    error=last_error or "protocol_relogin_failed",
                    step=(
                        f"代理重试用尽：{last_error[:160]}"
                        if is_proxy_transport_error(last_error)
                        else (last_error[:180] or "协议重登录失败")
                    ),
                )

    await asyncio.gather(
        *(run_task(index, account, provider_type) for index, (account, provider_type) in enumerate(candidates, 1))
    )
    print(
        "  GPT 协议批量重登录完成 "
        f"selected={results['selected']} attempted={results['attempted']} "
        f"succeeded={results['succeeded']} failed={results['failed']} "
        f"deactivated={skipped['account_deactivated']} credentials_missing={skipped['credentials_missing']}"
    )
    return results
