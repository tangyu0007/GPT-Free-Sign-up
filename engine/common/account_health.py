# -*- coding: utf-8 -*-
"""ChatGPT web account token refresh and remote health checks."""

from __future__ import annotations

import base64
import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable
from zoneinfo import ZoneInfo

from curl_cffi import requests

from common.account_store import (
    ACCOUNTS_FILE,
    REGISTRATION_COMPLETION_HINT,
    account_delete_key,
    is_registration_incomplete,
    load_accounts,
    upsert_account_record,
    upsert_account_records,
)
from common.network_audit_adapter import instrument_network_session
from proxy_util import (
    is_proxy_transport_error,
    normalize_proxy_url,
    resolve_proxy_pool,
    rotate_proxy_candidates,
)

AUTH_TOKEN_URL = "https://auth.openai.com/oauth/token"
OAUTH_CLIENT_ID = "app_2SKx67EdpoN0G6j64rFvigXD"
CHATGPT_BASE = "https://chatgpt.com"
DEFAULT_REFRESH_SKEW_SECONDS = 5 * 60
_SUPPORTED_BROWSER_PROFILES = frozenset(
    {
        "chrome131", "chrome136", "chrome142", "chrome145", "chrome146",
        "firefox133", "firefox135", "firefox144", "firefox147",
    }
)
_DEFAULT_FIREFOX_PROFILE = "firefox147"
_DEFAULT_JAPAN_LOCALE = "ja-JP"
_DEFAULT_JAPAN_LANGUAGE = "ja-JP,ja;q=0.9,en-US;q=0.7,en;q=0.6"


class _HealthWorkerGate:
    """Coordinate optional caller-provided limits without imposing a default cap."""

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._active = 0

    def run(
        self,
        callback: Callable[[], dict[str, Any]],
        *,
        requested: int,
        limit_provider: Callable[[int], int],
    ) -> dict[str, Any]:
        with self._condition:
            while self._active >= max(1, int(limit_provider(requested))):
                self._condition.wait(timeout=0.25)
            self._active += 1
        try:
            return callback()
        finally:
            with self._condition:
                self._active -= 1
                self._condition.notify_all()


_HEALTH_WORKER_GATE = _HealthWorkerGate()


class InvalidAccessTokenError(RuntimeError):
    pass


class AccountDeactivatedError(RuntimeError):
    """The account API confirmed that the account is deactivated."""


class HealthEdgeBlockedError(RuntimeError):
    """The edge rejected this network path without evaluating the token."""


def _is_transient_health_probe_error(error: BaseException) -> bool:
    message = str(error or "").lower()
    return isinstance(error, HealthEdgeBlockedError) or any(
        marker in message
        for marker in (
            "health_http_429",
            "health_http_500",
            "health_http_502",
            "health_http_503",
            "health_http_504",
        )
    )


def _is_transient_tls_connect_error(error: BaseException) -> bool:
    message = str(error or "").lower()
    return "curl: (35)" in message and "tls connect error" in message


def _is_health_transport_error(error: BaseException) -> bool:
    return _is_transient_tls_connect_error(error) or is_proxy_transport_error(error)


def _normalized_proxy_candidates(values: Iterable[str] | None) -> list[str]:
    candidates: list[str] = []
    seen: set[str] = set()
    for raw in values or []:
        proxy = normalize_proxy_url(str(raw or ""))
        if proxy and proxy not in seen:
            seen.add(proxy)
            candidates.append(proxy)
    return candidates


def configured_health_proxy_candidates() -> list[str]:
    """Resolve current proxy configuration once per batch detection job."""
    try:
        from config_loader import load_config

        return resolve_proxy_pool(load_config().get("proxy") or {})
    except Exception:
        return []


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _jwt_payload(token: str) -> dict[str, Any]:
    try:
        segment = str(token).split(".")[1]
        segment += "=" * (-len(segment) % 4)
        data = json.loads(base64.urlsafe_b64decode(segment.encode("ascii")))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _needs_refresh(
    token: str,
    skew_seconds: int = DEFAULT_REFRESH_SKEW_SECONDS,
) -> bool:
    try:
        expires_at = int(_jwt_payload(token).get("exp") or 0)
        return expires_at > 0 and expires_at <= int(time.time()) + max(
            int(skew_seconds), 0
        )
    except (TypeError, ValueError):
        return False


def _token_expired(token: str) -> bool:
    try:
        expires_at = int(_jwt_payload(token).get("exp") or 0)
        return expires_at > 0 and expires_at <= int(time.time())
    except (TypeError, ValueError):
        return False


def _session(proxy: str = "", *, impersonate: str = _DEFAULT_FIREFOX_PROFILE):
    kwargs: dict[str, Any] = {"impersonate": impersonate, "verify": False}
    normalized = normalize_proxy_url(proxy)
    if normalized:
        kwargs["proxies"] = {"http": normalized, "https": normalized}
    return instrument_network_session(
        requests.Session(**kwargs),
        "account_health",
        "proxy" if normalized else "direct",
    )


def _chrome_user_agent(major: str) -> str:
    return (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{major}.0.0.0 Safari/537.36"
    )


def _firefox_user_agent(major: str) -> str:
    return (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        f"rv:{major}.0 Gecko/20100101 Firefox/{major}.0"
    )


def _request_identity(record: dict[str, Any]) -> dict[str, str]:
    """Build one coherent identity for health and OAuth refresh requests."""
    fingerprint = record.get("fingerprint")
    fingerprint = fingerprint if isinstance(fingerprint, dict) else {}

    def stored_text(*keys: str) -> str:
        # The full registration fingerprint is the authoritative identity.
        # Flat fields remain a compatibility fallback for older account rows.
        for source in (fingerprint, record):
            for key in keys:
                value = source.get(key)
                if value is not None and str(value).strip():
                    return str(value).strip()
        return ""

    browser_type = str(record.get("browser_type") or "").strip().lower()
    impersonate = stored_text("tls_impersonate", "impersonate").lower()
    if not impersonate:
        for prefix in ("curl_cffi/", "sentinel-rs/wreq/"):
            if browser_type.startswith(prefix):
                impersonate = browser_type.removeprefix(prefix)
                break
    stored_user_agent = stored_text("user_agent")
    profile_supported = impersonate in _SUPPORTED_BROWSER_PROFILES
    if not profile_supported:
        family = "firefox" if "Firefox/" in stored_user_agent else "chrome" if "Chrome/" in stored_user_agent else ""
        marker = "Firefox/" if family == "firefox" else "Chrome/"
        if family and marker in stored_user_agent:
            ua_major = stored_user_agent.split(marker, 1)[1].split(".", 1)[0]
            candidate = f"{family}{ua_major}"
            if candidate in _SUPPORTED_BROWSER_PROFILES:
                impersonate = candidate
                profile_supported = True
    if not profile_supported:
        impersonate = _DEFAULT_FIREFOX_PROFILE
    major = (
        impersonate.removeprefix("chrome").removeprefix("firefox")
        or "147"
    )
    default_user_agent = (
        _chrome_user_agent(major)
        if impersonate.startswith("chrome")
        else _firefox_user_agent(major)
    )
    user_agent = stored_user_agent
    expected_marker = "Chrome/" if impersonate.startswith("chrome") else "Firefox/"
    expected_version = f"{expected_marker}{major}"
    if not user_agent or not profile_supported or expected_version not in user_agent:
        user_agent = default_user_agent
    locale = stored_text("locale")
    accept_language = stored_text("accept_language")
    if not locale:
        locale = (accept_language.split(",", 1)[0] if accept_language else _DEFAULT_JAPAN_LOCALE)
    if not accept_language:
        accept_language = (
            _DEFAULT_JAPAN_LANGUAGE
            if locale == _DEFAULT_JAPAN_LOCALE
            else f"{locale},{locale.split('-', 1)[0]};q=0.9"
        )
    device_id = stored_text("device_id")
    if not device_id:
        stable_key = str(record.get("email") or record.get("account_id") or "anonymous").strip().lower()
        device_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"gpt-register-fp:{stable_key}"))
    sec_ch_ua = stored_text("sec_ch_ua") if impersonate.startswith("chrome") else ""
    if not sec_ch_ua and impersonate.startswith("chrome"):
        sec_ch_ua = (
            f'"Chromium";v="{major}", "Google Chrome";v="{major}", '
            '"Not_A Brand";v="99"'
        )
    platform_version = stored_text("platform_version") or "10.0.0"
    timezone_name = stored_text("timezone")
    if not timezone_name:
        timezone_name = "Asia/Tokyo" if locale == _DEFAULT_JAPAN_LOCALE else "UTC"
    timezone_offset_value = stored_text("timezone_offset_min")
    try:
        timezone_offset = int(timezone_offset_value)
    except (TypeError, ValueError):
        try:
            utc_offset = datetime.now(ZoneInfo(timezone_name)).utcoffset()
        except Exception:
            utc_offset = None
        timezone_offset = (
            -int(utc_offset.total_seconds() / 60) if utc_offset is not None else 0
        )
    return {
        "impersonate": impersonate,
        "major": major,
        "user_agent": user_agent,
        "sec_ch_ua": sec_ch_ua,
        "platform_version": platform_version,
        "accept_language": accept_language,
        "locale": locale,
        "timezone": timezone_name,
        "timezone_offset_min": str(timezone_offset),
        "device_id": device_id,
    }


def _identity_headers(identity: dict[str, str]) -> dict[str, str]:
    headers = {
        "User-Agent": identity["user_agent"],
        "Accept-Language": identity["accept_language"],
        "OAI-Device-Id": identity["device_id"],
    }
    if identity["sec_ch_ua"]:
        headers.update(
            {
                "Sec-CH-UA": identity["sec_ch_ua"],
                "Sec-CH-UA-Mobile": "?0",
                "Sec-CH-UA-Platform": '"Windows"',
                "Sec-CH-UA-Platform-Version": f'"{identity["platform_version"]}"',
            }
        )
    return headers


def refresh_oauth_tokens(
    record: dict[str, Any], *, force: bool = False, timeout: float = 60.0,
) -> dict[str, Any]:
    access_token = str(record.get("access_token") or "").strip()
    refresh_token = str(record.get("refresh_token") or "").strip()
    if not refresh_token or (access_token and not force and not _needs_refresh(access_token)):
        return dict(record)

    identity = _request_identity(record)
    session = _session(
        str(record.get("proxy") or ""), impersonate=identity["impersonate"]
    )
    try:
        headers = _identity_headers(identity)
        headers.update(
            {
                "Accept": "application/json",
                "Content-Type": "application/x-www-form-urlencoded",
            }
        )
        response = session.post(
            AUTH_TOKEN_URL,
            headers=headers,
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": OAUTH_CLIENT_ID,
            },
            timeout=max(1.0, min(60.0, float(timeout))),
        )
        try:
            data = response.json()
        except Exception:
            data = {}
        if response.status_code != 200 or not isinstance(data, dict) or not data.get("access_token"):
            detail = str(
                (data or {}).get("error_description")
                or (data or {}).get("error")
                or (data or {}).get("message")
                or response.text[:300]
            )
            error = f"oauth_refresh_http_{response.status_code}: {detail}"
            if response.status_code == 401:
                raise InvalidAccessTokenError(error)
            raise RuntimeError(error)
        return {
            **record,
            "access_token": str(data.get("access_token") or access_token).strip(),
            "refresh_token": str(data.get("refresh_token") or refresh_token).strip(),
            "id_token": str(data.get("id_token") or record.get("id_token") or "").strip(),
            "last_token_refresh_at": _now(),
            "last_token_refresh_error": "",
        }
    finally:
        session.close()


def refresh_chatgpt_session_tokens(
    record: dict[str, Any], *, force: bool = False, timeout: float = 30.0,
) -> dict[str, Any]:
    access_token = str(record.get("access_token") or "").strip()
    session_token = str(record.get("session_token") or "").strip()
    if not session_token or (
        access_token and not force and not _needs_refresh(access_token)
    ):
        return dict(record)

    identity = _request_identity(record)
    session = _session(
        str(record.get("proxy") or ""), impersonate=identity["impersonate"]
    )
    try:
        session.cookies.set(
            "__Secure-next-auth.session-token",
            session_token,
            domain=".chatgpt.com",
            path="/",
        )
        headers = _identity_headers(identity)
        headers.update(
            {
                "Accept": "application/json",
                "Referer": CHATGPT_BASE + "/",
                "Cache-Control": "no-cache",
            }
        )
        response = session.get(
            f"{CHATGPT_BASE}/api/auth/session?update={int(time.time() * 1000)}",
            headers=headers,
            timeout=max(1.0, min(30.0, float(timeout))),
        )
        try:
            data = response.json()
        except Exception:
            data = {}
        fresh_access = str((data or {}).get("accessToken") or "").strip()
        if response.status_code != 200 or not fresh_access:
            detail = str(
                (data or {}).get("error")
                or (data or {}).get("message")
                or response.text[:300]
                or "session ended"
            )
            raise InvalidAccessTokenError(
                f"nextauth_session_http_{response.status_code}: {detail}"
            )
        auth = _jwt_payload(fresh_access).get("https://api.openai.com/auth")
        auth = auth if isinstance(auth, dict) else {}
        account = data.get("account") if isinstance(data.get("account"), dict) else {}
        account_id = str(
            account.get("id")
            or auth.get("chatgpt_account_id")
            or record.get("account_id")
            or ""
        ).strip()
        plan_type = str(
            account.get("planType")
            or account.get("plan_type")
            or auth.get("chatgpt_plan_type")
            or record.get("plan_type")
            or "free"
        ).strip()
        return {
            **record,
            "access_token": fresh_access,
            "account_id": account_id,
            "plan_type": plan_type,
            "session": data,
            "last_token_refresh_at": _now(),
            "last_token_refresh_error": "",
        }
    finally:
        session.close()


def _response_json(response, path: str) -> dict[str, Any]:
    if response.status_code == 401:
        raise InvalidAccessTokenError(f"token invalidated ({path})")
    if response.status_code != 200:
        detail = (response.text or "")[:400]
        lowered = detail.lower()
        if response.status_code == 403 and any(
            marker in lowered
            for marker in ("<html", "<!doctype", "cf-ray", "/cdn-cgi/")
        ):
            raise HealthEdgeBlockedError(f"health_edge_blocked_http_403 {path}")
        raise RuntimeError(f"health_http_{response.status_code} {path}: {detail}")
    data = response.json()
    if not isinstance(data, dict):
        raise RuntimeError(f"health_invalid_json {path}")
    return data


def probe_access_token(
    record: dict[str, Any], *, proxy: str | None = None, timeout: float = 12.0,
) -> dict[str, Any]:
    """Validate one AT with only the authoritative accounts/check request.

    Unlike a full health or plan check this does not request quota, offers, or
    start a credential login.  Callers may use the saved Session / Refresh
    Token to repair an invalid AT and then call this function again.
    """
    current = dict(record)
    token = str(current.get("access_token") or "").strip()
    if not token:
        raise InvalidAccessTokenError("missing access_token")
    if _token_expired(token):
        raise InvalidAccessTokenError("AT 已到期")

    identity = _request_identity(current)
    route = str(current.get("proxy") if proxy is None else proxy or "").strip()
    session = _session(route, impersonate=identity["impersonate"])
    path = "/backend-api/accounts/check/v4-2023-04-27"
    headers = _identity_headers(identity)
    headers.update({
        "Authorization": f"Bearer {token}",
        "Origin": CHATGPT_BASE,
        "Referer": CHATGPT_BASE + "/",
        "Accept": "application/json",
        "OAI-Session-Id": str(uuid.uuid4()),
        "OAI-Language": identity["locale"],
    })
    try:
        payload = _response_json(
            session.get(
                CHATGPT_BASE + path
                + f"?timezone_offset_min={int(identity['timezone_offset_min'])}",
                headers=headers,
                timeout=max(1.0, min(20.0, float(timeout))),
            ),
            path,
        )
    finally:
        session.close()

    rows = payload.get("accounts")
    rows = rows if isinstance(rows, dict) else {}
    info = rows.get("default")
    if not isinstance(info, dict):
        info = next((row for row in rows.values() if isinstance(row, dict)), {})
    account = info.get("account") if isinstance(info, dict) else None
    if not isinstance(account, dict) or not account:
        raise RuntimeError("AT 检测未返回账号资料")
    if account.get("is_deactivated") is True:
        raise AccountDeactivatedError(
            "account_deactivated: account has been deleted or deactivated"
        )
    expected = str(current.get("account_id") or "").strip()
    returned = str(account.get("account_id") or account.get("id") or "").strip()
    if expected and returned and expected != returned:
        raise InvalidAccessTokenError("AT 返回了其他账号")
    return account


def probe_registered_session(
    record: dict[str, Any], session: Any, *, timeout: float = 8.0
) -> dict[str, Any]:
    """Confirm a new account with one request in its registration session.

    This is intentionally narrower than a later full health job: it does not
    refresh tokens, create a second session, or fetch conversation quota.
    An inconclusive request must never turn a successfully registered account
    into a dead account.
    """
    current = dict(record)
    token = str(current.get("access_token") or "").strip()
    if not token:
        current.update(
            status="待复测", health_status="unknown",
            health_probe_error="注册会话缺少 AT，待复测"
        )
        return current
    identity = _request_identity(current)
    headers = _identity_headers(identity)
    headers.update({
        "Authorization": f"Bearer {token}",
        "Origin": CHATGPT_BASE,
        "Referer": CHATGPT_BASE + "/",
        "Accept": "application/json",
        "OAI-Session-Id": str(uuid.uuid4()),
        "OAI-Language": identity["locale"],
    })
    checked_at = _now()
    path = "/backend-api/accounts/check/v4-2023-04-27"
    try:
        response = session.get(
            CHATGPT_BASE + path
            + f"?timezone_offset_min={int(identity['timezone_offset_min'])}",
            headers=headers,
            timeout=max(1.0, min(float(timeout), 10.0)),
        )
        code = int(getattr(response, "status_code", 0) or 0)
        if code == 401:
            current.update(
                status="异常", health_status="reauth_required",
                health_error="注册后账号状态检查返回 401，需重新登录确认",
                health_probe_error="", health_checked_at=checked_at,
            )
            return current
        if code != 200:
            raise RuntimeError(f"注册后账号状态检查 HTTP {code or 'unknown'}")
        payload = response.json()
        rows = payload.get("accounts") if isinstance(payload, dict) else None
        rows = rows if isinstance(rows, dict) else {}
        info = rows.get("default")
        if not isinstance(info, dict):
            info = next((row for row in rows.values() if isinstance(row, dict)), {})
        account = info.get("account") if isinstance(info, dict) else None
        if not isinstance(account, dict) or not account:
            raise RuntimeError("注册后账号状态检查未返回账号资料")
        expected_id = str(current.get("account_id") or "").strip()
        returned_id = str(account.get("account_id") or account.get("id") or "").strip()
        if expected_id and returned_id and expected_id != returned_id:
            raise RuntimeError("注册后账号状态检查返回了其他账号")
        if account.get("is_deactivated") is True:
            current.update(
                status="已封号", health_status="invalid",
                health_error="account_deactivated: account has been deleted or deactivated",
                health_probe_error="", health_checked_at=checked_at,
                reauth_blocked_reason="account_deactivated",
                last_invalid_at=checked_at,
            )
            return current
        current.update(
            status="正常", health_status="alive", health_error="",
            health_probe_error="", health_checked_at=checked_at,
        )
        return current
    except Exception as error:  # A proxy/edge failure is an inconclusive probe.
        current.update(
            status="待复测", health_status="unknown", health_error="",
            health_probe_error=str(error)[:300], health_checked_at=checked_at,
        )
        return current


def fetch_remote_account_info(record: dict[str, Any]) -> dict[str, Any]:
    token = str(record.get("access_token") or "").strip()
    if not token:
        raise InvalidAccessTokenError("missing access_token")

    identity = _request_identity(record)
    device_id = identity["device_id"]
    session_id = str(uuid.uuid4())
    locale = identity["locale"]
    timezone_offset = int(identity["timezone_offset_min"])
    session = _session(
        str(record.get("proxy") or ""), impersonate=identity["impersonate"]
    )
    identity_headers = _identity_headers(identity)
    identity_headers.update(
        {
            "Authorization": f"Bearer {token}",
            "Origin": CHATGPT_BASE,
            "Referer": CHATGPT_BASE + "/",
            "Accept": "application/json",
            "OAI-Session-Id": session_id,
            "OAI-Language": locale,
        }
    )
    session.headers.update(identity_headers)
    init_path = "/backend-api/conversation/init"
    account_path = "/backend-api/accounts/check/v4-2023-04-27"
    try:
        # accounts/check is the authoritative account probe.  An error here
        # cannot be repaired by /me or conversation/init, so avoid spending
        # two more proxy round trips on a failed route.  /me only duplicated
        # the saved identity and could rewrite the stored email on success.
        accounts = _response_json(
            session.get(
                CHATGPT_BASE + account_path
                + f"?timezone_offset_min={timezone_offset}",
                timeout=20,
            ),
            account_path,
        )
        account_rows = accounts.get("accounts")
        account_rows = account_rows if isinstance(account_rows, dict) else {}
        default = account_rows.get("default")
        if not isinstance(default, dict):
            default = next(
                (value for value in account_rows.values() if isinstance(value, dict)),
                {},
            )
        account = default.get("account") if isinstance(default, dict) else None
        if not isinstance(account, dict) or not account:
            raise RuntimeError("health_missing_accounts")
        if bool(account.get("is_deactivated")):
            raise AccountDeactivatedError(
                "account_deactivated: account has been deleted or deactivated"
            )
        # The conversation quota is supplemental.  Its failure must not
        # invalidate a session that accounts/check just accepted.
        try:
            init = _response_json(
                session.post(
                    CHATGPT_BASE + init_path,
                    json={
                        "gizmo_id": None,
                        "requested_default_model": None,
                        "conversation_id": None,
                        "timezone_offset_min": timezone_offset,
                    },
                    timeout=20,
                ),
                init_path,
            )
        except Exception:
            init = {}
    finally:
        session.close()

    limits = init.get("limits_progress")
    limits = limits if isinstance(limits, list) else []
    image_limit = next(
        (item for item in limits if isinstance(item, dict) and item.get("feature_name") == "image_gen"),
        None,
    )
    plan = str(
        account.get("plan_type")
        or record.get("plan_type")
        or "free"
    )
    try:
        quota = int((image_limit or {}).get("remaining"))
        if quota < 0:
            quota = None
    except (TypeError, ValueError):
        quota = None
    quota_unknown = quota is None
    status = "限流" if quota == 0 else "正常"
    return {
        "email": record.get("email"),
        "user_id": record.get("user_id"),
        "account_id": account.get("account_id") or record.get("account_id"),
        "plan_type": plan,
        "type": plan,
        "quota": quota,
        "image_quota_unknown": quota_unknown,
        "limits_progress": limits,
        "default_model_slug": init.get("default_model_slug"),
        "restore_at": (image_limit or {}).get("reset_after"),
        "status": status,
        "health_status": "limited" if status == "限流" else "alive",
        "health_checked_at": _now(),
        "health_error": "",
        "device_id": device_id,
        # Kept in memory only so a combined health + offer job can reuse the
        # authoritative accounts/check response.  check_account removes this
        # field before persisting the account record.
        "_account_check_info": default,
    }


def check_account(
    record: dict[str, Any],
    *,
    persist: bool = True,
    path: Path = ACCOUNTS_FILE,
    proxy_candidates: Iterable[str] | None = None,
    include_account_check_info: bool = False,
    stop_check=None,
    renewal_context=None,
) -> dict[str, Any]:
    current = dict(record)
    current.pop("plan_type_override", None)
    stored_proxy = str(current.get("proxy") or "").strip()
    normalized_candidates = _normalized_proxy_candidates(proxy_candidates)
    configured_proxies = rotate_proxy_candidates(
        normalized_candidates,
        count=3,
        advance=1,
    ) if normalized_candidates else []
    if proxy_candidates is None and not configured_proxies:
        configured_proxies = rotate_proxy_candidates(
            configured_health_proxy_candidates(), count=3, advance=1,
        )
    if configured_proxies:
        probe_proxies = configured_proxies
        probe_proxy_mode = "current_registration_pool"
        max_attempts = min(3, len(probe_proxies))
    else:
        stored_candidates = rotate_proxy_candidates([stored_proxy], count=2, advance=1) if stored_proxy else []
        probe_proxies = stored_candidates or ["", ""]
        probe_proxy_mode = "account_proxy" if stored_proxy else "direct"
        max_attempts = min(2, len(probe_proxies))
    probe_proxy = probe_proxies[0]
    last_transport_error: BaseException | None = None
    account_check_info: dict[str, Any] = {}
    account_check_proxy = ""

    def apply_refreshed(refreshed: dict[str, Any]) -> None:
        # The saved registration proxy is historical metadata. Network calls
        # use the current pool without replacing that field in the account.
        refreshed = dict(refreshed)
        refreshed.pop("proxy", None)
        current.update(refreshed)

    def mark_invalid_transition() -> None:
        if str(current.get("health_status") or "").strip().lower() != "invalid":
            current["last_invalid_at"] = _now()

    blocked_reason = str(current.get("reauth_blocked_reason") or "").strip().lower()
    if (
        blocked_reason == "account_deactivated"
        or "account_deactivated" in str(current.get("health_error") or "").lower()
        or str(current.get("status") or "") == "已封号"
    ):
        mark_invalid_transition()
        current.update(
            status="已封号",
            health_status="invalid",
            health_checked_at=_now(),
            health_error="account_deactivated: account has been deleted or deactivated",
            updated_at=_now(),
        )
        if persist:
            upsert_account_record(current, path)
        return current
    if is_registration_incomplete(current):
        # A password checkpoint is not a registered session. Do not send an
        # empty token to the health API or label a signup checkpoint invalid.
        current.update(
            status="注册未完成/待验证",
            health_status="registration_incomplete",
            health_error="",
            health_probe_error="",
            health_check_hint=REGISTRATION_COMPLETION_HINT,
            last_invalid_at="",
            updated_at=_now(),
        )
        if persist:
            upsert_account_record(current, path)
        return current
    try:
        for attempt in range(max_attempts):
            probe_proxy = probe_proxies[attempt]
            try:
                try:
                    # Probe a usable AT directly.  A token that is already
                    # expired locally cannot pass accounts/check, so skip that
                    # request and enter the renewal path immediately.
                    token = str(current.get("access_token") or "").strip()
                    if token and _token_expired(token):
                        raise InvalidAccessTokenError("AT 已到期")
                    remote = fetch_remote_account_info({**current, "proxy": probe_proxy})
                except InvalidAccessTokenError as initial_error:
                    # A revoked AT is not proof that the account is dead.  Try
                    # the saved session and OAuth refresh token before the
                    # password/TOTP login.  The login reads mail only if the
                    # official auth flow explicitly requires an email OTP.
                    from common.account_plan_jobs import account_renewal_attempts

                    last_error: BaseException = initial_error
                    attempted: list[str] = []
                    remote = None
                    for label, renew in account_renewal_attempts(
                        current,
                        probe_proxy,
                        stop_check=stop_check,
                        renewal_context=renewal_context,
                    ):
                        if callable(stop_check) and stop_check():
                            raise RuntimeError("账号测活已停止")
                        attempted.append(label)
                        try:
                            apply_refreshed(dict(renew()))
                            remote = fetch_remote_account_info(
                                {**current, "proxy": probe_proxy}
                            )
                            break
                        except Exception as error:  # noqa: BLE001
                            last_error = error
                    if remote is None:
                        methods = "、".join(attempted) if attempted else "无可用续期凭据"
                        raise InvalidAccessTokenError(
                            "AT 已失效；已尝试"
                            f"{methods}，仍未取得有效登录会话：{str(last_error)[:180]}"
                        ) from last_error
                account_check_info = remote.pop("_account_check_info", {})
                account_check_proxy = probe_proxy
                remote["health_probe_proxy_mode"] = probe_proxy_mode
                remote["health_probe_error"] = ""
                current.update(remote)
                break
            except Exception as exc:
                if _is_health_transport_error(exc):
                    last_transport_error = exc
                    if attempt + 1 < max_attempts:
                        time.sleep(0.25)
                        continue
                    raise
                if attempt == 0 and _is_transient_health_probe_error(exc):
                    if not configured_proxies:
                        try:
                            from common.trial_proxy_pool import selected_trial_proxies

                            country, proxies = selected_trial_proxies(
                                limit=2,
                                exclude={stored_proxy} if stored_proxy else set(),
                            )
                        except Exception:
                            country, proxies = "", []
                        if proxies:
                            probe_proxies[attempt + 1] = proxies[0]
                            probe_proxy_mode = f"{country or 'fallback'}_pool"
                    delay_seed = sum(
                        str(current.get("email") or "").encode("utf-8")
                    ) % 700
                    time.sleep(0.35 + delay_seed / 1000)
                    continue
                raise
    except AccountDeactivatedError as exc:
        mark_invalid_transition()
        current.update(
            status="已封号",
            health_status="invalid",
            health_checked_at=_now(),
            health_error=str(exc)[:400],
            reauth_blocked_reason="account_deactivated",
        )
    except InvalidAccessTokenError as exc:
        state = (
            "reauth_required"
            if _token_expired(str(current.get("access_token") or ""))
            else "invalid"
        )
        if state == "invalid":
            mark_invalid_transition()
        current.update(
            status="异常",
            health_status=state,
            health_checked_at=_now(),
            health_error=str(exc)[:400],
        )
    except Exception as exc:
        if last_transport_error is not None and _is_health_transport_error(exc):
            previous = str(record.get("health_status") or "").strip().lower()
            preserved = previous if previous in {"alive", "limited"} else "unknown"
            current.update(
                status=(record.get("status") if preserved != "unknown" else "待复测"),
                health_status=preserved,
                health_checked_at=_now(),
                health_error="",
                health_probe_error=str(exc)[:400],
                health_probe_proxy_mode=probe_proxy_mode,
            )
        else:
            current.update(
                status="异常",
                health_status="error",
                health_checked_at=_now(),
                health_error=str(exc)[:400],
            )
    current["updated_at"] = _now()
    if persist:
        upsert_account_record(current, path)
    if include_account_check_info and account_check_info:
        current["_account_check_info"] = account_check_info
        current["_account_check_proxy"] = account_check_proxy
    return current


def check_accounts(
    records: Iterable[dict[str, Any]] | None = None,
    *,
    keys: Iterable[str] | None = None,
    workers: int = 1,
    path: Path = ACCOUNTS_FILE,
    progress_callback=None,
    item_callback=None,
    worker_limit: Callable[[int], int] | None = None,
    proxy_candidates: Iterable[str] | None = None,
) -> dict[str, Any]:
    items = list(records if records is not None else load_accounts(path))
    wanted = {str(key or "").strip() for key in (keys or []) if str(key or "").strip()}
    if wanted:
        items = [item for item in items if account_delete_key(item) in wanted]
    results: list[dict[str, Any]] = []
    pending: list[dict[str, Any]] = []
    batch_size = max(1, min(int(workers or 1), 10, len(items) or 1))

    def persist_pending() -> None:
        if not pending:
            return
        batch = list(pending)
        pending.clear()
        stored = upsert_account_records(batch, path)
        by_key = {account_delete_key(item): item for item in stored}
        by_account_id = {
            str(item.get("account_id") or "").strip().lower(): item
            for item in stored
            if str(item.get("account_id") or "").strip()
        }
        by_email = {
            str(item.get("email") or "").strip().lower(): item
            for item in stored
            if str(item.get("email") or "").strip()
        }
        for checked in batch:
            persisted = by_key.get(account_delete_key(checked))
            if persisted is None:
                account_id = str(checked.get("account_id") or "").strip().lower()
                email = str(checked.get("email") or "").strip().lower()
                persisted = by_account_id.get(account_id) or by_email.get(email) or checked
            results.append(persisted)
            if callable(progress_callback):
                try:
                    progress_callback(len(results), len(items), persisted)
                except Exception:
                    pass

    requested_workers = max(1, min(int(workers or 1), len(items) or 1))
    executor_workers = requested_workers
    if callable(worker_limit):
        try:
            executor_workers = max(
                1,
                min(requested_workers, int(worker_limit(requested_workers))),
            )
        except Exception:
            executor_workers = requested_workers

    def run_one(item: dict[str, Any]) -> dict[str, Any]:
        if not callable(worker_limit):
            return check_account(
                item,
                persist=False,
                path=path,
                proxy_candidates=proxy_candidates,
            )
        return _HEALTH_WORKER_GATE.run(
            lambda: check_account(
                item,
                persist=False,
                path=path,
                proxy_candidates=proxy_candidates,
            ),
            requested=requested_workers,
            limit_provider=worker_limit,
        )

    completed = 0
    with ThreadPoolExecutor(max_workers=executor_workers) as executor:
        futures = {
            executor.submit(run_one, item): item
            for item in items
        }
        for future in as_completed(futures):
            checked = future.result()
            pending.append(checked)
            completed += 1
            if callable(item_callback):
                try:
                    item_callback(completed, len(items), checked)
                except Exception:
                    pass
            if len(pending) >= batch_size:
                persist_pending()
    persist_pending()
    counts = dict.fromkeys(
        ("alive", "limited", "invalid", "reauth_required", "error", "unknown", "registration_incomplete"), 0
    )
    for item in results:
        state = str(item.get("health_status") or "error")
        counts[state if state in counts else "error"] += 1
    return {"checked": len(results), **counts, "items": results}
