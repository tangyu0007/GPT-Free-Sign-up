# -*- coding: utf-8 -*-
"""Lightweight Plus/free-promotion detection for stored account ATs.

This module only reads the account eligibility endpoints.  It never creates a
checkout, submits payment, or returns the token to the panel UI.
"""
from __future__ import annotations

import time
import uuid
import math
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote

from curl_cffi import CurlHttpVersion

from common.account_health import (
    CHATGPT_BASE,
    InvalidAccessTokenError,
    _identity_headers,
    _request_identity,
    _session,
    _jwt_payload,
    _token_expired,
)

ACCOUNT_CHECK_PATH = "/backend-api/accounts/check/v4-2023-04-27"
CODEX_USAGE_PATH = "/backend-api/wham/usage"
PROMO_CAMPAIGN_ID = "plus-1-month-free"
HALF_PRICE_CAMPAIGN_IDS = (
    "plus-1-month-50-pct-off",
    "plus-2-months-50-pct-off",
    "plus-3-months-50-pct-off",
)
PAID_PLAN_MARKERS = ("plus", "pro", "team", "business", "enterprise")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _usage_number(value: Any) -> float | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _usage_epoch(value: Any) -> float | None:
    number = _usage_number(value)
    if number is not None:
        if number > 1e12:
            number /= 1000
        return number if 0 < number <= 253402300799 else None
    try:
        parsed = datetime.fromisoformat(str(value or "").replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    except (TypeError, ValueError, OverflowError):
        return None


def normalize_codex_usage(
    payload: dict[str, Any] | None,
    *,
    checked_at: str = "",
    error: str = "",
    now_epoch: float | None = None,
) -> dict[str, Any]:
    """Return panel-safe 5H/7D quota fields from the official usage payload."""
    current = time.time() if now_epoch is None else float(now_epoch)
    rate = (payload or {}).get("rate_limit")
    rate = rate if isinstance(rate, dict) else {}
    windows: list[tuple[str, dict[str, Any]]] = []
    for key in ("primary_window", "secondary_window"):
        row = rate.get(key)
        if not isinstance(row, dict):
            continue
        seconds = _usage_number(
            row.get("limit_window_seconds", row.get("window_seconds")),
        )
        kind = (
            "5h" if seconds == 18_000
            else "7d" if seconds == 604_800
            else "5h" if key == "primary_window"
            else "7d"
        )
        windows.append((kind, row))

    def one(kind: str) -> tuple[float | None, str]:
        row = next((item for name, item in windows if name == kind), None)
        if not row:
            return None, ""
        remaining = _usage_number(row.get("remaining_percent"))
        used = _usage_number(row.get("used_percent"))
        if remaining is None and used is not None:
            remaining = 100 - used
        if remaining is not None:
            remaining = round(max(0.0, min(100.0, remaining)), 2)
        reset = _usage_epoch(row.get("reset_at", row.get("resets_at")))
        if reset is None:
            after = _usage_number(row.get("reset_after_seconds"))
            if after is not None and after >= 0:
                reset = current + after
        reset_at = (
            datetime.fromtimestamp(reset, timezone.utc).isoformat(
                timespec="seconds",
            ).replace("+00:00", "Z")
            if reset is not None else ""
        )
        return remaining, reset_at

    five_remaining, five_reset = one("5h")
    seven_remaining, seven_reset = one("7d")
    return {
        "codex_5h_remaining_percent": five_remaining,
        "codex_5h_reset_at": five_reset,
        "codex_7d_remaining_percent": seven_remaining,
        "codex_7d_reset_at": seven_reset,
        "codex_usage_checked_at": checked_at or _now(),
        "codex_usage_error": str(error or "")[:160],
    }


def _token(record: dict[str, Any]) -> str:
    value = str(record.get("access_token") or "").strip()
    return value[7:].strip() if value.lower().startswith("bearer ") else value


def _account_info(payload: dict[str, Any]) -> dict[str, Any]:
    accounts = payload.get("accounts")
    if not isinstance(accounts, dict):
        return {}
    default = accounts.get("default")
    if isinstance(default, dict):
        return default
    first = next(iter(accounts.values()), {})
    return first if isinstance(first, dict) else {}


def _campaign_id(value: Any) -> str:
    if isinstance(value, dict):
        if value.get("state") not in (None, "eligible"):
            return ""
        for key in ("id", "campaign_id"):
            candidate = str(value.get(key) or "").strip()
            if candidate:
                return candidate
    return str(value or "").strip() if isinstance(value, str) else ""


def _coupon_state(session: Any, headers: dict[str, str], campaign_id: str, timeout: float) -> str:
    path = (
        "/backend-api/promo_campaign/check_coupon?coupon="
        + quote(campaign_id, safe="")
        + "&is_coupon_from_query_param=true"
    )
    request_headers = dict(headers)
    request_headers["Referer"] = CHATGPT_BASE + "/?promo_campaign=" + quote(campaign_id, safe="")
    try:
        response = session.get(CHATGPT_BASE + path, headers=request_headers, timeout=timeout)
    except Exception:
        return "unknown"
    if int(getattr(response, "status_code", 0) or 0) == 401:
        raise InvalidAccessTokenError("token_invalidated: coupon HTTP 401")
    if int(getattr(response, "status_code", 0) or 0) != 200:
        return "unknown"
    try:
        payload = response.json()
    except Exception:
        return "unknown"
    state = str(payload.get("state") or "unknown").strip().lower() if isinstance(payload, dict) else "unknown"
    return "not_eligible" if state == "offline" else state if state in {"eligible", "not_eligible", "redeemed", "expired"} else "unknown"


def _request_context(record: dict[str, Any], proxy: str) -> tuple[dict[str, str], dict[str, str], str]:
    token = _token(record)
    if not token:
        # A saved password + 2FA can recover a missing AT.  Batch offer and
        # plan checks catch this same exception for revoked ATs and use the
        # account's existing fingerprint to log in again.
        raise InvalidAccessTokenError("missing access_token")
    if _token_expired(token):
        raise InvalidAccessTokenError("AT 已到期")
    identity = _request_identity(record)
    route = str(proxy or record.get("proxy") or "").strip()
    request_id = str(uuid.uuid4())
    headers = _identity_headers(identity)
    headers.update({
        "Authorization": f"Bearer {token}", "Accept": "application/json",
        "Origin": CHATGPT_BASE, "Referer": CHATGPT_BASE + "/",
        "Cache-Control": "no-cache", "OAI-Session-Id": request_id,
        "OAI-Language": identity["locale"],
    })
    if record.get("account_id"):
        headers["ChatGPT-Account-ID"] = str(record["account_id"])
    return identity, headers, route


def _subscription_state(
    record: dict[str, Any],
    *,
    proxy: str = "",
    timeout: float = 15.0,
    session: Any | None = None,
) -> dict[str, Any]:
    """Read the subscription endpoint used by the reference account tool."""
    token = _token(record)
    auth = _jwt_payload(token).get("https://api.openai.com/auth")
    auth = auth if isinstance(auth, dict) else {}
    saved_session = record.get("session")
    saved_session = saved_session if isinstance(saved_session, dict) else {}
    saved_account = saved_session.get("account")
    saved_account = saved_account if isinstance(saved_account, dict) else {}
    # A stored workspace/POID is not interchangeable with the personal
    # chatgpt_account_id expected by /subscriptions.
    account_id = str(
        auth.get("chatgpt_account_id")
        or record.get("chatgpt_account_id")
        or saved_account.get("id")
        or ""
    ).strip()
    if not token or not account_id:
        return {}

    identity, _headers, route = _request_context(record, proxy)
    owns_session = session is None
    if owns_session:
        session = _session(route, impersonate=identity["impersonate"])
    try:
        response = session.get(
            CHATGPT_BASE + "/backend-api/subscriptions",
            params={"account_id": account_id},
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "ChatGPT-Account-ID": account_id,
                "OpenAI-Beta": "codex-1",
                "Originator": "Codex Desktop",
                "User-Agent": identity["user_agent"],
            },
            timeout=max(3.0, float(timeout)),
            http_version=CurlHttpVersion.V1_1,
        )
        if int(getattr(response, "status_code", 0) or 0) != 200:
            return {}
        payload = response.json()
    except Exception:
        return {}
    finally:
        if owns_session:
            session.close()
    if not isinstance(payload, dict):
        return {}

    nodes: list[dict[str, Any]] = []

    def walk(value: Any, depth: int = 0) -> None:
        if depth > 4:
            return
        if isinstance(value, dict):
            nodes.append(value)
            for child in value.values():
                walk(child, depth + 1)
        elif isinstance(value, list):
            for child in value[:50]:
                walk(child, depth + 1)

    walk(payload)

    def first(*aliases: str) -> Any:
        wanted = set(aliases)
        for node in nodes:
            for key, value in node.items():
                normalized = str(key or "").strip().lower().replace("-", "_")
                if normalized in wanted and value not in (None, "", [], {}):
                    return value
        return None

    raw_plan = str(
        first("plan_type", "plantype", "plan", "plan_name", "product_name") or ""
    ).strip().lower()
    normalized_plan = next(
        (marker for marker in PAID_PLAN_MARKERS if marker in raw_plan),
        raw_plan,
    )
    active_value = first("is_active", "has_active_subscription", "active")
    active = active_value is True or str(active_value).strip().lower() in {
        "1", "true", "active",
    }
    active_until = first(
        "active_until", "subscription_active_until", "current_period_end",
    )
    if not active and active_until not in (None, ""):
        try:
            parsed = datetime.fromisoformat(str(active_until).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            active = parsed.astimezone(timezone.utc) > datetime.now(timezone.utc)
        except (TypeError, ValueError):
            pass
    if normalized_plan in PAID_PLAN_MARKERS and active_value is not False:
        active = True
    return {
        "plan_type": normalized_plan,
        "has_active_subscription": active,
        "active_until": active_until,
        "source": "backend-api/subscriptions",
    }


def check_trial_eligibility_from_account_info(
    record: dict[str, Any],
    info: dict[str, Any],
    *,
    proxy: str = "",
    timeout: float = 15.0,
    started: float | None = None,
    probe_coupons: bool = True,
    session: Any | None = None,
) -> dict[str, Any]:
    """Classify an already fetched accounts/check row without fetching it again."""
    started = time.monotonic() if started is None else started
    identity, headers, route = _request_context(record, proxy)
    if not isinstance(info, dict) or not info:
        raise RuntimeError("account_check_missing_accounts")
    account = info.get("account") if isinstance(info.get("account"), dict) else {}
    entitlement = info.get("entitlement") if isinstance(info.get("entitlement"), dict) else {}
    campaigns = info.get("eligible_promo_campaigns") if isinstance(info.get("eligible_promo_campaigns"), dict) else {}
    campaign_ids = {name: _campaign_id(value) for name, value in campaigns.items()}
    eligible_campaign_ids = {value for value in campaign_ids.values() if value}
    active = bool(entitlement.get("has_active_subscription"))
    # Both spellings have appeared in the official account payload.  The
    # saved NextAuth session is a useful compatibility source for older rows,
    # while an active entitlement remains authoritative even when the plan
    # label is temporarily absent.
    saved_session = record.get("session")
    saved_session = saved_session if isinstance(saved_session, dict) else {}
    saved_account = saved_session.get("account")
    saved_account = saved_account if isinstance(saved_account, dict) else {}
    plan = str(
        account.get("plan_type")
        or account.get("planType")
        or saved_account.get("planType")
        or saved_account.get("plan_type")
        or record.get("plan_type")
        or "free"
    ).strip().lower()
    deactivated = bool(account.get("is_deactivated"))
    zero_state = "not_applicable" if deactivated or plan == "plus" or active else "unknown"
    half_state = zero_state
    half_campaign = ""
    coupon_errors = []
    if probe_coupons and not deactivated and plan != "plus" and not active:
        if PROMO_CAMPAIGN_ID in eligible_campaign_ids:
            zero_state = "eligible"
            half_state = "not_eligible"
        elif eligible_campaign_ids:
            # accounts/check is the authoritative list of promotions currently
            # available to this account.  A Go-only or another unrelated offer
            # means there is no supported Plus zero/half-price promotion; do
            # not leave the row stuck as an apparently untested account.
            zero_state = "not_eligible"
            half_campaign = next(
                (campaign for campaign in HALF_PRICE_CAMPAIGN_IDS if campaign in eligible_campaign_ids),
                "",
            )
            half_state = "eligible" if half_campaign else "not_eligible"
        else:
            owns_session = session is None
            coupon_session = session if session is not None else _session(
                route, impersonate=identity["impersonate"],
            )
            try:
                zero_state = _coupon_state(coupon_session, headers, PROMO_CAMPAIGN_ID, timeout)
                if zero_state == "eligible":
                    # Zero price is the strongest offer shown in the panel;
                    # three half-price requests cannot change that result.
                    half_state = "not_eligible"
                else:
                    states = []
                    for campaign in HALF_PRICE_CAMPAIGN_IDS:
                        state = _coupon_state(coupon_session, headers, campaign, timeout)
                        states.append(state)
                        if state == "eligible":
                            half_campaign = campaign
                            break
                    half_state = "eligible" if half_campaign else ("not_eligible" if states and len(states) == len(HALF_PRICE_CAMPAIGN_IDS) and all(value in {"not_eligible", "redeemed", "expired"} for value in states) else "unknown")
            finally:
                if owns_session:
                    coupon_session.close()
    zero = zero_state == "eligible"
    half = half_state == "eligible"
    if deactivated:
        status, label, eligibility_status, reason = "banned", "账号已停用", "invalid", "account_deactivated"
    elif plan == "plus" or active:
        status, label, eligibility_status, reason = "plus_active", "Plus 生效中", "active", "active_subscription"
    elif zero:
        status, label, eligibility_status, reason = "plus_eligible", "零元优惠", "eligible", "zero_coupon_eligible"
    elif half:
        status, label, eligibility_status, reason = "discount", "半价优惠", "discount", "half_price_coupon_eligible"
    elif zero_state in {"not_eligible", "redeemed", "expired"} and half_state == "not_eligible":
        status, label, eligibility_status, reason = "free", "无零元/半价优惠", "ineligible", "coupon_not_eligible"
    else:
        status, label, eligibility_status, reason = "unknown", "优惠检测待复测", "unknown", "coupon_probe_incomplete"
    return {
        "status": status, "label": label, "eligibility_status": eligibility_status,
        "reason": reason, "promo_campaign_id": PROMO_CAMPAIGN_ID if zero else half_campaign,
        "plan_type": plan,
        "has_active_subscription": active,
        "is_deactivated": deactivated,
        "has_promotion": bool(zero or half), "promotion_count": int(zero) + int(half),
        "zero_eligible": zero if zero_state != "unknown" else None,
        "zero_state": zero_state, "half_price_eligible": half if half_state != "unknown" else None,
        "half_price_state": half_state, "half_price_campaign": half_campaign,
        "checked_at": _now(), "elapsed_seconds": round(time.monotonic() - started, 1),
        "proxy_mode": "proxy" if route else "direct", "campaign_ids": campaign_ids,
        "coupon_errors": coupon_errors,
    }


def check_trial_eligibility(
    record: dict[str, Any],
    *,
    proxy: str = "",
    timeout: float = 15.0,
    probe_coupons: bool = True,
) -> dict[str, Any]:
    identity, headers, route = _request_context(record, proxy)
    session = _session(route, impersonate=identity["impersonate"])
    # Use the same resolved identity as the request headers.  The canonical
    # offset may live inside the persisted full fingerprint on newer rows.
    offset = int(identity.get("timezone_offset_min") or 0)
    started = time.monotonic()
    try:
        response = session.get(
            CHATGPT_BASE + ACCOUNT_CHECK_PATH + f"?timezone_offset_min={offset}",
            headers=headers, timeout=max(3.0, float(timeout)),
        )
        status_code = int(getattr(response, "status_code", 0) or 0)
        if status_code == 401:
            raise InvalidAccessTokenError("token_invalidated: accounts/check HTTP 401")
        if status_code != 200:
            raise RuntimeError(f"account_check_http_{status_code}")
        payload = response.json()
        result = _classify_account_check_result(
            record,
            payload,
            route=route,
            timeout=timeout,
            started=started,
            probe_coupons=probe_coupons,
            session=session,
        )
        # The subscription fallback may confirm PLUS even when accounts/check
        # briefly reports FREE.  Decide on quota lookup after final plan
        # classification so those accounts also receive 5H/7D values.
        final_plan = str(result.get("plan_type") or "").strip().lower()
        should_read_usage = not probe_coupons and (
            result.get("has_active_subscription") is True
            or any(marker in final_plan for marker in PAID_PLAN_MARKERS)
        )
        if should_read_usage:
            usage_checked_at = _now()
            usage_payload: dict[str, Any] = {}
            usage_error = ""
            usage_headers = dict(headers)
            preliminary_info = _account_info(payload if isinstance(payload, dict) else {})
            preliminary_account = (
                preliminary_info.get("account")
                if isinstance(preliminary_info.get("account"), dict)
                else {}
            )
            actual_account_id = str(
                preliminary_account.get("id")
                or preliminary_account.get("account_id")
                or record.get("account_id")
                or ""
            ).strip()
            if actual_account_id:
                usage_headers["ChatGPT-Account-ID"] = actual_account_id
            try:
                usage_response = session.get(
                    CHATGPT_BASE + CODEX_USAGE_PATH,
                    headers=usage_headers,
                    timeout=max(3.0, float(timeout)),
                )
                usage_status = int(getattr(usage_response, "status_code", 0) or 0)
                if usage_status == 200:
                    parsed_usage = usage_response.json()
                    if isinstance(parsed_usage, dict):
                        usage_payload = parsed_usage
                    else:
                        usage_error = "额度接口返回格式未识别"
                else:
                    usage_error = f"额度接口 HTTP {usage_status or '未知'}"
            except Exception:
                usage_error = "额度接口暂不可用"
            result.update(normalize_codex_usage(
                usage_payload,
                checked_at=usage_checked_at,
                error=usage_error,
            ))
        result["elapsed_seconds"] = round(time.monotonic() - started, 1)
        return result
    finally:
        session.close()


def _classify_account_check_result(
    record: dict[str, Any],
    payload: Any,
    *,
    route: str,
    timeout: float,
    started: float,
    probe_coupons: bool,
    session: Any,
) -> dict[str, Any]:
    info = _account_info(payload if isinstance(payload, dict) else {})
    # A plan-only check does not need a second subscription request when the
    # authoritative accounts/check response already confirms a paid plan.
    # This saves one full proxy round trip for the common PLUS case.  Offer
    # detection keeps the conservative subscription fallback unchanged.
    account_node = info.get("account") if isinstance(info.get("account"), dict) else {}
    entitlement_node = info.get("entitlement") if isinstance(info.get("entitlement"), dict) else {}
    known_plan = str(
        account_node.get("plan_type") or account_node.get("planType") or ""
    ).strip().lower()
    accounts_check_confirms_paid = (
        bool(entitlement_node.get("has_active_subscription"))
        or any(marker in known_plan for marker in PAID_PLAN_MARKERS)
    )
    subscription = (
        {}
        if not probe_coupons and accounts_check_confirms_paid
        else _subscription_state(record, proxy=route, timeout=timeout, session=session)
    )
    if subscription:
        info = dict(info)
        account = dict(info.get("account") or {})
        entitlement = dict(info.get("entitlement") or {})
        if subscription.get("plan_type"):
            account["plan_type"] = subscription["plan_type"]
        if subscription.get("has_active_subscription") is True:
            entitlement["has_active_subscription"] = True
        info["account"] = account
        info["entitlement"] = entitlement
    result = check_trial_eligibility_from_account_info(
        record,
        info,
        proxy=route,
        timeout=timeout,
        started=started,
        probe_coupons=probe_coupons,
        session=session,
    )
    if subscription:
        result["subscription_source"] = subscription.get("source") or ""
        result["subscription_active_until"] = subscription.get("active_until")
    return result


def status_fields(result: dict[str, Any]) -> dict[str, Any]:
    return {
        "trial_eligibility_status": result.get("eligibility_status") or "error",
        "trial_eligibility_result_version": 2,
        "trial_eligibility_label": result.get("label") or "检测失败",
        "trial_eligibility_checked_at": result.get("checked_at") or _now(),
        "trial_eligibility_reason": result.get("reason") or "",
        "trial_eligibility_campaign_id": result.get("promo_campaign_id") or "",
        "trial_eligibility_method": "accounts_check_v4",
        "trial_eligibility_proxy_mode": result.get("proxy_mode") or "direct",
        "trial_eligibility_has_promotion": bool(result.get("has_promotion")),
        "trial_eligibility_promotion_count": int(result.get("promotion_count") or 0),
        "trial_eligibility_error": "",
    }
