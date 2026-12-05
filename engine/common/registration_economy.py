"""Bound optional registration overhead without changing authentication steps."""
from __future__ import annotations

import re
from typing import Any


def economy_enabled(config: dict[str, Any] | None) -> bool:
    value = (config or {}).get("economy_mode", False)
    return value if isinstance(value, bool) else str(value).lower() not in {"false", "0", "no", "off"}


def proxy_retry_budget(config: dict[str, Any], proposed: int) -> int:
    if not economy_enabled(config):
        return max(0, int(proposed))
    try:
        budget = max(0, int(config.get("economy_proxy_retries", 2)))
    except (TypeError, ValueError):
        budget = 2
    return min(max(0, int(proposed)), budget)


def registration_session_incomplete(error: Any) -> bool:
    text = str(error or "").lower()
    return "chatgpt_session_incomplete" in text or "protocol_registration_incomplete" in text


def registration_requires_manual_review(error: Any) -> bool:
    text = str(error or "").lower()
    return (
        registration_session_incomplete(text)
        or "registration_profile_information_required" in text
        or "identity_verification_required" in text
        or "post_registration_security_pending" in text
        or "pickup_rate_limited" in text
        or "pickup_recipient_metadata_required" in text
        or any(marker in text for marker in (
            "existing_account_mfa_credentials_missing",
            "registration_existing_account_mfa_required",
            "registration_login_with_required",
            "registration_unexpected_auth_step",
            "registration_auth_step_invalid",
            "registration_auth_step_changed",
            "registration_auth_step_limit",
            "registration_email_step_repeated",
            "registration_password_step_repeated",
            "registration_profile_unexpected_step",
        ))
    )


def retryable_registration_failure(error: Any) -> bool:
    text = str(error or "").lower()
    from proxy_util import is_proxy_transport_error
    return bool(is_proxy_transport_error(text) or re.search(
        r"(?:http[_\s:]?|status[=\s:]+)(?:408|425|429|500|502|503|504)\b|"
        r"timeout|timed out|temporar(?:y|ily)|connection reset|connection refused|"
        r"network.*(?:failed|error)|email_otp_timeout|no_fresh.*(?:code|otp)", text,
    ))
