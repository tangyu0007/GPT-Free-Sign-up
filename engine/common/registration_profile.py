"""Validate explicitly confirmed profile details and labelled local test data."""
from __future__ import annotations

from datetime import date
import re
import unicodedata
from typing import Any


PROFILE_REQUIRED_MESSAGE = "请填写并确认实际使用者的真实姓名和出生日期"
PROFILE_INVALID_MESSAGE = "注册资料无效，请检查真实姓名和出生日期"
TEST_PROFILE_REQUIRED_MESSAGE = "请先确认这些资料是虚构测试数据"
TEST_PROFILE_INVALID_MESSAGE = "测试资料无效，请检查姓名和出生日期"


def normalize_registration_profile(value: Any) -> dict[str, Any]:
    """Return a minimal profile without reflecting private input in errors."""
    if not isinstance(value, dict):
        raise ValueError(PROFILE_REQUIRED_MESSAGE)
    generated_test = value.get("source") == "generated_test"
    if generated_test:
        if value.get("test_confirmed") is not True:
            raise ValueError(TEST_PROFILE_REQUIRED_MESSAGE)
        invalid_message = TEST_PROFILE_INVALID_MESSAGE
    else:
        if value.get("source") not in (None, "", "user_confirmed") or value.get("confirmed") is not True:
            raise ValueError(PROFILE_REQUIRED_MESSAGE)
        invalid_message = PROFILE_INVALID_MESSAGE
    name = value.get("name")
    birthdate = value.get("birthdate")
    if not isinstance(name, str) or not isinstance(birthdate, str):
        raise ValueError(invalid_message)
    if any(unicodedata.category(character).startswith("C") for character in name):
        raise ValueError(invalid_message)
    name = name.strip()
    if not name or len(name) > 100 or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", birthdate):
        raise ValueError(invalid_message)
    try:
        birthday = date.fromisoformat(birthdate)
    except ValueError:
        raise ValueError(invalid_message) from None
    today = date.today()
    if birthday > today:
        raise ValueError(invalid_message)
    if generated_test:
        age = today.year - birthday.year - ((today.month, today.day) < (birthday.month, birthday.day))
        if not 18 <= age <= 60:
            raise ValueError(TEST_PROFILE_INVALID_MESSAGE)
        return {
            "name": name, "birthdate": birthday.isoformat(), "source": "generated_test",
            "test_confirmed": True, "confirmed": False,
        }
    return {"name": name, "birthdate": birthday.isoformat(), "confirmed": True}


def has_registration_profile(record: dict[str, Any]) -> bool:
    try:
        normalize_registration_profile(record.get("registration_profile"))
        return True
    except ValueError:
        return False


def registration_profile_required(record: dict[str, Any]) -> bool:
    return record.get("registration_profile_required") is True or any(
        "registration_profile_information_required" in str(record.get(field) or "")
        for field in ("security_completion_error", "health_error", "last_reauth_error")
    )
