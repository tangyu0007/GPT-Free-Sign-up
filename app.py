# -*- coding: utf-8 -*-
"""注册工作室 —— 轻量 ChatGPT 注册面板。

设计原则：**不重写注册引擎**。
直接把 `最新版` 的 Python 引擎当库导入，在同一进程内调用
`register_gpt.run_register`，账号写入引擎自己的存储。

本文件只负责四件事：
  1. 任务编排（启动 / 停止 / 暂停 / 恢复）
  2. 实时日志（接管 stdout）
  3. 账号与邮箱池浏览
  4. 引擎配置文件编辑

运行：python app.py
"""

from __future__ import annotations

import asyncio
import copy
import io
import json
import os
import re
import secrets
import sys
import threading
import time
import traceback
import zlib
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, StrictBool

from network_audit import NETWORK_AUDIT
from hero_sms import (
    HERO_SMS_CANCELLATION_RECYCLER,
    HeroSmsClient,
    HeroSmsError,
    HeroSmsPrewarmPool,
    hero_sms_prewarm_delay_seconds,
    public_hero_sms_config,
    start_hero_sms_cancellation_recycler,
    stop_hero_sms_cancellation_recycler,
)
from traffic_circuit_breaker import ProxyTrafficCircuitBreaker

# --------------------------------------------------------------------------
# 路径与设置
# --------------------------------------------------------------------------

APP_ROOT = Path(__file__).resolve().parent
WEB_ROOT = APP_ROOT / "web"
SETTINGS_PATH = APP_ROOT / "settings.json"
CONFIG_PATH = APP_ROOT / "config.yaml"

# 注册引擎内置在 ./engine，本项目自包含，不依赖任何外部项目。
# REGISTER_ENGINE_ROOT 仅作为调试用的逃生口。
ENGINE_ROOT = Path(os.environ.get("REGISTER_ENGINE_ROOT", "").strip() or (APP_ROOT / "engine")).resolve()

DEFAULT_SETTINGS: dict[str, Any] = {
    "host": "127.0.0.1",
    "port": 5085,
}


def load_settings() -> dict[str, Any]:
    data = dict(DEFAULT_SETTINGS)
    if SETTINGS_PATH.is_file():
        try:
            raw = json.loads(SETTINGS_PATH.read_text(encoding="utf-8-sig"))
            if isinstance(raw, dict):
                for key in DEFAULT_SETTINGS:
                    if key in raw:
                        data[key] = raw[key]
        except (OSError, ValueError):
            pass
    return data


SETTINGS = load_settings()

# 面板自己管理的导入数据（不写进引擎的 config.yaml，避免丢注释）
DATA_DIR = APP_ROOT / "data"
MAILBOX_STORE = DATA_DIR / "mailboxes.json"
MAILBOX_CDK_STORE = DATA_DIR / "mailbox_cdk_supply.json"
MAILBOX_AFTER_SALE_STORE = DATA_DIR / "mailbox_after_sale_queue.json"
PROXY_STORE = DATA_DIR / "proxies.json"
PROXY_POOL_FILE = DATA_DIR / "proxies.txt"
NETWORK_SETTINGS_STORE = DATA_DIR / "network_settings.json"
NETWORK_USAGE_STORE = DATA_DIR / "network_usage.json"
TRAFFIC_BREAKER_STORE = DATA_DIR / "proxy_traffic_circuit_breaker.json"
HERO_SMS_CONFIG_STORE = DATA_DIR / "hero_sms_config.json"
HERO_SMS_SUCCESS_STORE = DATA_DIR / "hero_sms_success_history.json"
_MAILBOX_STORE_LOCK = threading.RLock()
_NETWORK_SETTINGS_LOCK = threading.RLock()
_HERO_SMS_CONFIG_LOCK = threading.RLock()
_HERO_SMS_SUCCESS_LOCK = threading.RLock()
_SMS_BATCH_LOCK = threading.RLock()
_SMS_BATCH_JOBS: dict[str, dict[str, Any]] = {}
_SMS_BATCH_STOPS: dict[str, threading.Event] = {}
_SMS_BATCH_THREADS: dict[str, threading.Thread] = {}
_SMS_BATCH_LOGS: dict[str, deque[dict[str, Any]]] = {}
_SMS_BATCH_LOG_SEQUENCES: dict[str, int] = {}
_SMS_BATCH_LOG_LIMIT = 500
_SMS_ACTIVATION_ESTIMATED_LIFETIME_SECONDS = 20 * 60
_MAILBOX_CDK_SUPPLY = None
_MAILBOX_CDK_SUPPLY_LOCK = threading.Lock()
_REGISTRATION_AVERAGES_CACHE: dict[tuple[int, str], tuple[float, dict[str, Any]]] = {}
_REGISTRATION_AVERAGES_LOCK = threading.Lock()
_STATUS_METRICS_LOCK = threading.Lock()
_STATUS_METRICS_CACHE: dict[str, Any] = {}
_STATUS_METRICS_UPDATED_AT = 0.0
_STATUS_METRICS_REFRESHING = False
_SYSTEM_METRICS_LOCK = threading.Lock()
_SYSTEM_CPU_SAMPLES: dict[str, tuple[int, int, float]] = {}
_MAILBOX_ROWS_CACHE_LOCK = threading.Lock()
_MAILBOX_ROWS_BUILD_LOCK = threading.Lock()
_MAILBOX_ROWS_CACHE: list[dict[str, Any]] = []
_MAILBOX_ROWS_CACHE_UPDATED_AT = 0.0
_MAILBOX_ROWS_CACHE_REFRESHING = False
_TASK_RECONCILE_LOCK = threading.Lock()
_TASK_RECONCILE_RUNNING = False
_TASK_RECONCILE_UPDATED_AT = 0.0
_PENDING_ACCOUNT_RECONCILE_LOCK = threading.Lock()
_PENDING_ACCOUNT_RECONCILE_RUNNING = False
_PENDING_ACCOUNT_RECONCILE_REQUESTED = False
_MEMORY_MAINTENANCE_LOCK = threading.Lock()
_MEMORY_MAINTENANCE_HALT = threading.Event()
_MEMORY_MAINTENANCE_THREAD: threading.Thread | None = None
_MEMORY_MAINTENANCE_STATE: dict[str, Any] = {
    "state": "starting",
    "last_run_at": "",
    "last_reason": "",
    "last_collected": 0,
    "last_trimmed": False,
    "last_rss_before_bytes": 0,
    "last_rss_after_bytes": 0,
    "sentinel_workers_closed": 0,
    "cache_rows_released": 0,
}
MEMORY_MAINTENANCE_INTERVAL_SECONDS = 15.0
MEMORY_MAINTENANCE_IDLE_SECONDS = 75.0
MAILBOX_SUPPLY_RETRY_BASE_SECONDS = 5.0
MAILBOX_SUPPLY_RETRY_MAX_SECONDS = 60.0
UNLIMITED_MAILBOX_RESERVE_TARGET = 10
TRAFFIC_BREAKER = ProxyTrafficCircuitBreaker(TRAFFIC_BREAKER_STORE)

DEFAULT_HERO_SMS_CONFIG: dict[str, Any] = {
    "enabled": False,
    "api_key": "",
    "service": "dr",
    "country": "4",
    "max_price": 0.0,
    "max_attempts": 3,
    "timeout": 90,
    "prewarm_enabled": False,
    "prewarm_count": 1,
}

# --------------------------------------------------------------------------
# 引擎适配层 —— 全项目唯一接触引擎内部的地方
# --------------------------------------------------------------------------

_ENGINE_LOCK = threading.Lock()
_ENGINE: dict[str, Any] | None = None
_ENGINE_ERROR = ""


def engine() -> dict[str, Any]:
    """惰性导入引擎模块；失败时抛 RuntimeError（可重试）。"""
    global _ENGINE, _ENGINE_ERROR
    if _ENGINE is not None:
        return _ENGINE
    with _ENGINE_LOCK:
        if _ENGINE is not None:
            return _ENGINE
        root = ENGINE_ROOT
        if not (root / "register_gpt.py").is_file():
            raise RuntimeError(f"内置引擎目录不完整：{root}（缺少 register_gpt.py）")
        if str(root) not in sys.path:
            sys.path.insert(0, str(root))
        try:
            from config_loader import load_config, write_example_config
            from register_gpt import run_register
            from common import account_store
            from common import account_groups
            from common.country_identity import country_code_from_proxy
            from common.registration_proxy_pool import proxies_for_country
            from mail import count_pool_capacity
            from proxy_util import next_proxy, normalize_proxy_url, proxy_brief
        except Exception as exc:  # 依赖缺失 / 引擎损坏
            _ENGINE_ERROR = f"{type(exc).__name__}: {exc}"
            raise RuntimeError(f"引擎导入失败：{_ENGINE_ERROR}") from exc
        _ENGINE = {
            "root": root,
            "load_config": load_config,
            "write_example_config": write_example_config,
            "run_register": run_register,
            "load_account_public_views": account_store.load_account_public_views,
            "load_account_public_views_for_emails": account_store.load_account_public_views_for_emails,
            "query_account_public_page": account_store.query_account_public_page,
            "query_account_registered_dates": account_store.query_account_registered_dates,
            "count_account_export_rows": account_store.count_account_export_rows,
            "iter_account_export_lines": account_store.iter_account_export_lines,
            "load_account_offer_candidates": account_store.load_account_offer_candidates,
            "load_account_health_candidates": account_store.load_account_health_candidates,
            "load_account_records_by_keys": account_store.load_account_records_by_keys,
            "delete_account_records": account_store.delete_account_records,
            "load_mailbox_account_public_views": account_store.load_mailbox_account_public_views,
            "load_mailbox_account_recovery_views": account_store.load_mailbox_account_recovery_views,
            "load_accounts": account_store.load_accounts,
            "count_accounts": account_store.count_accounts,
            "registration_metric_summary": account_store.registration_metric_summary,
            "account_health_counts": account_store.account_health_counts,
            "account_store_revision": account_store.account_store_revision,
            "ACCOUNTS_FILE": account_store.ACCOUNTS_FILE,
            "ACCOUNTS_DB_FILE": account_store.ACCOUNTS_DB_FILE,
            "list_groups": account_groups.list_groups,
            "create_group": account_groups.create_group,
            "GROUPS_FILE": account_groups.GROUPS_FILE,
            "count_pool_capacity": count_pool_capacity,
            "normalize_proxy_url": normalize_proxy_url,
            "proxy_brief": proxy_brief,
            "next_proxy": next_proxy,
            "country_code_from_proxy": country_code_from_proxy,
            "proxies_for_country": proxies_for_country,
        }
        _ENGINE_ERROR = ""
        return _ENGINE


def engine_or_none() -> dict[str, Any] | None:
    try:
        return engine()
    except RuntimeError:
        return None


def load_engine_config() -> dict[str, Any]:
    """读取本项目的 config.yaml（首次运行时从引擎示例生成）。"""
    eng = engine()
    if not CONFIG_PATH.is_file():
        try:
            eng["write_example_config"](CONFIG_PATH)
        except Exception:
            CONFIG_PATH.write_text("", encoding="utf-8")
    return eng["load_config"](str(CONFIG_PATH))


def resolve_group(name: str | None) -> str:
    """按名称找分组，没有就建。空名称用第一个分组。"""
    eng = engine()
    groups = eng["list_groups"](eng["GROUPS_FILE"])
    wanted = (name or "").strip()
    if not wanted:
        return groups[0]["id"] if groups else ""
    for group in groups:
        if group.get("name") == wanted:
            return group["id"]
    return eng["create_group"](wanted, eng["GROUPS_FILE"])["id"]


# --------------------------------------------------------------------------
# 导入数据存储（邮箱 / 代理）
#
# 刻意不写进引擎的 config.yaml：那份文件带大量中文注释，程序化重写会全部丢光。
# 这里把导入结果存在 data/ 下，任务启动时再注入到引擎的配置字典里。
# --------------------------------------------------------------------------

# 支持导入凭据的 provider 类型 → 每行字段数
MAILBOX_PROVIDERS: dict[str, dict[str, Any]] = {
    "icloud_api": {"fields": 2, "label": "iCloud 取件链接", "hint": "email----取件URL或api_key"},
    "outlook_token": {
        "fields": 4,
        "label": "Outlook",
        "hint": "email----password----client_id----refresh_token",
    },
}


def _read_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    try:
        # utf-8-sig：容忍记事本 / PowerShell 写入的 BOM
        return json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return default


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )


def load_hero_sms_config() -> dict[str, Any]:
    """Load the panel-owned HeroSMS settings without touching config.yaml."""
    with _HERO_SMS_CONFIG_LOCK:
        raw = _read_json(HERO_SMS_CONFIG_STORE, {})
    raw = raw if isinstance(raw, dict) else {}
    config = dict(DEFAULT_HERO_SMS_CONFIG)
    config.update({key: raw[key] for key in config if key in raw})
    config["enabled"] = bool(config.get("enabled"))
    config["api_key"] = str(config.get("api_key") or "").strip()
    config["service"] = str(config.get("service") or "dr").strip()[:32] or "dr"
    country = str(config.get("country") or "4").strip()
    config["country"] = country if country == "any" or country.isdigit() else "4"
    try:
        config["max_price"] = max(0.0, min(1000.0, float(config.get("max_price") or 0)))
    except (TypeError, ValueError):
        config["max_price"] = 0.0
    try:
        config["max_attempts"] = max(1, min(10, int(config.get("max_attempts") or 3)))
    except (TypeError, ValueError):
        config["max_attempts"] = 3
    try:
        config["timeout"] = max(30, min(300, int(config.get("timeout") or 90)))
    except (TypeError, ValueError):
        config["timeout"] = 90
    config["prewarm_enabled"] = bool(config.get("prewarm_enabled"))
    try:
        config["prewarm_count"] = max(1, min(20, int(config.get("prewarm_count") or 1)))
    except (TypeError, ValueError):
        config["prewarm_count"] = 1
    return config


def save_hero_sms_config(config: dict[str, Any]) -> dict[str, Any]:
    """Persist the provider secret atomically with owner-only permissions."""
    clean = dict(DEFAULT_HERO_SMS_CONFIG)
    clean.update({key: config[key] for key in clean if key in config})
    # Reuse the loader's normalization rules without ever treating a database
    # as JSON: this path is dedicated to the HeroSMS JSON settings only.
    clean["enabled"] = bool(clean.get("enabled"))
    clean["api_key"] = str(clean.get("api_key") or "").strip()
    clean["service"] = str(clean.get("service") or "dr").strip()[:32] or "dr"
    country = str(clean.get("country") or "4").strip()
    if country != "any" and not country.isdigit():
        raise ValueError("国家必须选择具体国家或不限")
    clean["country"] = country[:8]
    clean["max_price"] = max(0.0, min(1000.0, float(clean.get("max_price") or 0)))
    clean["max_attempts"] = max(1, min(10, int(clean.get("max_attempts") or 3)))
    clean["timeout"] = max(30, min(300, int(clean.get("timeout") or 90)))
    clean["prewarm_enabled"] = bool(clean.get("prewarm_enabled"))
    clean["prewarm_count"] = max(1, min(20, int(clean.get("prewarm_count") or 1)))
    with _HERO_SMS_CONFIG_LOCK:
        HERO_SMS_CONFIG_STORE.parent.mkdir(parents=True, exist_ok=True)
        temporary = HERO_SMS_CONFIG_STORE.with_name(
            f".{HERO_SMS_CONFIG_STORE.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            temporary.write_text(
                json.dumps(clean, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
                newline="\n",
            )
            try:
                os.chmod(temporary, 0o600)
            except OSError:
                pass
            os.replace(temporary, HERO_SMS_CONFIG_STORE)
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
    return clean


def record_hero_sms_success(email: str, payload: dict[str, Any]) -> None:
    """Persist a small success history without account passwords or 2FA secrets."""
    activation_id = str((payload or {}).get("activation_id") or "").strip()
    country = str((payload or {}).get("country") or "").strip()
    if not activation_id or not country:
        return
    raw_phone = str(
        (payload or {}).get("phone_number")
        or (payload or {}).get("phone")
        or ""
    ).strip()
    phone_digits = re.sub(r"\D", "", raw_phone)
    phone_number = f"+{phone_digits}" if 7 <= len(phone_digits) <= 15 else ""
    try:
        price = max(0.0, float((payload or {}).get("price") or 0))
    except (TypeError, ValueError):
        price = 0.0
    item = {
        "activation_id": activation_id,
        "email": str(email or "").strip().lower()[:320],
        "phone_number": phone_number,
        "country": country[:16],
        "country_name": str((payload or {}).get("country_name") or f"国家 {country}")[:80],
        "price": price,
        "currency": str((payload or {}).get("currency") or "USD")[:12],
        "service": str((payload or {}).get("service") or "dr")[:32],
        "verified_at": str((payload or {}).get("verified_at") or now_iso())[:40],
    }
    with _HERO_SMS_SUCCESS_LOCK:
        raw = _read_json(HERO_SMS_SUCCESS_STORE, [])
        rows = [row for row in raw if isinstance(row, dict)] if isinstance(raw, list) else []
        email_key = item["email"]
        previous = next(
            (
                row for row in rows
                if str(row.get("activation_id") or "") == activation_id
                and str(row.get("email") or "").strip().lower() == email_key
            ),
            {},
        )
        if not item["phone_number"]:
            item["phone_number"] = str(previous.get("phone_number") or "")[:32]
        rows = [
            row for row in rows
            if not (
                str(row.get("activation_id") or "") == activation_id
                and str(row.get("email") or "").strip().lower() == email_key
            )
        ]
        rows.append(item)
        rows = rows[-5000:]
        temporary = HERO_SMS_SUCCESS_STORE.with_name(
            f".{HERO_SMS_SUCCESS_STORE.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            temporary.parent.mkdir(parents=True, exist_ok=True)
            temporary.write_text(
                json.dumps(rows, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
                newline="\n",
            )
            try:
                os.chmod(temporary, 0o600)
            except OSError:
                pass
            os.replace(temporary, HERO_SMS_SUCCESS_STORE)
        except OSError:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


def hero_sms_success_stats() -> dict[str, Any]:
    with _HERO_SMS_SUCCESS_LOCK:
        raw = _read_json(HERO_SMS_SUCCESS_STORE, [])
    rows = [row for row in raw if isinstance(row, dict)] if isinstance(raw, list) else []
    groups: dict[tuple[str, str, float, str, str], dict[str, Any]] = {}
    for row in rows:
        try:
            price = max(0.0, float(row.get("price") or 0))
        except (TypeError, ValueError):
            price = 0.0
        key = (
            str(row.get("country") or ""),
            str(row.get("country_name") or ""),
            price,
            str(row.get("currency") or "USD"),
            str(row.get("service") or "dr"),
        )
        item = groups.setdefault(key, {
            "country": key[0], "country_name": key[1], "price": key[2],
            "currency": key[3], "service": key[4], "success_count": 0,
            "last_success_at": "",
        })
        item["success_count"] += 1
        item["last_success_at"] = max(
            str(item.get("last_success_at") or ""),
            str(row.get("verified_at") or ""),
        )
    items = sorted(
        groups.values(),
        key=lambda item: (
            -int(item["success_count"]),
            float(item["price"]),
            str(item["country"]),
        ),
    )
    records: list[dict[str, Any]] = []
    for row in sorted(
        rows,
        key=lambda value: str(value.get("verified_at") or ""),
        reverse=True,
    )[:200]:
        try:
            price = max(0.0, float(row.get("price") or 0))
        except (TypeError, ValueError):
            price = 0.0
        records.append({
            "email": str(row.get("email") or "")[:320],
            "phone_number": str(row.get("phone_number") or "")[:32],
            "country": str(row.get("country") or "")[:16],
            "country_name": str(row.get("country_name") or "")[:80],
            "price": price,
            "currency": str(row.get("currency") or "USD")[:12],
            "service": str(row.get("service") or "dr")[:32],
            "verified_at": str(row.get("verified_at") or "")[:40],
        })
    return {"total_success": len(rows), "items": items[:50], "records": records}


def load_network_settings(fallbacks: dict[str, Any] | None = None) -> dict[str, Any]:
    """Load traffic-audit controls without rewriting commented config.yaml."""
    base = fallbacks if isinstance(fallbacks, dict) else {}
    with _NETWORK_SETTINGS_LOCK:
        raw = _read_json(NETWORK_SETTINGS_STORE, {})
    if not isinstance(raw, dict):
        raw = {}
    try:
        retries = int(raw.get("economy_proxy_retries", base.get("economy_proxy_retries", 2)))
    except (TypeError, ValueError):
        retries = 2
    return {
        "economy_mode": bool(raw.get("economy_mode", base.get("economy_mode", True))),
        "economy_proxy_retries": max(0, min(10, retries)),
    }


def save_network_settings(settings: dict[str, Any]) -> None:
    clean = {
        "economy_mode": bool(settings.get("economy_mode", True)),
        "economy_proxy_retries": max(0, min(10, int(settings.get("economy_proxy_retries", 2)))),
    }
    with _NETWORK_SETTINGS_LOCK:
        _write_json(NETWORK_SETTINGS_STORE, clean)


def load_mailbox_store() -> dict[str, list[str]]:
    from engine.common.rust_cdk_bridge import exclusive_json_lock
    with _MAILBOX_STORE_LOCK, exclusive_json_lock(MAILBOX_STORE):
        try:
            raw = json.loads(MAILBOX_STORE.read_text(encoding="utf-8-sig")) if MAILBOX_STORE.exists() else {}
        except (OSError, ValueError):
            raise RuntimeError("邮箱池原记录损坏，未覆盖原文件") from None
    providers = raw.get("providers") if isinstance(raw, dict) else None
    if not isinstance(raw, dict) or (providers is not None and (not isinstance(providers, dict) or any(not isinstance(rows, list) or any(not isinstance(row, str) for row in rows) for rows in providers.values()))):
        raise RuntimeError("邮箱池原记录格式无效，未覆盖原文件")
    if not isinstance(providers, dict):
        return {}
    return {
        str(key): [str(line) for line in value if isinstance(line, str)]
        for key, value in providers.items()
        if isinstance(value, list)
    }


def save_mailbox_store(store: dict[str, list[str]]) -> None:
    from engine.common.rust_cdk_bridge import exclusive_json_lock, atomic_json_write
    with _MAILBOX_STORE_LOCK, exclusive_json_lock(MAILBOX_STORE):
        try:
            document = json.loads(MAILBOX_STORE.read_text(encoding="utf-8-sig")) if MAILBOX_STORE.exists() else {}
        except (OSError, ValueError):
            raise RuntimeError("邮箱池原记录损坏，未覆盖原文件") from None
        if not isinstance(document, dict):
            raise RuntimeError("邮箱池原记录格式无效")
        document["providers"] = {k: v for k, v in store.items() if v}
        atomic_json_write(MAILBOX_STORE, document)


def add_mailbox_store_lines(provider_type: str, lines: list[str]) -> tuple[int, int, int]:
    """Append unique mailbox lines under one lock and return added, duplicate, total."""
    from engine.common.rust_cdk_bridge import exclusive_json_lock
    with _MAILBOX_STORE_LOCK, exclusive_json_lock(MAILBOX_STORE):
        store = load_mailbox_store()
        current = store.get(provider_type) or []
        known = mailbox_emails(current)
        added: list[str] = []
        duplicate = 0
        for line in lines:
            email = line.split("----", 1)[0].strip().lower()
            if not email or email in known:
                duplicate += 1
                continue
            known.add(email)
            added.append(line)
        if added:
            store[provider_type] = list(current) + added
            save_mailbox_store(store)
        return len(added), duplicate, len(store.get(provider_type) or [])


def load_proxy_store() -> dict[str, Any]:
    raw = _read_json(PROXY_STORE, {})
    if not isinstance(raw, dict):
        raw = {}
    lines = raw.get("lines")
    return {
        "enabled": bool(raw.get("enabled", bool(lines))),
        "mode": "country_pool",
        "provider": "b2proxy",
        "country": str(raw.get("country") or ""),
        "lines": [str(line) for line in lines if isinstance(line, str)] if isinstance(lines, list) else [],
    }


def save_proxy_store(store: dict[str, Any]) -> None:
    _write_json(PROXY_STORE, store)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    PROXY_POOL_FILE.write_text(
        "\n".join(store.get("lines") or []) + ("\n" if store.get("lines") else ""),
        encoding="utf-8",
        newline="\n",
    )


def validate_proxy_group_selection(store: dict[str, Any]) -> None:
    """Never enable an empty country group or silently use another exit."""
    if not store.get("enabled") or store.get("mode") != "country_pool":
        return
    country = str(store.get("country") or "").strip().upper()
    if not country:
        raise HTTPException(400, "请先选择代理分组")
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    if any(eng["country_code_from_proxy"](line) == country for line in store.get("lines") or []):
        return
    if eng["proxies_for_country"](country):
        return
    raise HTTPException(400, f"{country} 代理分组为空，请先导入该组代理")


def parse_mailbox_lines(text: str, provider_type: str) -> tuple[list[str], list[str]]:
    """按引擎 mail/parsing.py 的规则解析，返回 (有效行, 无效行)。"""
    spec = MAILBOX_PROVIDERS.get(provider_type)
    if spec is None:
        return [], [line for line in str(text or "").splitlines() if line.strip()]

    wanted = int(spec["fields"])
    good: list[str] = []
    bad: list[str] = []
    seen: set[str] = set()
    for raw in str(text or "").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "----" not in line:
            bad.append(line)
            continue
        parts = [part.strip() for part in line.split("----")]
        if wanted == 2:
            if len(parts) < 2:
                bad.append(line)
                continue
            email, key = parts[0], parts[1]
            # 4 段超长行是误粘贴的 outlook 凭据，engine 也会跳过
            if len(parts) == 4 and len(parts[2]) > 20 and len(parts[3]) > 20:
                bad.append(line)
                continue
            if "@" not in email or not key:
                bad.append(line)
                continue
            normalized = f"{email}----{key}"
        else:
            if len(parts) < 4:
                bad.append(line)
                continue
            email, password, client_id, refresh_token = parts[:4]
            if "@" not in email or not client_id or not refresh_token:
                bad.append(line)
                continue
            normalized = f"{email}----{password}----{client_id}----{refresh_token}"
        lowered = email.lower()
        if lowered in seen:
            continue
        seen.add(lowered)
        good.append(normalized)
    return good, bad


def mailbox_emails(lines: list[str]) -> set[str]:
    """提取有效行的邮箱（跳过注释行，引擎也是跳过的）。"""
    emails: set[str] = set()
    for line in lines:
        text = line.strip()
        if not text or text.startswith("#") or "----" not in text:
            continue
        emails.add(text.split("----", 1)[0].strip().lower())
    return emails


def count_mailbox_lines(text: str) -> int:
    """统计一个 provider 里真正会被引擎解析的邮箱行数。"""
    return sum(
        1
        for line in str(text or "").splitlines()
        if line.strip() and not line.strip().startswith("#") and "----" in line
    )


def effective_config() -> dict[str, Any]:
    """引擎配置 + 面板导入的邮箱 / 代理。"""
    cfg = load_engine_config()
    eng = engine()
    # Server-owned HeroSMS settings are injected at runtime.  The API key is
    # never written into the browser-editable YAML text or returned to the UI.
    # Hero-SMS configuration was retired from the panel.  Keep the old data
    # file untouched for rollback/audit, but registration must not purchase a
    # number or start phone verification from that retired configuration.
    cfg["sms"] = {"enabled": False}
    registration = cfg.setdefault("registration", {})
    network_settings = load_network_settings(registration)
    registration["economy_mode"] = network_settings["economy_mode"]
    registration["economy_proxy_retries"] = network_settings["economy_proxy_retries"]

    # --- 邮箱：config.yaml 里的 + 面板导入的，按邮箱去重 ---
    store = load_mailbox_store()
    providers = (cfg.get("mail") or {}).get("providers")
    if isinstance(providers, list):
        for entry in providers:
            if not isinstance(entry, dict):
                continue
            provider_type = str(entry.get("type") or "").strip()
            imported = store.get(provider_type) or []
            if not imported:
                continue
            existing_text = str(entry.get("mailboxes") or entry.get("pool") or "")
            existing = [line.strip() for line in existing_text.splitlines() if line.strip()]
            known = mailbox_emails(existing)
            merged = list(existing)
            for line in imported:
                email = line.split("----", 1)[0].strip().lower()
                if email and email not in known:
                    known.add(email)
                    merged.append(line)
            entry["mailboxes"] = "\n".join(merged)
        configured_types = {
            str(entry.get("type") or "").strip()
            for entry in providers if isinstance(entry, dict)
        }
        providers.extend(
            {"type": provider_type, "enable": True, "label": provider_type,
             "mailboxes": "\n".join(lines)}
            for provider_type, lines in store.items()
            if lines and provider_type not in configured_types
        )
    else:
        # config.yaml 没有 mail.providers 时，按导入内容补一份
        cfg.setdefault("mail", {})["providers"] = [
            {"type": provider_type, "enable": True, "label": provider_type, "mailboxes": "\n".join(lines)}
            for provider_type, lines in store.items()
            if lines
        ] if store else []

    # --- 代理：面板导入的池覆盖 config.yaml 的设置 ---
    proxy = load_proxy_store()
    lines = proxy["lines"]
    if lines or PROXY_STORE.is_file():
        proxy_cfg = cfg.setdefault("proxy", {})
        proxy_cfg["enabled"] = bool(proxy.get("enabled", bool(lines)))
        proxy_cfg["mode"] = str(proxy.get("mode") or "pool")
        if lines:
            proxy_cfg["pool_file"] = str(PROXY_POOL_FILE)
            proxy_cfg["rotate_per_task"] = True
        if proxy.get("country"):
            proxy_cfg["selected_country"] = proxy["country"]
        else:
            proxy_cfg.pop("selected_country", None)
    return cfg


def _import_cdk_mailboxes(rows: list[dict[str, str]], _group_id: str = "") -> dict[str, int]:
    """Append newly delivered primary iCloud mailboxes to the panel store."""
    eng = engine()
    from common.account_store import account_email_set
    from mail.parsing import base_mailbox_address

    existing = {
        base_mailbox_address(email)
        for email in account_email_set(eng["ACCOUNTS_FILE"])
    }
    cfg = effective_config()
    for provider in (cfg.get("mail") or {}).get("providers") or []:
        if not isinstance(provider, dict) or str(provider.get("type") or "") != "icloud_api":
            continue
        for line in str(provider.get("mailboxes") or provider.get("pool") or "").splitlines():
            email = line.split("----", 1)[0].strip().lower()
            if email:
                existing.add(base_mailbox_address(email))
    fresh: list[str] = []
    for row in rows:
        email = str(row.get("email") or "").strip().lower()
        api_key = str(row.get("api_key") or "").strip()
        base = base_mailbox_address(email)
        if email and api_key and base not in existing:
            fresh.append(f"{email}----{api_key}")
            existing.add(base)
    added, _, _ = add_mailbox_store_lines("icloud_api", fresh)
    return {"added": added}


def mailbox_cdk_supply():
    global _MAILBOX_CDK_SUPPLY
    if _MAILBOX_CDK_SUPPLY is None:
        with _MAILBOX_CDK_SUPPLY_LOCK:
            if _MAILBOX_CDK_SUPPLY is None:
                engine()
                from common.mailbox_cdk_supply import MailboxCDKSupply
                _MAILBOX_CDK_SUPPLY = MailboxCDKSupply(
                    MAILBOX_CDK_STORE,
                    _import_cdk_mailboxes,
                    log=lambda line: JOB.append_log(line),
                )
    return _MAILBOX_CDK_SUPPLY


def mailbox_cdk_public() -> dict[str, Any]:
    try:
        return mailbox_cdk_supply().snapshot()
    except (OSError, RuntimeError):
        return {
            "enabled": False,
            "running": False,
            "ready": 0,
            "pending": 0,
            "used": 0,
            "invalid": 0,
            "imported": 0,
            "message": "CDK 记录暂时无法读取，请检查本地存储",
        }


def _recycle_cdk_replaced_mailbox(email: str) -> dict[str, Any]:
    """Tombstone only the old address after the supplier returned a replacement."""
    from mailbox_panel import act_on_mailbox_issues

    target = str(email or "").strip().lower()
    eng = engine()
    accounts = eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
    return act_on_mailbox_issues(
        effective_config(),
        accounts,
        ENGINE_ROOT,
        action="delete",
        backup_root=DATA_DIR / "issue_action_backups",
        only_emails={target},
        deletion_reason="cdk_after_sale_replaced",
        include_all_selected=True,
    )


def _run_mailbox_after_sale(
    email: str,
    group_id: str = "",
    *,
    stop_check=lambda: False,
) -> dict[str, Any]:
    """Check one persisted candidate and recycle the old slot after success."""
    result = mailbox_cdk_supply().replace_unavailable(
        email,
        str(group_id or resolve_group(None)),
        stop_check=stop_check,
    )
    if isinstance(result, dict) and result.get("ok"):
        recycled = _recycle_cdk_replaced_mailbox(email)
        return {**result, "recycled": bool(recycled.get("deleted"))}
    return result if isinstance(result, dict) else {"ok": False, "kind": "pending"}


def _mailbox_after_sale_candidate(
    fields: dict[str, Any],
) -> tuple[str, str] | None:
    """Return one concrete failed mailbox that is safe to send for review.

    Pool exhaustion, proxy errors and other task-level failures are not proof
    that a mailbox is damaged.  The supplier still performs the authoritative
    scan and only replaces an address it reports as ``replaceable``.
    """
    email = str(fields.get("email") or "").strip().lower()
    if not email or "@" not in email:
        return None
    detail = " ".join((
        str(fields.get("error") or ""),
        str(fields.get("step") or ""),
    )).lower()
    matched = (
        "取件服务 http 410" in detail
        or "token_invalid" in detail
        or "本次邮箱未收到验证码" in detail
        or "等待凭据登录验证码超时" in detail
        or "验证码未投递" in detail
        or "未收到验证码" in detail
        or (
            "mailbox slot unavailable" in detail
            and any(marker in detail for marker in (
                "pickup_timeout=", "token_invalid=", "failed=",
            ))
        )
    )
    return (email, detail[:300]) if matched else None


# --------------------------------------------------------------------------
# 小工具
# --------------------------------------------------------------------------


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def now_hms() -> str:
    return datetime.now().strftime("%H:%M:%S")


def estimated_registrations_per_hour(
    started_at: Any,
    finished_at: Any,
    success: Any,
) -> int | None:
    """Estimate successful registrations/hour from one batch's wall time."""
    try:
        samples = max(0, int(success or 0))
    except (TypeError, ValueError):
        return None
    if not samples or not str(started_at or "").strip():
        return None
    try:
        started = datetime.fromisoformat(
            str(started_at).strip().replace("Z", "+00:00")
        )
        ended = (
            datetime.fromisoformat(str(finished_at).strip().replace("Z", "+00:00"))
            if str(finished_at or "").strip()
            else datetime.now(timezone.utc)
        )
        if started.tzinfo is None:
            started = started.replace(tzinfo=timezone.utc)
        if ended.tzinfo is None:
            ended = ended.replace(tzinfo=timezone.utc)
        elapsed = (ended - started).total_seconds()
    except (TypeError, ValueError, OverflowError):
        return None
    if elapsed <= 0:
        return None
    return max(1, int(samples * 3600.0 / elapsed + 0.5))


# --------------------------------------------------------------------------
# 任务状态与日志
# --------------------------------------------------------------------------

MAX_LOGS = 4000
MAX_CONCURRENCY = 100
REGISTRATION_PICKUP_RETRY_SECONDS = 30.0
DETECTION_ACTIVE_STATUSES = {"preparing", "queued", "running", "stopping"}
ACCOUNT_DETECTION_IDLE_CONCURRENCY = 200
ACCOUNT_DETECTION_REGISTRATION_CONCURRENCY = 50
MAX_RETAINED_JOB_TASKS = 2000
TASK_PRUNE_TARGET = 1500
_TASK_PREFIX_RE = re.compile(r"\[任务\s*(\d+)\]|#(\d+)(?=\s|[·:：])")
_LOG_LEVELS = frozenset({"success", "error", "warning", "info"})
_LOG_SOURCES = frozenset({"main", "background"})
_ANSI_SGR_RE = re.compile(r"\x1b\[([0-9;]*)m")
_ANSI_ESCAPE_RE = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))")


def _clean_log_text(text: Any) -> str:
    return _ANSI_ESCAPE_RE.sub("", str(text or "")).replace("\x1b", "").strip()


def _active_log_color(text: str, initial: str = "") -> str:
    current = initial
    for match in _ANSI_SGR_RE.finditer(text):
        codes = [int(value) if value else 0 for value in match.group(1).split(";")]
        for code in codes:
            if code in {0, 39}:
                current = ""
            elif code in {31, 91}:
                current = "31"
            elif code in {32, 92}:
                current = "32"
            elif code in {33, 93}:
                current = "33"
            elif 30 <= code <= 37 or 90 <= code <= 97:
                current = ""
    return current


def classify_log_level(text: Any, explicit: str | None = None) -> str:
    """Prefer structured results, then terminal text and published ANSI colors."""
    if isinstance(explicit, str) and explicit.strip().lower() in _LOG_LEVELS:
        return explicit.strip().lower()
    raw = str(text or "")
    body = _clean_log_text(raw)
    counts = re.findall(r"(成功|失败|自动处理|副线程补全|跳过|取消)\s*[:：=]?\s*(\d+)", body)
    if len(counts) >= 2:
        return "warning" if any(kind in {"失败", "自动处理", "副线程补全", "取消"} and int(value) for kind, value in counts) else "info"
    if re.search(r"未(?:能|曾)?(?:注册|登录|补全)?成功|尚未(?:注册|登录|补全)?成功|没有(?:注册|登录|补全)?成功|不成功|失败|异常终止|任务出错|请求异常|超时|\berror\b", body, re.I):
        return "error"
    colors = []
    for match in _ANSI_SGR_RE.finditer(raw):
        color = _active_log_color(match.group())
        if color:
            colors.append({"31": "error", "32": "success", "33": "warning"}[color])
    for level in ("error", "warning", "success"):
        if level in colors:
            return level
    if re.search(r"受阻|待复查|待补全|待核实|已暂停|已取消|已停止|跳过|未完成|稍后重试|间隔重试|转入后台|自动处理队列", body):
        return "warning"
    if re.search(r"(?:注册成功|注册完成|登录成功|补全成功|补全完成|验证码校验完成|验证码校验通过|TOTP\s*复核成功)(?:[\s·，,。；;：:]|$)", body):
        return "success"
    return "info"


def classify_log_source(text: Any, explicit: str | None = None) -> str:
    """Publish only stable source names and recognize legacy background lines."""
    if isinstance(explicit, str) and explicit.strip().lower() in _LOG_SOURCES:
        return explicit.strip().lower()
    body = _clean_log_text(text)
    if re.search(r"闲时补全|副线程补全|后台邮箱重试|副线程检查|邮箱线程|CDK换新|CDK取邮箱", body):
        return "background"
    return "main"


def _task_route_type(proxy: Any) -> str:
    """Classify an assigned account route without publishing proxy credentials."""
    value = str(proxy or "").strip().lower()
    return "direct" if value in {"", "none", "direct", "直连"} else "proxy"


class JobState:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.running = False
        self.paused = False
        self.stop_requested = False
        self.drain_requested = False
        self.started_at: str | None = None
        self.finished_at: str | None = None
        self.params: dict[str, Any] = {}
        self.total = 0
        self.success = 0
        self.failed = 0
        self.skipped = 0
        self.cancelled = 0
        self.pending_count = 0
        self.batch_traffic_total = 0
        self.batch_traffic_count = 0
        self.last_error = ""
        self.tasks: dict[int, dict[str, Any]] = {}
        self.active_task_indices: set[int] = set()
        self.recent_task_indices: deque[int] = deque(maxlen=MAX_RETAINED_JOB_TASKS)
        self.logs: deque[dict[str, Any]] = deque(maxlen=MAX_LOGS)
        self.log_seq = 0
        self.thread: threading.Thread | None = None
        self.cancel_event: asyncio.Event | None = None
        self.loop: asyncio.AbstractEventLoop | None = None
        self.concurrency_wakeup: asyncio.Event | None = None
        self.mailbox_supply_wakeup: threading.Event | None = None
        self.dispatch_controller: Any = None

    def reset(self, params: dict[str, Any]) -> None:
        with self.lock:
            self.running = True
            self.paused = False
            self.stop_requested = False
            self.drain_requested = False
            self.started_at = now_iso()
            self.finished_at = None
            self.params = dict(params)
            self.total = int(params.get("total") or 1)
            self.success = self.failed = self.skipped = self.cancelled = 0
            self.pending_count = 0
            self.batch_traffic_total = 0
            self.batch_traffic_count = 0
            self.last_error = ""
            self.tasks = {}
            self.active_task_indices = set()
            self.recent_task_indices = deque(maxlen=MAX_RETAINED_JOB_TASKS)
            self.logs.clear()
            self.log_seq = 0
            self.cancel_event = None
            self.loop = None
            self.concurrency_wakeup = None
            self.mailbox_supply_wakeup = None
            self.dispatch_controller = None

    def current_concurrency(self) -> int:
        with self.lock:
            try:
                value = int(self.params.get("concurrency") or 1)
            except (TypeError, ValueError):
                value = 1
            return max(1, min(MAX_CONCURRENCY, value))

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            registration_job = self.params.get("operation") != "recovery"
            hourly_estimate = (
                estimated_registrations_per_hour(
                    self.started_at,
                    None if self.running else self.finished_at,
                    self.success,
                )
                if registration_job
                else None
            )
            return {
                "running": self.running,
                "paused": self.paused,
                "stop_requested": self.stop_requested,
                "drain_requested": self.drain_requested,
                "started_at": self.started_at,
                "finished_at": self.finished_at,
                "params": dict(self.params),
                "total": self.total,
                "success": self.success,
                "failed": self.failed,
                "skipped": self.skipped,
                "cancelled": self.cancelled,
                "pending": self.pending_count,
                "done": self.success + self.failed + self.skipped + self.cancelled,
                "last_error": self.last_error,
                "log_seq": self.log_seq,
                "task_count": len(self.tasks),
                "estimated_per_hour": hourly_estimate,
                "batch_traffic": {
                    "total_bytes": self.batch_traffic_total,
                    "average_bytes": (
                        round(self.batch_traffic_total / self.batch_traffic_count, 2)
                        if self.batch_traffic_count
                        else None
                    ),
                    "account_count": self.batch_traffic_count,
                },
            }

    def append_log(
        self,
        text: str,
        task: int | None = None,
        *,
        level: str | None = None,
        source: str | None = None,
        route_type: str | None = None,
    ) -> None:
        log_level = classify_log_level(text, level)
        log_source = classify_log_source(text, source)
        text = _clean_log_text(text)
        if not text:
            return
        with self.lock:
            self.log_seq += 1
            if task is None and log_source == "main":
                match = _TASK_PREFIX_RE.search(text)
                if match:
                    task = int(match.group(1) or match.group(2))
            route = route_type if route_type in {"proxy", "direct", "local"} else ""
            if not route and task is not None and log_source == "main":
                route = str((self.tasks.get(task) or {}).get("route_type") or "")
            self.logs.append(
                {
                    "seq": self.log_seq,
                    "at": now_hms(),
                    "task": task,
                    "text": text,
                    "level": log_level,
                    "source": log_source,
                    "route_type": route,
                }
            )
        if TRAFFIC_BREAKER.observe(text):
            threading.Thread(
                target=_enforce_traffic_circuit_breaker,
                name="proxy-traffic-circuit-breaker",
                daemon=True,
            ).start()


JOB = JobState()


def account_detection_concurrency() -> int:
    """Use 200 detection workers while idle and 50 during registration."""
    with JOB.lock:
        return (
            ACCOUNT_DETECTION_REGISTRATION_CONCURRENCY
            if JOB.running
            else ACCOUNT_DETECTION_IDLE_CONCURRENCY
        )


IDLE_RECOVERY = None
MAILBOX_AFTER_SALE = None
OFFER_DETECTION = None
_OFFER_DETECTION_LOCK = threading.Lock()
ACCOUNT_HEALTH_DETECTION = None
_ACCOUNT_HEALTH_DETECTION_LOCK = threading.Lock()
ACCOUNT_COMBINED_DETECTION = None
_ACCOUNT_COMBINED_DETECTION_LOCK = threading.Lock()
ACCOUNT_PLAN_DETECTION = None
_ACCOUNT_PLAN_DETECTION_LOCK = threading.Lock()
ACCOUNT_TOKEN_DETECTION = None
_ACCOUNT_TOKEN_DETECTION_LOCK = threading.Lock()


def offer_detection_jobs():
    """Lazy-load the engine-side offer detector after its import path exists."""
    global OFFER_DETECTION
    if OFFER_DETECTION is not None:
        return OFFER_DETECTION
    with _OFFER_DETECTION_LOCK:
        if OFFER_DETECTION is None:
            eng = engine()
            from common.trial_eligibility_jobs import TrialEligibilityJobs
            OFFER_DETECTION = TrialEligibilityJobs(
                path=eng["ACCOUNTS_FILE"], config_loader=effective_config,
            )
    return OFFER_DETECTION


def account_health_detection_jobs():
    """Lazy-load the independent filtered account health task manager."""
    global ACCOUNT_HEALTH_DETECTION
    if ACCOUNT_HEALTH_DETECTION is not None:
        return ACCOUNT_HEALTH_DETECTION
    with _ACCOUNT_HEALTH_DETECTION_LOCK:
        if ACCOUNT_HEALTH_DETECTION is None:
            eng = engine()
            from common.account_health_jobs import AccountHealthJobs
            ACCOUNT_HEALTH_DETECTION = AccountHealthJobs(
                path=eng["ACCOUNTS_FILE"], config_loader=effective_config,
            )
    return ACCOUNT_HEALTH_DETECTION


def account_combined_detection_jobs():
    """Lazy-load the combined health and offer detector."""
    global ACCOUNT_COMBINED_DETECTION
    if ACCOUNT_COMBINED_DETECTION is not None:
        return ACCOUNT_COMBINED_DETECTION
    with _ACCOUNT_COMBINED_DETECTION_LOCK:
        if ACCOUNT_COMBINED_DETECTION is None:
            eng = engine()
            from common.account_combined_jobs import AccountCombinedJobs
            ACCOUNT_COMBINED_DETECTION = AccountCombinedJobs(
                path=eng["ACCOUNTS_FILE"], config_loader=effective_config,
            )
    return ACCOUNT_COMBINED_DETECTION


def active_combined_detection_job():
    """Return an active combined job without creating a manager just to check."""
    jobs = ACCOUNT_COMBINED_DETECTION
    return jobs.active() if jobs is not None else None


def account_plan_detection_jobs():
    """Lazy-load the independent account plan detector."""
    global ACCOUNT_PLAN_DETECTION
    if ACCOUNT_PLAN_DETECTION is not None:
        return ACCOUNT_PLAN_DETECTION
    with _ACCOUNT_PLAN_DETECTION_LOCK:
        if ACCOUNT_PLAN_DETECTION is None:
            eng = engine()
            from common.account_plan_jobs import AccountPlanJobs
            ACCOUNT_PLAN_DETECTION = AccountPlanJobs(
                path=eng["ACCOUNTS_FILE"],
                config_loader=effective_config,
            )
    return ACCOUNT_PLAN_DETECTION


def active_plan_detection_job():
    jobs = ACCOUNT_PLAN_DETECTION
    return jobs.active() if jobs is not None else None


def account_token_detection_jobs():
    """Lazy-load the lightweight AT validator and silent renewal manager."""
    global ACCOUNT_TOKEN_DETECTION
    if ACCOUNT_TOKEN_DETECTION is not None:
        return ACCOUNT_TOKEN_DETECTION
    with _ACCOUNT_TOKEN_DETECTION_LOCK:
        if ACCOUNT_TOKEN_DETECTION is None:
            eng = engine()
            from common.account_token_jobs import AccountTokenJobs
            ACCOUNT_TOKEN_DETECTION = AccountTokenJobs(path=eng["ACCOUNTS_FILE"])
    return ACCOUNT_TOKEN_DETECTION


def active_token_detection_job():
    jobs = ACCOUNT_TOKEN_DETECTION
    return jobs.active() if jobs is not None else None


def _process_rss_bytes() -> int:
    try:
        for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except (OSError, ValueError, IndexError):
        pass
    return 0


def _job_is_active(manager) -> bool:
    if manager is None:
        return False
    try:
        job = manager.active()
    except Exception:
        return False
    return bool(job and job.get("status") in DETECTION_ACTIVE_STATUSES)


def _runtime_memory_busy() -> bool:
    with JOB.lock:
        if JOB.running:
            return True
    with _SMS_BATCH_LOCK:
        if any(
            str(job.get("status") or "") in {"running", "stopping"}
            for job in _SMS_BATCH_JOBS.values()
        ):
            return True
    if any((
        _job_is_active(OFFER_DETECTION),
        _job_is_active(ACCOUNT_HEALTH_DETECTION),
        _job_is_active(ACCOUNT_COMBINED_DETECTION),
        _job_is_active(ACCOUNT_PLAN_DETECTION),
        _job_is_active(ACCOUNT_TOKEN_DETECTION),
    )):
        return True
    if IDLE_RECOVERY is not None:
        try:
            if int(IDLE_RECOVERY.snapshot().get("active_count") or 0) > 0:
                return True
        except Exception:
            return True
    if MAILBOX_AFTER_SALE is not None:
        try:
            if bool(MAILBOX_AFTER_SALE.snapshot().get("active")):
                return True
        except Exception:
            return True
    return False


def _memory_maintenance_snapshot() -> dict[str, Any]:
    with _MEMORY_MAINTENANCE_LOCK:
        return dict(_MEMORY_MAINTENANCE_STATE)


def _release_idle_runtime_memory(reason: str = "idle") -> dict[str, Any]:
    """Release only reconstructible caches after every worker becomes idle."""
    global _MAILBOX_ROWS_CACHE, _MAILBOX_ROWS_CACHE_UPDATED_AT
    if _runtime_memory_busy():
        return {"skipped": True, "reason": "runtime_busy"}
    rss_before = _process_rss_bytes()
    closed = 0
    cache_rows = 0
    try:
        from register.protocol_sentinel import close_persistent_sentinel_workers

        closed = int(close_persistent_sentinel_workers() or 0)
    except Exception:
        pass
    if IDLE_RECOVERY is not None:
        try:
            cache_rows += int(IDLE_RECOVERY.release_scan_cache() or 0)
        except Exception:
            pass
    try:
        from common.account_store import release_account_store_caches

        cache_rows += int(release_account_store_caches() or 0)
    except Exception:
        pass
    with _MAILBOX_ROWS_CACHE_LOCK:
        if not _MAILBOX_ROWS_CACHE_REFRESHING:
            cache_rows += len(_MAILBOX_ROWS_CACHE)
            _MAILBOX_ROWS_CACHE = []
            _MAILBOX_ROWS_CACHE_UPDATED_AT = 0.0
    with _REGISTRATION_AVERAGES_LOCK:
        _REGISTRATION_AVERAGES_CACHE.clear()
    with _STATUS_METRICS_LOCK:
        _STATUS_METRICS_CACHE.clear()
    from common.memory_release import release_process_memory

    released = release_process_memory()
    rss_after = _process_rss_bytes()
    result = {
        "skipped": False,
        "reason": str(reason or "idle"),
        "collected": int(released.get("collected") or 0),
        "trimmed": bool(released.get("trimmed")),
        "rss_before_bytes": rss_before,
        "rss_after_bytes": rss_after,
        "sentinel_workers_closed": closed,
        "cache_rows_released": cache_rows,
        "at": now_iso(),
    }
    with _MEMORY_MAINTENANCE_LOCK:
        _MEMORY_MAINTENANCE_STATE.update(
            state="idle_released",
            last_run_at=result["at"],
            last_reason=result["reason"],
            last_collected=result["collected"],
            last_trimmed=result["trimmed"],
            last_rss_before_bytes=rss_before,
            last_rss_after_bytes=rss_after,
            sentinel_workers_closed=closed,
            cache_rows_released=cache_rows,
        )
    return result


def _memory_maintenance_loop() -> None:
    idle_since = time.monotonic()
    last_release = 0.0
    while not _MEMORY_MAINTENANCE_HALT.wait(MEMORY_MAINTENANCE_INTERVAL_SECONDS):
        current = time.monotonic()
        if _runtime_memory_busy():
            idle_since = current
            with _MEMORY_MAINTENANCE_LOCK:
                _MEMORY_MAINTENANCE_STATE["state"] = "busy"
            continue
        with _MEMORY_MAINTENANCE_LOCK:
            _MEMORY_MAINTENANCE_STATE["state"] = "waiting_idle"
        if (
            current - idle_since >= MEMORY_MAINTENANCE_IDLE_SECONDS
            and current - last_release >= MEMORY_MAINTENANCE_IDLE_SECONDS
        ):
            _release_idle_runtime_memory("all_tasks_idle")
            last_release = current


def _start_memory_maintenance() -> None:
    global _MEMORY_MAINTENANCE_THREAD
    if _MEMORY_MAINTENANCE_THREAD is not None and _MEMORY_MAINTENANCE_THREAD.is_alive():
        return
    _MEMORY_MAINTENANCE_HALT.clear()
    _MEMORY_MAINTENANCE_THREAD = threading.Thread(
        target=_memory_maintenance_loop,
        name="runtime-memory-maintenance",
        daemon=True,
    )
    _MEMORY_MAINTENANCE_THREAD.start()


def _enforce_traffic_circuit_breaker() -> None:
    """Stop every producer while allowing already submitted IDs to settle safely."""
    state = TRAFFIC_BREAKER.snapshot()
    reason = str(state.get("reason") or "代理流量熔断已触发")
    with JOB.lock:
        if JOB.running:
            # Quota exhaustion is not a graceful user stop: active proxy work
            # must also receive cancellation immediately instead of retrying.
            JOB.stop_requested = True
            JOB.drain_requested = True
            JOB.paused = False
        loop = JOB.loop
        wakeup = JOB.concurrency_wakeup
        supply_wakeup = JOB.mailbox_supply_wakeup
    _wake_registration_dispatch(loop, wakeup)
    if supply_wakeup is not None:
        supply_wakeup.set()
    automatic = IDLE_RECOVERY
    if automatic is not None:
        try:
            automatic.set_enabled(False, pause_reason="traffic_exhausted")
        except Exception:
            pass
    after_sale = MAILBOX_AFTER_SALE
    if after_sale is not None:
        try:
            after_sale.stop(timeout=5)
        except Exception:
            pass
    # Manual batch SMS uses the same proxy pool as registration. It must not
    # bypass the global quota breaker or keep a rented number alive while the
    # provider account is out of traffic.
    with _SMS_BATCH_LOCK:
        for job_id, stop_event in _SMS_BATCH_STOPS.items():
            stop_event.set()
            sms_job = _SMS_BATCH_JOBS.get(job_id)
            if sms_job and str(sms_job.get("status") or "") == "running":
                sms_job["status"] = "stopping"
    JOB.append_log(f"[流量熔断] {reason}", level="error", source="background")

# 引擎在不同平台/浏览器下会吐出大量无意义噪声，直接丢弃
_LOG_NOISE = (
    "Future exception was never retrieved",
    "Execution context was destroyed",
    "Cannot find context with specified id",
    "Inspected target navigated or closed",
    "TargetClosedError",
    "Target page, context or browser has been closed",
    "LeakWarning:",
    "i_know_what_im_doing=True",
    "result = self.fn(",
)


class LogStream(io.TextIOBase):
    """接管 sys.stdout：原样输出到终端，同时按行喂给面板日志。"""

    def __init__(self, original: Any) -> None:
        self._original = original
        self._buf = ""
        self._color = ""

    def _emit_line(self, line: str) -> None:
        colored = (f"\x1b[{self._color}m" if self._color else "") + line
        cleaned = _clean_log_text(line)
        self._color = _active_log_color(line, self._color)
        if cleaned and not any(marker in cleaned for marker in _LOG_NOISE):
            source = (
                "background"
                if threading.current_thread().name.startswith("idle-account-recovery")
                else "main"
            )
            if source == "background" and IDLE_RECOVERY is not None:
                task, route_type = IDLE_RECOVERY.current_log_context()
                JOB.append_log(colored, task=task, source=source, route_type=route_type)
            else:
                JOB.append_log(colored, source=source)

    def write(self, text: Any) -> int:  # type: ignore[override]
        if not isinstance(text, str):
            text = str(text)
        try:
            self._original.write(text)
            self._original.flush()
        except Exception:
            pass
        self._buf += text
        while "\n" in self._buf:
            line, self._buf = self._buf.split("\n", 1)
            self._emit_line(line)
        return len(text)

    def flush(self) -> None:  # type: ignore[override]
        try:
            self._original.flush()
        except Exception:
            pass
        if self._buf.strip():
            self._emit_line(self._buf)
            self._buf = ""

    def isatty(self) -> bool:  # type: ignore[override]
        return False


_TERMINAL = {"success", "failed", "skipped", "cancelled"}


def _card_traffic_value(card: dict[str, Any] | None) -> int | None:
    if not card or card.get("status") != "success":
        return None
    metrics = card.get("registration_metrics")
    if not isinstance(metrics, dict) or metrics.get("complete") is not True:
        return None
    value = metrics.get("total_bytes")
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value >= 0:
        return int(value)
    return None


def _adjust_job_status_count(status: str, delta: int) -> None:
    attribute = {
        "success": "success",
        "failed": "failed",
        "skipped": "skipped",
        "cancelled": "cancelled",
        "pending": "pending_count",
    }.get(status)
    if attribute:
        setattr(JOB, attribute, max(0, int(getattr(JOB, attribute, 0)) + delta))


def build_task_event(index_offset: int = 0):
    """构造引擎的 task_event 回调：把结构化进度写进 JOB.tasks。"""

    def task_event(index: Any, status: str | None = None, **fields: Any) -> None:
        try:
            idx = int(index) + max(0, int(index_offset))
        except (TypeError, ValueError):
            return
        step = fields.get("step")
        error = fields.get("error")
        email = fields.get("email")
        if (
            status == "failed"
            and str(error or "").startswith("post_registration_security_pending:")
            and not _official_identity_verification_required(error)
        ):
            status = "pending"
        with JOB.lock:
            card = JOB.tasks.get(idx)
            old_status = str(card.get("status") or "") if card else ""
            old_traffic = _card_traffic_value(card)
            if card is None:
                card = {
                    "index": idx,
                    "email": "",
                    "status": "queued",
                    "step": "",
                    "error": "",
                    "steps": [],
                    "started_at": now_hms(),
                    "finished_at": "",
                    "updated_at": now_hms(),
                }
                JOB.tasks[idx] = card
            if status:
                card["status"] = status
                if status == "pending":
                    card["finished_at"] = ""
                if status in _TERMINAL and not card["finished_at"]:
                    card["finished_at"] = now_hms()
            if email:
                card["email"] = str(email)
            if "proxy" in fields:
                card["route_type"] = _task_route_type(fields["proxy"])
            if "registration_metrics" in fields:
                from common.registration_traffic import public_registration_metrics
                card["registration_metrics"] = public_registration_metrics(fields["registration_metrics"])
            if isinstance(fields.get("network_exit"), dict):
                network_exit = fields["network_exit"]
                card["network_exit"] = {
                    "ok": bool(network_exit.get("ok")),
                    "ip": str(network_exit.get("ip") or "")[:64],
                    "country": str(network_exit.get("country") or "")[:8],
                    "country_name": str(network_exit.get("country_name") or "")[:40],
                    "error": str(network_exit.get("error") or "")[:120],
                }
            if "error" in fields:
                card["error"] = str(error or "")[:400]
            if step:
                card["step"] = str(step)
                card["steps"].append(
                    {"time": now_hms(), "text": str(step), "status": status or ""}
                )
                card["steps"] = card["steps"][-8:]
            card["updated_at"] = now_hms()

            # Keep large runs O(1) per event. Recounting every task for every
            # progress callback becomes quadratic at tens of thousands.
            new_status = str(card.get("status") or "")
            if new_status != old_status:
                _adjust_job_status_count(old_status, -1)
                _adjust_job_status_count(new_status, 1)
            if new_status in {"queued", "running"}:
                JOB.active_task_indices.add(idx)
            else:
                JOB.active_task_indices.discard(idx)
            if new_status in _TERMINAL | {"pending"} and new_status != old_status:
                JOB.recent_task_indices.append(idx)
            new_traffic = _card_traffic_value(card)
            if old_traffic != new_traffic:
                if old_traffic is not None:
                    JOB.batch_traffic_total = max(0, JOB.batch_traffic_total - old_traffic)
                    JOB.batch_traffic_count = max(0, JOB.batch_traffic_count - 1)
                if new_traffic is not None:
                    JOB.batch_traffic_total += new_traffic
                    JOB.batch_traffic_count += 1

            # An unlimited run can reach hundreds of thousands of cumulative
            # tasks.  Keep counters exact while retaining only a bounded set
            # of detailed terminal cards for the browser and last-run file.
            if len(JOB.tasks) > MAX_RETAINED_JOB_TASKS:
                remove = len(JOB.tasks) - TASK_PRUNE_TARGET
                for old_index, old_card in tuple(JOB.tasks.items()):
                    if remove <= 0:
                        break
                    if old_index == idx or old_card.get("status") not in _TERMINAL:
                        continue
                    JOB.tasks.pop(old_index, None)
                    JOB.active_task_indices.discard(old_index)
                    remove -= 1

    return task_event


def tasks_snapshot(limit: int | None = None, *, prefer_active: bool = False) -> list[dict[str, Any]]:
    with JOB.lock:
        if prefer_active and limit is not None:
            wanted = max(0, int(limit))
            selected: list[dict[str, Any]] = []
            seen: set[int] = set()
            for index in sorted(JOB.active_task_indices):
                card = JOB.tasks.get(index)
                if card is None:
                    continue
                selected.append(dict(card))
                seen.add(index)
                if len(selected) >= wanted:
                    return sorted(selected, key=lambda c: c["index"])
            for index in reversed(JOB.recent_task_indices):
                if index in seen:
                    continue
                card = JOB.tasks.get(index)
                if card is None:
                    continue
                selected.append(dict(card))
                seen.add(index)
                if len(selected) >= wanted:
                    break
            if len(selected) < wanted:
                for index in reversed(JOB.tasks):
                    if index in seen:
                        continue
                    card = JOB.tasks.get(index)
                    if card is None:
                        continue
                    selected.append(dict(card))
                    seen.add(index)
                    if len(selected) >= wanted:
                        break
            return sorted(selected, key=lambda c: c["index"])
        rows: list[dict[str, Any]] = []
        for card in JOB.tasks.values():
            rows.append(dict(card))
            if limit is not None and len(rows) >= max(0, int(limit)):
                break
        return sorted(rows, key=lambda c: c["index"])


def logs_after(after: int, limit: int | None = None) -> dict[str, Any]:
    with JOB.lock:
        selected = [entry for entry in JOB.logs if entry["seq"] > after]
        if limit is not None:
            selected = selected[-max(1, int(limit)):]
        items = [{**entry, "text": _clean_log_text(entry.get("text")),
                  "level": classify_log_level(entry.get("text"), entry.get("level")),
                  "source": classify_log_source(entry.get("text"), entry.get("source"))}
                 for entry in selected]
        return {"items": items, "seq": JOB.log_seq}


def save_last_job() -> None:
    with JOB.lock:
        if JOB.running:
            return
        data = {"job": JOB.snapshot(), "tasks": tasks_snapshot(limit=500), "logs": list(JOB.logs)}
    path = DATA_DIR / "last_registration_job.json"
    _write_json(path, data)
    path.chmod(0o600)


def restore_last_job() -> None:
    data = _read_json(DATA_DIR / "last_registration_job.json", {})
    if not isinstance(data, dict):
        return
    previous = data.get("job") or {}
    if not isinstance(previous, dict) or previous.get("running") or not previous.get("started_at"):
        return
    with JOB.lock:
        for key in ("started_at", "finished_at", "params", "total", "success", "failed", "skipped", "cancelled", "last_error", "log_seq"):
            if key in previous:
                setattr(JOB, key, previous[key])
        JOB.tasks = {int(row["index"]): row for row in data.get("tasks", [])[:500] if isinstance(row, dict) and str(row.get("index", "")).isdigit()}
        JOB.active_task_indices = {
            index for index, row in JOB.tasks.items()
            if row.get("status") in {"queued", "running"}
        }
        JOB.recent_task_indices = deque(
            (
                index for index, row in JOB.tasks.items()
                if row.get("status") in _TERMINAL | {"pending"}
            ),
            maxlen=MAX_RETAINED_JOB_TASKS,
        )
        JOB.pending_count = max(0, int(previous.get("pending") or 0))
        batch_traffic = previous.get("batch_traffic") if isinstance(previous.get("batch_traffic"), dict) else {}
        JOB.batch_traffic_total = max(0, int(batch_traffic.get("total_bytes") or 0))
        JOB.batch_traffic_count = max(0, int(batch_traffic.get("account_count") or 0))
        JOB.logs.extend({**entry, "text": _clean_log_text(entry.get("text")),
                         "level": classify_log_level(entry.get("text"), entry.get("level")),
                         "source": classify_log_source(entry.get("text"), entry.get("source"))}
                        for entry in data.get("logs", [])[-MAX_LOGS:] if isinstance(entry, dict))
    event = build_task_event()
    for card in tasks_snapshot():
        event(card["index"], card.get("status"), error=card.get("error") or "")


def reconcile_task_outcomes(eng=None) -> None:
    with JOB.lock:
        if JOB.running:
            return
        run = JOB.started_at
        pending = [
            dict(card)
            for card in JOB.tasks.values()
            if card.get("status") == "pending"
            or (
                card.get("status") == "failed"
                and str(card.get("error") or "").startswith((
                    "post_registration_security_pending:",
                    # Compatibility for the short-lived high-throughput
                    # rollout whose final validator still expected password
                    # and TOTP after a valid session had already been saved.
                    "protocol_registration_incomplete: 缺少 ",
                ))
            )
        ]
    if not pending:
        return
    eng = eng or engine_or_none()
    if not eng:
        return
    wanted_emails = {
        str(card.get("email") or "").strip().lower()
        for card in pending
        if str(card.get("email") or "").strip()
    }
    bounded_loader = eng.get("load_account_public_views_for_emails")
    rows = (
        bounded_loader(wanted_emails, eng["ACCOUNTS_FILE"])
        if callable(bounded_loader)
        else eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
    )
    accounts = {str(row.get("email") or "").lower(): row for row in rows}
    changed = False
    event = build_task_event()
    with JOB.lock:
        if JOB.running or JOB.started_at != run:
            return
        for card in pending:
            account = accounts.get(str(card.get("email") or "").lower()) or {}
            if account.get("registration_state") == "complete" and all(account.get(key) for key in ("has_access_token", "has_password", "has_totp")):
                event(card["index"], "success", error="", step="副线程补全已完成，密码、会话和二步验证均已保存")
                JOB.finished_at = now_iso()
                changed = True
            elif str(account.get("recovery_disposition") or "").lower() == "recycled":
                identity_recycled = bool(account.get("registration_identity_required")) or (
                    "identity_verification_required"
                    in str(account.get("recovery_error") or account.get("health_error") or "").lower()
                )
                event(
                    card["index"],
                    "failed",
                    error=(
                        "官方身份验证未通过，邮箱已移入回收站"
                        if identity_recycled
                        else "副线程补全未完成，邮箱已移入回收站"
                    ),
                    step=(
                        "官方身份验证未通过，已移入回收站并从待补全数量扣除"
                        if identity_recycled
                        else "副线程补全未完成，已移入回收站并从待补全数量扣除"
                    ),
                )
                JOB.finished_at = now_iso()
                changed = True
            elif (
                account.get("registration_state") == "security_pending"
                and account.get("has_access_token")
                and card.get("status") == "failed"
            ):
                event(
                    card["index"],
                    "pending",
                    error="",
                    step="账号和会话已建立；密码与 TOTP 已交副线程补全",
                )
                JOB.finished_at = now_iso()
                changed = True
        if changed:
            JOB.append_log(f"本批次结果已更新：成功 {JOB.success} 个，失败 {JOB.failed} 个，副线程补全 {JOB.snapshot()['pending']} 个")
    if changed:
        save_last_job()


def schedule_task_outcome_reconciliation(eng=None) -> None:
    """Reconcile old task cards off the latency-sensitive status request."""
    global _TASK_RECONCILE_RUNNING, _TASK_RECONCILE_UPDATED_AT
    current = time.monotonic()
    with _TASK_RECONCILE_LOCK:
        if _TASK_RECONCILE_RUNNING or current - _TASK_RECONCILE_UPDATED_AT < 5:
            return
        _TASK_RECONCILE_RUNNING = True

    def run() -> None:
        global _TASK_RECONCILE_RUNNING, _TASK_RECONCILE_UPDATED_AT
        try:
            reconcile_task_outcomes(eng)
        finally:
            with _TASK_RECONCILE_LOCK:
                _TASK_RECONCILE_RUNNING = False
                _TASK_RECONCILE_UPDATED_AT = time.monotonic()

    threading.Thread(
        target=run,
        name="status-task-reconcile",
        daemon=True,
    ).start()


# --------------------------------------------------------------------------
# 任务执行
# --------------------------------------------------------------------------


def _prepare_registration_mailbox_supply(
    params: dict[str, Any],
    group_id: str,
    *,
    target: int | None = None,
    target_getter=None,
) -> dict[str, Any]:
    """Refill only the live deficit for the next registration window."""
    from common.mailbox_cdk_supply import SupplyError

    manager = mailbox_cdk_supply()
    round_target = max(1, int(target or params.get("concurrency") or 1))
    blocked = False
    retryable = False
    retry_after = 0.0
    error_kind = ""
    refill_error = ""
    while True:
        if callable(target_getter):
            try:
                round_target = max(0, int(target_getter() or 0))
            except (TypeError, ValueError):
                round_target = 0
            if round_target <= 0:
                break
        while JOB.paused and not JOB.stop_requested and not JOB.drain_requested:
            time.sleep(0.25)
        if JOB.stop_requested:
            raise RuntimeError("任务已停止，CDK 已取出的邮箱会保留在邮箱池")
        if JOB.drain_requested:
            break
        cfg = effective_config()
        capacity = engine()["count_pool_capacity"](
            cfg.get("mail") or {}, provider_type="icloud_api",
        )
        available = int(capacity.get("available") or 0)
        if available >= round_target or not manager.can_refill():
            break
        JOB.append_log(
            f"[CDK取邮箱] 当前可用邮箱 {available} 个，"
            f"本轮目标 {round_target} 个，还缺 {round_target - available} 个，正在直连提取一张卡密"
        )
        try:
            manager.supply_one(
                group_id,
                stop_check=lambda: JOB.stop_requested or JOB.drain_requested,
            )
        except SupplyError as error:
            if error.kind == "invalid":
                continue
            if error.kind == "stopped" and JOB.drain_requested:
                break
            error_kind = str(error.kind or "pending")
            retryable = error_kind in {
                "pending", "busy", "deferred", "rate_limited", "service",
            }
            retry_after = max(0.0, float(getattr(error, "retry_after", 0) or 0))
            refill_error = str(error)
            if retryable:
                JOB.append_log(
                    f"[CDK取邮箱] 临时受阻 · {error}；主任务保持运行，稍后自动重试",
                    level="warning",
                )
            else:
                JOB.append_log(f"[CDK取邮箱] 自动补充暂停 · {error}", level="warning")
                blocked = True
            break

    cfg = effective_config()
    capacity = engine()["count_pool_capacity"](cfg.get("mail") or {}, provider_type="icloud_api")
    available = int(capacity.get("available") or 0)
    try:
        can_refill = False if blocked else manager.can_refill()
    except Exception:
        can_refill = False
    if round_target > 0 and available >= round_target:
        JOB.append_log(
            f"[CDK取邮箱] 本轮补充结束，可用邮箱 {available} 个，已达到并发目标 {round_target} 个",
            level="success",
        )
    return {
        "available": available,
        "pool_total": int(capacity.get("total") or 0),
        "target": round_target,
        "blocked": blocked,
        "retryable": retryable,
        "retry_after": retry_after,
        "error_kind": error_kind,
        "error": refill_error,
        "can_refill": bool(can_refill),
        "stopped": bool(JOB.stop_requested or JOB.drain_requested),
    }


def reconcile_pending_accounts() -> int:
    from account_recovery import reconcile_accounts
    eng = engine()
    return reconcile_accounts(effective_config(), ENGINE_ROOT, eng["ACCOUNTS_FILE"], resolve_group(None))


def schedule_pending_account_reconciliation() -> bool:
    """Run the expensive mailbox/account reconciliation off the job thread.

    A production mailbox catalogue can take minutes to read while recovery
    workers are updating its state.  Registration completion must not keep
    ``JOB.running`` true for that maintenance scan.  Requests made while a
    scan is active are coalesced into one later pass, so a new batch cannot
    start a second full-catalogue scan concurrently or lose its follow-up.
    """
    global _PENDING_ACCOUNT_RECONCILE_REQUESTED
    global _PENDING_ACCOUNT_RECONCILE_RUNNING

    with _PENDING_ACCOUNT_RECONCILE_LOCK:
        _PENDING_ACCOUNT_RECONCILE_REQUESTED = True
        if _PENDING_ACCOUNT_RECONCILE_RUNNING:
            return False
        _PENDING_ACCOUNT_RECONCILE_RUNNING = True

    def run() -> None:
        global _PENDING_ACCOUNT_RECONCILE_REQUESTED
        global _PENDING_ACCOUNT_RECONCILE_RUNNING

        while True:
            with _PENDING_ACCOUNT_RECONCILE_LOCK:
                if not _PENDING_ACCOUNT_RECONCILE_REQUESTED:
                    _PENDING_ACCOUNT_RECONCILE_RUNNING = False
                    return
                _PENDING_ACCOUNT_RECONCILE_REQUESTED = False
            try:
                added = reconcile_pending_accounts()
            except Exception as error:  # noqa: BLE001
                JOB.append_log(
                    f"待处理账号后台核对失败：{type(error).__name__}",
                    level="warning",
                    source="background",
                )
            else:
                if added:
                    JOB.append_log(
                        f"后台已保留 {added} 条待处理账号记录，请到账号库继续补全",
                        source="background",
                    )

    threading.Thread(
        target=run,
        name="pending-account-reconcile",
        daemon=True,
    ).start()
    return True


def _background_retry_mailbox_registration(
    email: str,
    provider_ref: str,
    issue_kind: str,
    *,
    stop_check,
    task_event,
) -> dict[str, Any]:
    """Retry exactly one reserved issue mailbox outside the foreground job."""
    from account_recovery import find_account
    from mailbox_panel import (
        MailboxRetryNoLongerPending,
        finish_icloud_registration_retry,
        prepare_icloud_registration_retry,
    )
    from proxy_util import is_proxy_transport_error

    eng = engine()
    if find_account(email, eng["ACCOUNTS_FILE"]):
        return {"success": False, "account_saved": True, "error": ""}
    if stop_check():
        return {"success": False, "account_saved": False, "cancelled": True, "error": ""}
    cfg = effective_config()
    try:
        resolved_ref = prepare_icloud_registration_retry(cfg, email, provider_ref, issue_kind)
    except MailboxRetryNoLongerPending:
        return {"success": False, "account_saved": bool(find_account(email, eng["ACCOUNTS_FILE"])),
                "no_attempt": True, "error": ""}
    cfg = effective_config()
    cfg.setdefault("mail", {})["_retry_reserved_email"] = email
    registration = cfg.setdefault("registration", {})
    registration["engine"] = "protocol"
    registration["protocol_enable_totp_after_register"] = True
    registration["_retry_exact_email"] = email
    last_error = ""

    def event(index, status=None, **fields):
        nonlocal last_error
        if fields.get("error"):
            last_error = str(fields["error"])
        if callable(task_event):
            task_event(index, status, **fields)

    async def run() -> list[dict[str, Any]]:
        return await eng["run_register"](
            cfg,
            total=1,
            concurrency=1,
            keep_on_fail=False,
            fixed_email=email,
            provider_type="icloud_api",
            stop_check=stop_check,
            pause_check=lambda: False,
            cancel_event=None,
            task_event=event,
            group_id=resolve_group(None),
        )

    # A rolling/unlimited run can create tens of thousands of full account
    # dictionaries.  Keeping every returned row alive until the job stops used
    # several gigabytes and forced the recovery pool down to only a few active
    # workers.  Retain rows only for the non-rolling compatibility branch;
    # rolling batches are counted and released as soon as each batch finishes.
    results: list[dict[str, Any]] = []
    failure: BaseException | None = None
    try:
        results = list(asyncio.run(run()) or [])
    except BaseException as error:  # preserve the issue bucket in every failure path
        failure = error
        last_error = last_error or f"{type(error).__name__}: {error}"
    account_saved = bool(find_account(email, eng["ACCOUNTS_FILE"]))
    success = bool(results)
    if not success and not account_saved:
        finish_icloud_registration_retry(
            effective_config(),
            email,
            resolved_ref,
            issue_kind,
            last_error or "background_registration_retry_failed",
        )
    retry_kind = ""
    failure_detail = last_error or (f"{type(failure).__name__}: {failure}" if failure is not None else "")
    if is_proxy_transport_error(failure_detail):
        retry_kind = "proxy_transport"
    elif any(marker in failure_detail.lower() for marker in (
        "registration_proxy_pool_unavailable",
        "pickup_service_unavailable",
        "当前代理已启用但没有可用线路",
        "代理已启用，但当前模式没有可用代理",
    )):
        retry_kind = "no_attempt"
    outcome = {
        "success": success,
        "account_saved": account_saved,
        "cancelled": bool(stop_check()),
        "error": last_error[:300],
    }
    if retry_kind:
        outcome.update(
            recovery_outcome=retry_kind,
            recovery_retry_kind=retry_kind,
        )
    return outcome


def _delete_mailbox_issues_now(
    *,
    only_emails: set[str] | None = None,
    active_email: str = "",
) -> dict[str, Any]:
    """Permanently remove review/verification/timeout mailboxes in one batch.

    Completed accounts are always protected.  If an affected address belongs
    to an unfinished account, the mailbox tombstone is committed first and
    only then is that exact account row removed.  Batching keeps one rollback
    snapshot for the whole cleanup instead of copying the multi-megabyte
    mailbox files once per address.
    """
    eng = engine()
    from common.account_store import delete_account_records, load_account_records_by_keys
    from mailbox_panel import act_on_mailbox_issues, confirmed_mailbox_cleanup_reason

    requested = {
        str(value or "").strip().lower()
        for value in (only_emails or set())
        if str(value or "").strip()
    }
    rows = _load_icloud_mailbox_rows()
    selected: dict[str, str] = {}
    for row in rows:
        for slot in [row, *(row.get("aliases") or [])]:
            if not isinstance(slot, dict):
                continue
            email = str(slot.get("email") or "").strip().lower()
            if not email or (requested and email not in requested):
                continue
            if not confirmed_mailbox_cleanup_reason(slot):
                continue
            if slot.get("deleted") or str(slot.get("state") or "") == "in_use":
                continue
            registration_state = str(slot.get("registration_state") or "unregistered").strip().lower()
            if (slot.get("account_saved") or slot.get("registered")) and registration_state == "complete":
                continue
            selected[email] = str(slot.get("provider_ref") or "")

    if not selected:
        return {
            "ok": True,
            "action": "delete",
            "deleted": 0,
            "account_deleted": 0,
            "skipped": 0,
            "changed_emails": [],
            "message": "没有经过确认、可安全删除的邮箱。",
        }

    bounded_loader = eng.get("load_account_public_views_for_emails")
    accounts = (
        bounded_loader(set(selected), eng["ACCOUNTS_FILE"])
        if callable(bounded_loader)
        else [
            row for row in eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
            if str(row.get("email") or "").strip().lower() in selected
        ]
    )
    account_by_email = {
        str(row.get("email") or "").strip().lower(): row
        for row in accounts
        if str(row.get("email") or "").strip()
    }
    complete_accounts = {
        email for email, row in account_by_email.items()
        if str(row.get("registration_state") or "complete").strip().lower() == "complete"
    }
    for email in complete_accounts:
        selected.pop(email, None)
    incomplete_accounts = set(account_by_email).intersection(selected)
    if not selected:
        return {
            "ok": True,
            "action": "delete",
            "deleted": 0,
            "account_deleted": 0,
            "skipped": len(complete_accounts),
            "changed_emails": [],
            "message": "异常邮箱均属于已注册完成账号，已保护账号和邮箱不删除。",
        }

    result = act_on_mailbox_issues(
        effective_config(),
        accounts,
        ENGINE_ROOT,
        action="delete",
        backup_root=DATA_DIR / "issue_action_backups",
        active_email=active_email,
        only_emails=set(selected),
        deletion_reason="mailbox_issue_auto_delete",
        include_all_selected=True,
        exhausted_account_emails=incomplete_accounts,
    )
    changed = {
        str(value or "").strip().lower()
        for value in (result.get("changed_emails") or [])
        if str(value or "").strip()
    }
    account_keys = [
        str(row.get("delete_key") or "").strip()
        for email, row in account_by_email.items()
        if email in changed and email in incomplete_accounts and str(row.get("delete_key") or "").strip()
    ]
    account_deleted = 0
    account_backup_path = ""
    if account_keys:
        backup_text = str(result.get("backup_path") or "").strip()
        if backup_text:
            backup_dir = Path(backup_text)
        else:
            backup_dir = DATA_DIR / "issue_action_backups" / (
                datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
                + "-" + secrets.token_hex(4)
            )
            backup_dir.mkdir(parents=True, mode=0o700)
        saved_accounts = load_account_records_by_keys(
            account_keys, path=Path(eng["ACCOUNTS_FILE"]),
        )
        account_backup = backup_dir / "unfinished_accounts.json"
        descriptor = os.open(
            account_backup,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o600,
        )
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(
                list(saved_accounts.values()), stream,
                ensure_ascii=False, indent=2,
            )
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(account_backup, 0o600)
        account_backup_path = str(account_backup)
        account_deleted, _remaining = delete_account_records(
            account_keys,
            include_records=False,
            path=Path(eng["ACCOUNTS_FILE"]),
        )

    global _MAILBOX_ROWS_CACHE, _MAILBOX_ROWS_CACHE_UPDATED_AT
    with _MAILBOX_ROWS_CACHE_LOCK:
        _MAILBOX_ROWS_CACHE = []
        _MAILBOX_ROWS_CACHE_UPDATED_AT = 0.0
    if IDLE_RECOVERY is not None and changed:
        reset_retries = getattr(IDLE_RECOVERY, "reset_mailbox_retries", None)
        if callable(reset_retries):
            reset_retries(changed)
        release_cache = getattr(IDLE_RECOVERY, "release_scan_cache", None)
        if callable(release_cache):
            release_cache()
        IDLE_RECOVERY.wake.set()

    result["account_deleted"] = int(account_deleted)
    result["account_backup_path"] = account_backup_path
    result["protected_complete_accounts"] = len(complete_accounts)
    result["message"] = (
        f"已永久删除 {int(result.get('deleted') or 0)} 个确认无效或已用且无账号的邮箱"
        f"；同步删除 {int(account_deleted)} 个未完成账号"
        f"；保护 {len(complete_accounts)} 个已注册完成账号。"
    )
    return result


_BACKGROUND_ISSUE_DELETE_LOCK = threading.Lock()
_BACKGROUND_ISSUE_RECENTLY_DELETED: dict[str, float] = {}


def _background_delete_retry_mailbox(email: str, provider_ref: str) -> dict[str, Any]:
    from account_recovery import find_account
    from common.account_activity import account_operation

    eng = engine()
    with account_operation(email, stop_check=lambda: False):
        if find_account(email, eng["ACCOUNTS_FILE"]):
            return {"deleted": 0, "account_saved": True}
        # Hundreds of already-rejected mailboxes can be due together. Running
        # one full catalogue scan and state-file rewrite per mailbox held every
        # recovery worker for minutes. Reuse the existing guarded batch action;
        # it rechecks each mailbox and protects completed accounts before any
        # tombstone or account deletion.
        with _BACKGROUND_ISSUE_DELETE_LOCK:
            if find_account(email, eng["ACCOUNTS_FILE"]):
                return {"deleted": 0, "account_saved": True}
            current = time.monotonic()
            expired = [
                address for address, stamp in _BACKGROUND_ISSUE_RECENTLY_DELETED.items()
                if current - stamp > 60
            ]
            for address in expired:
                _BACKGROUND_ISSUE_RECENTLY_DELETED.pop(address, None)
            target = str(email or "").strip().lower()
            if target in _BACKGROUND_ISSUE_RECENTLY_DELETED:
                return {"deleted": 1, "batch_already_deleted": True}
            batch = {target}
            due_batch = getattr(IDLE_RECOVERY, "due_issue_mailbox_deletion_emails", None)
            bounded_loader = eng.get("load_account_public_views_for_emails")
            if callable(due_batch) and callable(bounded_loader):
                batch.update(due_batch(target))
                # The automatic mailbox queue is for addresses without an
                # account. A stale retry entry must never bulk-delete an
                # established identity that appeared after the queue scan.
                existing = bounded_loader(batch, eng["ACCOUNTS_FILE"])
                batch.difference_update(
                    str(row.get("email") or "").strip().lower()
                    for row in existing if isinstance(row, dict)
                )
            if target not in batch:
                return {"deleted": 0, "account_saved": True}
            result = _delete_mailbox_issues_now(only_emails=batch)
            changed = {
                str(address or "").strip().lower()
                for address in (result.get("changed_emails") or [])
                if str(address or "").strip()
            }
            _BACKGROUND_ISSUE_RECENTLY_DELETED.update(
                {address: current for address in changed}
            )
            if changed:
                JOB.append_log(
                    f"异常邮箱批量清理 · 本批删除 {len(changed)} 个邮箱",
                    level="success",
                    source="background",
                )
            return {**result, "deleted": int(target in changed)}


def _background_recycle_exhausted_account(
    email: str,
    provider_ref: str = "",
    *,
    terminal_reason: str = "",
) -> dict[str, Any]:
    """Retire one mailbox and permanently delete its unfinished account.

    The mailbox is tombstoned first so it can never return to registration.
    Only after that durable step succeeds do we delete the exact account key;
    a mailbox failure leaves the account in the terminal-only retry path.
    """
    from account_recovery import find_account
    from common.account_activity import account_operation
    from common.account_store import account_delete_key, delete_account_records
    from common.mailbox_cdk_supply import SupplyError
    from mailbox_panel import probe_icloud_mailbox, recycle_exhausted_account_mailbox

    eng = engine()
    target = str(email or "").strip().lower()
    identity_terminal = (
        "identity_verification_required" in str(terminal_reason or "").lower()
    )
    mailbox_issue_terminal = (
        "mailbox_issue_auto_delete" in str(terminal_reason or "").lower()
    )
    with account_operation(target, stop_check=lambda: False):
        record = find_account(target, eng["ACCOUNTS_FILE"])
        record_exists = bool(record)
        if not record and not (identity_terminal or mailbox_issue_terminal):
            return {
                "recycled": False,
                "account_deleted": True,
                "already_deleted": True,
            }
        if not record:
            # The provider can demand identity verification immediately after
            # accepting the mailbox but before the first SQLite checkpoint.
            # Recycle only that mailbox; never fabricate an account record.
            record = {
                "email": target,
                "registration_state": "registration_incomplete",
                "provider_ref": str(provider_ref or ""),
            }
        if record_exists and str(record.get("registration_state") or "complete") == "complete":
            return {"recycled": False, "completed": True}
        attempts = int(record.get("secondary_recovery_attempts") or 0)
        if (
            not identity_terminal
            and not mailbox_issue_terminal
            and attempts < 3
            and record.get("recovery_disposition") != "recycle_pending"
        ):
            return {"recycled": False, "stale": True, "error": "补全次数尚未用尽"}
        cfg = effective_config()
        # Identity verification is an account verdict, not a damaged-mailbox
        # diagnosis.  Do not spend another pickup request or CDK replacement
        # before honoring the user's direct-recycle rule.
        probe = (
            {
                "reachable": False,
                "permanent": False,
                "provider_ref": str(provider_ref or ""),
            }
            if identity_terminal or mailbox_issue_terminal
            else probe_icloud_mailbox(cfg, target, provider_ref)
        )
        replacement_imported = False
        replacement_error = ""
        if probe.get("permanent"):
            # A definitively damaged pickup credential gets one immediate CDK
            # after-sale replacement attempt.  Failure to replace must not put
            # the exhausted account back into the OTP loop; the normal mailbox
            # supply worker can refill the pool independently.
            try:
                replacement = mailbox_cdk_supply().replace_unavailable(
                    target,
                    str(record.get("mailbox_group_id") or record.get("group_id") or resolve_group(None)),
                    stop_check=lambda: False,
                )
                replacement_imported = bool(
                    isinstance(replacement, dict) and replacement.get("ok")
                )
                if not replacement_imported:
                    replacement_error = str(
                        (replacement or {}).get("message")
                        if isinstance(replacement, dict)
                        else "CDK 取号站未确认换新"
                    )[:300]
            except SupplyError as error:
                replacement_error = f"CDK 换新暂未完成：{error}"[:300]

        bounded_loader = eng.get("load_account_public_views_for_emails")
        accounts = (
            bounded_loader({target}, eng["ACCOUNTS_FILE"])
            if callable(bounded_loader)
            else eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
        )
        retired = recycle_exhausted_account_mailbox(
            cfg,
            accounts,
            ENGINE_ROOT,
            email=target,
            backup_root=DATA_DIR / "issue_action_backups",
            provider_ref=str(probe.get("provider_ref") or provider_ref),
            deletion_reason=(
                "identity_verification_required"
                if identity_terminal
                else "mailbox_issue_auto_delete"
                if mailbox_issue_terminal
                else "secondary_recovery_exhausted_after_3"
            ),
        )
        account_deleted = False
        deleted_account_count = 0
        if retired.get("recycled"):
            latest = find_account(target, eng["ACCOUNTS_FILE"])
            if latest and str(latest.get("registration_state") or "") == "complete":
                return {
                    **retired,
                    "recycled": False,
                    "completed": True,
                    "account_deleted": False,
                }
            if latest:
                deleted_account_count, _remaining = delete_account_records(
                    [account_delete_key(latest)],
                    include_records=False,
                    path=Path(eng["ACCOUNTS_FILE"]),
                )
                account_deleted = bool(deleted_account_count)
                if not account_deleted:
                    account_deleted = not bool(
                        find_account(target, eng["ACCOUNTS_FILE"])
                    )
            else:
                account_deleted = True
        return {
            **retired,
            "recycled": False,
            "account_deleted": account_deleted,
            "deleted_account_count": int(deleted_account_count),
            "mailbox_healthy": bool(probe.get("reachable")),
            "mailbox_permanently_unavailable": bool(probe.get("permanent")),
            "replacement_imported": replacement_imported,
            "replacement_error": replacement_error,
        }


_IDENTITY_RECYCLE_LOCK = threading.Lock()
_IDENTITY_RECYCLE_ACTIVE: set[str] = set()


def _official_identity_verification_required(error: Any) -> bool:
    text = str(error or "").strip().lower()
    return any(marker in text for marker in (
        "registration_identity_verification_required",
        "identity_verification_required",
    ))


def _mark_identity_verification_deleted_task(email: str) -> None:
    """Update the terminal task card after local deletion is confirmed."""
    target = str(email or "").strip().lower()
    with JOB.lock:
        indices = [
            index for index, card in JOB.tasks.items()
            if str(card.get("email") or "").strip().lower() == target
            and str(card.get("status") or "") == "failed"
            and _official_identity_verification_required(card.get("error"))
        ]
    event = build_task_event()
    for index in indices:
        event(
            index, "failed", email=target,
            step="官方要求身份验证；邮箱与未完成账号已永久删除",
        )


def _schedule_identity_verification_recycle(
    email: str,
    error: Any,
    provider_ref: str = "",
) -> bool:
    """Move an explicitly identity-gated registration out of recovery once."""
    target = str(email or "").strip().lower()
    reason = str(error or "")[:300]
    if not target or not _official_identity_verification_required(reason):
        return False
    with _IDENTITY_RECYCLE_LOCK:
        if target in _IDENTITY_RECYCLE_ACTIVE:
            return False
        _IDENTITY_RECYCLE_ACTIVE.add(target)

    def run() -> None:
        try:
            result = _background_recycle_exhausted_account(
                target,
                str(provider_ref or ""),
                terminal_reason=reason,
            )
            if result.get("account_deleted"):
                sync_foreground_recovery_outcome(target, "deleted")
                _mark_identity_verification_deleted_task(target)
                JOB.append_log(
                    f"官方身份验证未通过 · {target} · 账号已永久删除",
                    level="warning",
                    source="background",
                )
            elif not result.get("completed"):
                JOB.append_log(
                    f"官方身份验证未通过 · {target} · 永久删除暂未完成，将由安全队列重试",
                    level="warning",
                    source="background",
                )
        except Exception as recycle_error:  # noqa: BLE001
            JOB.append_log(
                f"官方身份验证未通过 · {target} · 回收动作异常：{type(recycle_error).__name__}",
                level="error",
                source="background",
            )
        finally:
            with _IDENTITY_RECYCLE_LOCK:
                _IDENTITY_RECYCLE_ACTIVE.discard(target)

    threading.Thread(
        target=run,
        name="identity-verification-recycle",
        daemon=True,
    ).start()
    return True


def foreground_account_emails() -> set[str]:
    """Keep unfinished foreground operations out of the background queue."""
    with JOB.lock:
        if not JOB.running:
            return set()
        emails = {
            str(card.get("email") or "").strip().lower()
            for card in JOB.tasks.values()
            if card.get("status") not in _TERMINAL | {"pending"}
        }
        if JOB.params.get("email"):
            emails.add(str(JOB.params["email"]).strip().lower())
        return emails - {""}


def sync_foreground_recovery_outcome(email: str, outcome: str) -> None:
    """Replace cumulative foreground pending cards with live recovery outcomes."""
    target = str(email or "").strip().lower()
    normalized = str(outcome or "").strip().lower()
    if not target or normalized not in {"complete", "recycled", "deleted"}:
        return
    with JOB.lock:
        indices = [
            index
            for index, card in JOB.tasks.items()
            if str(card.get("status") or "") == "pending"
            and str(card.get("email") or "").strip().lower() == target
        ]
    if not indices:
        return
    event = build_task_event()
    for index in indices:
        if normalized == "complete":
            event(
                index,
                "success",
                email=target,
                error="",
                step="副线程补全完成，已从待补全数量扣除",
            )
        else:
            event(
                index,
                "failed",
                email=target,
                error=(
                    "副线程补全次数已用尽，账号已永久删除"
                    if normalized == "deleted"
                    else "副线程补全次数已用尽，邮箱已移入回收站"
                ),
                step=(
                    "副线程补全未完成，账号已永久删除并从待补全数量扣除"
                    if normalized == "deleted"
                    else "副线程补全未完成，已移入回收站并从待补全数量扣除"
                ),
            )
    # The recovery callback can finish after the registration thread has
    # already persisted its terminal snapshot during service shutdown.  Save
    # the corrected counters/cards here as well so a restart cannot resurrect
    # an old pending item.  While a foreground batch is still running,
    # ``save_last_job`` intentionally no-ops and the job's own final save wins.
    save_last_job()


def _run_job_thread(params: dict[str, Any]) -> None:
    original = sys.stdout
    sys.stdout = LogStream(original)  # type: ignore[assignment]
    try:
        asyncio.run(_run_job_async(params))
    except BaseException as exc:  # noqa: BLE001 - 任何异常都要落到面板上
        with JOB.lock:
            JOB.last_error = f"{type(exc).__name__}: {exc}"[:400]
        JOB.append_log(f"任务异常终止：{type(exc).__name__}: {exc}")
        traceback.print_exc()
    finally:
        try:
            sys.stdout.flush()
        except Exception:
            pass
        sys.stdout = original  # type: ignore[assignment]
        with JOB.lock:
            dispatch_controller = JOB.dispatch_controller
            mailbox_supply_wakeup = JOB.mailbox_supply_wakeup
            JOB.dispatch_controller = None
            JOB.concurrency_wakeup = None
            JOB.mailbox_supply_wakeup = None
            JOB.loop = None
        if mailbox_supply_wakeup is not None:
            mailbox_supply_wakeup.set()
        if dispatch_controller is not None:
            try:
                dispatch_controller.close()
            except Exception:
                pass
        with JOB.lock:
            drained = JOB.drain_requested and not JOB.stop_requested
            JOB.running = False
            JOB.paused = False
            JOB.finished_at = now_iso()
            JOB.append_log("现有主线程任务已完成，注册已停止" if drained else "任务已结束")
            # Persist the completed job before releasing the lock so a new
            # registration cannot reset the shared card between these steps.
            save_last_job()
        # Rebuilding mailbox/account views can wait on the live mailbox state
        # lock and scan a large catalogue.  It is maintenance, not part of the
        # registration stop boundary, so keep it single-flight in the
        # background instead of leaving the button at “正在停止”.
        schedule_pending_account_reconciliation()
        try:
            from common.memory_release import release_process_memory

            release_process_memory()
        except Exception:
            pass


async def _run_job_async(params: dict[str, Any]) -> None:
    # Each batch owns a fresh asyncio loop. Its synchronous protocol workers
    # need their own capacity instead of asyncio's small default executor.
    asyncio.get_running_loop().set_default_executor(
        ThreadPoolExecutor(max_workers=MAX_CONCURRENCY, thread_name_prefix="registration")
    )
    eng = engine()
    cfg = effective_config()

    if IDLE_RECOVERY is not None and not IDLE_RECOVERY.snapshot().get("parallel_with_registration"):
        if IDLE_RECOVERY.snapshot()["active"]:
            JOB.append_log("注册任务优先：正在保存并暂停副线程补全，待当前请求退出后开始")
        if not await asyncio.to_thread(
            IDLE_RECOVERY.wait_for_idle,
            lambda: JOB.stop_requested or JOB.drain_requested,
        ):
            return

    if params.get("operation") == "recovery":
        from account_recovery import recover_account
        if JOB.drain_requested:
            return
        JOB.append_log(f"继续补全原账号：{params['email']}")
        await asyncio.to_thread(recover_account, cfg, params["email"], eng["ACCOUNTS_FILE"],
            stop_check=lambda: JOB.stop_requested,
            pause_check=lambda: JOB.paused and not JOB.drain_requested,
            task_event=build_task_event())
        return

    engine_name = str(params.get("engine") or "").strip().lower()

    def registration_config() -> dict[str, Any]:
        current = effective_config()
        if engine_name:
            current.setdefault("registration", {})["engine"] = engine_name
        # A panel signup is complete only after its security fields are confirmed.
        current.setdefault("registration", {})["protocol_enable_totp_after_register"] = True
        # A registration slot owns the complete normal lifecycle. Background
        # recovery is reserved for exceptional interrupted rows, otherwise a
        # fast signup burst can create an unbounded password/TOTP backlog.
        current["registration"]["protocol_defer_security_after_account_created"] = False
        return current

    cfg = registration_config()

    mail_type = str(params.get("mail_type") or "auto").strip() or "auto"
    provider = None if mail_type in {"auto", "any", "all"} else mail_type

    group_id = await asyncio.to_thread(resolve_group, params.get("group_name"))
    cancel_event = asyncio.Event()
    concurrency_wakeup = asyncio.Event()
    mailbox_wakeup = asyncio.Event()
    quantity_mode = str(params.get("quantity_mode") or "fixed")
    requested_total = max(
        1,
        int(params.get("_requested_total") or params.get("total") or 1),
    )
    # Every mode uses the rolling dispatcher. This keeps concurrency live and
    # lets the mailbox monitor replenish stock without ever blocking or doing
    # supplier work inside the main registration coroutine.
    # Every registration run uses the rolling dispatcher. This guarantees that
    # the dedicated mailbox monitor starts with the registration job even when
    # CDK refill is currently disabled; the main coroutine only consumes stock.
    rolling_refill = True
    from common.registration_concurrency import (
        DISPATCH_CONTROLLER,
        DynamicRegistrationController,
    )

    with JOB.lock:
        JOB.cancel_event = cancel_event
        JOB.loop = asyncio.get_running_loop()
        JOB.concurrency_wakeup = concurrency_wakeup
        initial_concurrency = JOB.current_concurrency()
        JOB.total = (
            requested_total
            if quantity_mode == "fixed"
            else (0 if rolling_refill else int(params.get("total") or 1))
        )
    dispatch_controller = DynamicRegistrationController(
        initial_concurrency,
        maximum=MAX_CONCURRENCY,
        stop_check=lambda: JOB.stop_requested or JOB.drain_requested,
        pause_check=lambda: JOB.paused and not JOB.drain_requested,
    )
    DISPATCH_CONTROLLER.set(dispatch_controller)
    with JOB.lock:
        JOB.dispatch_controller = dispatch_controller

    def current_concurrency() -> int:
        return dispatch_controller.get_requested()

    def mailbox_backpressure_enabled() -> bool:
        if quantity_mode != "unlimited":
            return False
        with JOB.lock:
            return bool(JOB.params.get("cdk_auto_refill", True))

    JOB.append_log(
        f"启动注册：数量={'无限' if quantity_mode == 'unlimited' else params.get('total')} "
        f"并发={initial_concurrency} "
        f"引擎={engine_name or '配置默认'} 邮箱类型={mail_type} "
        f"分组={params.get('group_name') or '默认分组'}"
    )

    async def run_batch(
        batch_total: int,
        index_offset: int,
        *,
        lifecycle_event=None,
        drain_queued: bool = True,
    ) -> list[dict[str, Any]]:
        current_cfg = registration_config()

        base_event = build_task_event(index_offset)

        def event(local_index, status=None, **fields):
            identity_error = str(fields.get("error") or "")
            identity_email = str(fields.get("email") or "").strip().lower()
            if _official_identity_verification_required(identity_error):
                status = "failed"
                fields["step"] = "官方要求身份验证，立即删除邮箱与未完成账号"
                if identity_email:
                    _schedule_identity_verification_recycle(
                        identity_email,
                        identity_error,
                        str(fields.get("provider_ref") or ""),
                    )
            base_event(local_index, status, **fields)
            if callable(lifecycle_event):
                try:
                    global_index = int(local_index) + max(0, int(index_offset))
                except (TypeError, ValueError):
                    return
                lifecycle_event(global_index, status, dict(fields))

        waiting_for_pickup = False
        pickup_resumed = False
        try:
            while not (JOB.stop_requested or JOB.drain_requested or cancel_event.is_set()):
                try:
                    registration_runner = eng["run_register"]
                    native_arguments = {}
                    if os.environ.get("RUST_REGISTRATION_NATIVE_ENABLE") == "1":
                        from common.rust_registration_bridge import run_register_native
                        registration_runner = run_register_native
                        native_arguments = {"root": APP_ROOT, "task_index_offset": index_offset}
                    result = await registration_runner(
                        current_cfg,
                        total=batch_total,
                        # Keep the engine's physical semaphore open to the batch size.
                        # The shared controller applies the live user-selected limit.
                        concurrency=min(MAX_CONCURRENCY, batch_total),
                        keep_on_fail=bool(params.get("keep_on_fail")),
                        fixed_email=(str(params.get("email") or "").strip() or None),
                        provider_type=provider,
                        stop_check=lambda: JOB.stop_requested,
                        drain_check=(lambda: JOB.drain_requested) if drain_queued else None,
                        pause_check=lambda: JOB.paused and not JOB.drain_requested,
                        cancel_event=cancel_event,
                        task_event=event,
                        group_id=group_id,
                        mailbox_wait_check=mailbox_backpressure_enabled,
                        mailbox_wakeup=mailbox_wakeup,
                        **native_arguments,
                    )
                    pickup_resumed = waiting_for_pickup
                    return list(result or [])
                except RuntimeError as error:
                    if (quantity_mode != "unlimited"
                            or not str(error).startswith("pickup_service_unavailable:")):
                        raise
                    retry_seconds = REGISTRATION_PICKUP_RETRY_SECONDS
                    with JOB.lock:
                        new_waiter = not waiting_for_pickup
                        if not waiting_for_pickup:
                            waiting_for_pickup = True
                            JOB.params["pickup_waiters"] = int(JOB.params.get("pickup_waiters") or 0) + 1
                            JOB.params["pickup_waiting_slots"] = int(JOB.params.get("pickup_waiting_slots") or 0) + batch_total
                        first_waiter = new_waiter and JOB.params["pickup_waiters"] == 1
                        JOB.params["pickup_wait_reason"] = "取件来源暂时无响应，注册已等待自动重试"
                        JOB.params["pickup_retry_at"] = time.time() + retry_seconds
                    if first_waiter:
                        JOB.append_log(
                            f"[取件保护] 取件来源暂时无响应；无限注册保留任务，{retry_seconds:g} 秒后自动复查",
                            level="warning",
                        )
                    # The preflight has not claimed an inbox or sent a signup.
                    # Check stop/drain every five seconds so the user can still
                    # stop an unlimited run promptly during a supplier outage.
                    deadline = time.monotonic() + retry_seconds
                    while time.monotonic() < deadline:
                        if JOB.stop_requested or JOB.drain_requested or cancel_event.is_set():
                            return []
                        await asyncio.sleep(min(5.0, deadline - time.monotonic()))
            return []
        finally:
            if waiting_for_pickup:
                with JOB.lock:
                    remaining = max(0, int(JOB.params.get("pickup_waiters") or 0) - 1)
                    if remaining:
                        JOB.params["pickup_waiters"] = remaining
                    else:
                        JOB.params.pop("pickup_waiters", None)
                        JOB.params.pop("pickup_wait_reason", None)
                        JOB.params.pop("pickup_retry_at", None)
                    waiting_slots = max(0, int(JOB.params.get("pickup_waiting_slots") or 0) - batch_total)
                    if waiting_slots:
                        JOB.params["pickup_waiting_slots"] = waiting_slots
                    else:
                        JOB.params.pop("pickup_waiting_slots", None)
                if pickup_resumed and not remaining and not (JOB.stop_requested or JOB.drain_requested):
                    JOB.append_log("[取件保护] 取件来源已恢复，继续无限注册")

    results: list[dict[str, Any]] = []
    completed_result_count = 0
    scheduled = 0
    supply_blocked = False
    supply_error = ""

    if not rolling_refill:
        batch_total = int(params.get("total") or 1)
        if not JOB.stop_requested and not JOB.drain_requested:
            results.extend(await run_batch(batch_total, 0))
            scheduled = batch_total
    else:
        # CDK-backed fixed and unlimited modes share one rolling window.  The
        # live controller target may change while the job is running: raising
        # it fills the new deficit immediately; lowering it never cancels work
        # that already owns a slot and only suppresses future refill.
        loop = asyncio.get_running_loop()
        completion_queue: asyncio.Queue[tuple[int, str | None, dict[str, Any]]] = asyncio.Queue()
        active_indices: set[int] = set()
        terminal_indices: set[int] = set()
        pending_allocations: set[int] = set()
        allocation_events: dict[int, asyncio.Event] = {}
        batch_tasks: set[asyncio.Task] = set()
        batch_errors: list[BaseException] = []
        pickup_no_success_guard_enabled = bool(
            str(cfg.get("registration", {}).get("engine") or "protocol").lower()
            == "protocol"
            and mail_type in {"auto", "any", "all", "icloud_api"}
            and (quantity_mode == "unlimited" or requested_total > 10)
        )
        consecutive_no_success = 0

        def pickup_admission_target() -> int:
            # Respect the live user setting. Mailbox stock and the existing
            # pickup preflight still prevent work from starting without an
            # inbox that can receive a verification code.
            return max(1, min(MAX_CONCURRENCY, current_concurrency()))

        supply_retryable = False
        supply_retry_not_before = 0.0
        supply_retry_failures = 0
        supply_can_refill = bool(params.get("_mailbox_cdk_refill"))
        mailbox_supply_thread: threading.Thread | None = None
        mailbox_supply_stop = threading.Event()
        mailbox_supply_wakeup = threading.Event()
        with JOB.lock:
            JOB.mailbox_supply_wakeup = mailbox_supply_wakeup

        def cdk_auto_refill_enabled() -> bool:
            with JOB.lock:
                return bool(JOB.params.get("cdk_auto_refill", True))

        def current_mailbox_reserve_target() -> int:
            # Fixed jobs need stock only for tasks not yet dispatched. Once
            # all requested slots are running, another reserve would redeem
            # CDKs that this job can never consume.
            target = pickup_admission_target()
            if quantity_mode == "fixed":
                with JOB.lock:
                    remaining = max(0, requested_total - scheduled)
                return min(target, remaining)
            return target

        def set_supply_state(state: str, message: str = "", retry_after: float = 0.0) -> None:
            with JOB.lock:
                JOB.params["mailbox_supply_state"] = state
                JOB.params["mailbox_supply_message"] = str(message or "")[:300]
                if quantity_mode == "unlimited":
                    JOB.params["mailbox_reserve_target"] = (
                        current_mailbox_reserve_target()
                    )
                if retry_after > 0:
                    JOB.params["mailbox_supply_retry_at"] = time.time() + retry_after
                else:
                    JOB.params.pop("mailbox_supply_retry_at", None)

        def lifecycle(global_index: int, status: str | None, fields: dict[str, Any]) -> None:
            def deliver() -> None:
                event = allocation_events.get(global_index)
                step_text = str(fields.get("step") or "")
                if event is not None and (
                    "邮箱创建完成" in step_text or status in _TERMINAL
                ):
                    pending_allocations.discard(global_index)
                    event.set()
                if status in _TERMINAL:
                    completion_queue.put_nowait((global_index, status, fields))
                if cdk_auto_refill_enabled():
                    after_sale_candidate = _mailbox_after_sale_candidate(fields)
                    if after_sale_candidate is not None:
                        email, detail = after_sale_candidate
                        after_sale = MAILBOX_AFTER_SALE
                        newly_enqueued = bool(
                            after_sale
                            and after_sale.enqueue(
                                email,
                                str(fields.get("group_id") or group_id),
                                detail[:300],
                            )
                        )
                        if newly_enqueued:
                            JOB.append_log(
                                f"[CDK换新] {email} 已进入取号站售后核对队列",
                            )

            try:
                on_dispatch_loop = asyncio.get_running_loop() is loop
            except RuntimeError:
                on_dispatch_loop = False
            if on_dispatch_loop:
                deliver()
            else:
                loop.call_soon_threadsafe(deliver)

        def live_deficit() -> int:
            if JOB.stop_requested or JOB.drain_requested or JOB.paused or batch_errors:
                return 0
            requested = pickup_admission_target()
            deficit = max(0, requested - len(active_indices))
            if quantity_mode == "fixed":
                deficit = min(deficit, max(0, requested_total - scheduled))
            return deficit

        def maintain_registration_mailbox_reserve() -> None:
            """Dedicated OS thread that monitors and replenishes mailbox stock."""
            nonlocal supply_blocked, supply_error, supply_retryable
            nonlocal supply_retry_not_before, supply_retry_failures, supply_can_refill
            from common.mailbox_cdk_supply import SupplyError

            def stopping() -> bool:
                return bool(
                    mailbox_supply_stop.is_set()
                    or not JOB.running
                    or JOB.stop_requested
                )

            def wait_for_wakeup(seconds: float) -> bool:
                mailbox_supply_wakeup.wait(timeout=max(0.0, float(seconds)))
                mailbox_supply_wakeup.clear()
                return stopping()

            def wake_registration() -> None:
                _wake_registration_dispatch(loop, mailbox_wakeup)
                _wake_registration_dispatch(loop, concurrency_wakeup)

            with JOB.lock:
                JOB.params["mailbox_supply_thread_running"] = True
            set_supply_state("starting")
            try:
                manager = mailbox_cdk_supply()
                # Give the dispatcher the first read of existing inventory.
                # This also avoids redeeming a CDK for a job that immediately
                # receives a graceful-stop request after its first slots start.
                if wait_for_wakeup(0.1):
                    return
                while not stopping():
                    if not cdk_auto_refill_enabled():
                        supply_can_refill = False
                        set_supply_state("disabled")
                        wait_for_wakeup(0.5)
                        continue

                    if JOB.drain_requested:
                        set_supply_state(
                            "draining",
                            "已停止注册派发；售后换新由独立持久化队列继续处理",
                        )
                        wait_for_wakeup(0.5)
                        continue

                    reserve = current_mailbox_reserve_target()
                    capacity_counter = eng.get("count_pool_capacity")
                    if not callable(capacity_counter):
                        # Lightweight embedded/test engines may not expose a
                        # pool counter. They can still register normally; the
                        # monitor remains alive but must not invent a shortage.
                        set_supply_state("ready")
                        wait_for_wakeup(0.25)
                        continue
                    try:
                        latest_cfg = effective_config()
                        capacity = capacity_counter(
                            latest_cfg.get("mail") or {},
                            provider_type="icloud_api",
                        )
                    except Exception as error:  # noqa: BLE001
                        supply_retryable = True
                        supply_retry_failures += 1
                        delay = min(
                            MAILBOX_SUPPLY_RETRY_MAX_SECONDS,
                            MAILBOX_SUPPLY_RETRY_BASE_SECONDS
                            * (2 ** min(5, supply_retry_failures - 1)),
                        )
                        supply_retry_not_before = time.monotonic() + delay
                        supply_error = f"邮箱库存暂时无法读取：{type(error).__name__}"
                        set_supply_state("retry_wait", supply_error, delay)
                        wait_for_wakeup(min(delay, 5.0))
                        continue
                    raw_available = int(capacity.get("available") or 0)
                    # Planned-but-not-yet-allocated tasks are not free stock.
                    available = max(0, raw_available - len(pending_allocations))
                    # The dispatcher can fill its final slots while the pool
                    # snapshot is being built.  Do not redeem a CDK against
                    # the reserve target captured before that dispatch.
                    reserve = current_mailbox_reserve_target()
                    with JOB.lock:
                        JOB.params["mailbox_reserve_available"] = available
                        JOB.params["mailbox_pool_available"] = raw_available
                        JOB.params["mailbox_reserve_target"] = reserve
                    if available >= reserve:
                        supply_blocked = False
                        supply_retryable = False
                        supply_retry_not_before = 0.0
                        supply_retry_failures = 0
                        supply_error = ""
                        set_supply_state("ready")
                        wait_for_wakeup(0.25)
                        continue

                    try:
                        snapshot = manager.snapshot()
                        if not isinstance(snapshot, dict):
                            can_refill = bool(manager.can_refill())
                            snapshot = {
                                "enabled": can_refill,
                                "ready": 1 if can_refill else 0,
                                "pending": 0,
                            }
                        supply_can_refill = bool(snapshot.get("enabled")) and bool(
                            snapshot.get("ready") or snapshot.get("pending")
                        )
                    except Exception as error:  # noqa: BLE001
                        supply_blocked = False
                        supply_retryable = True
                        supply_retry_failures += 1
                        delay = min(
                            MAILBOX_SUPPLY_RETRY_MAX_SECONDS,
                            MAILBOX_SUPPLY_RETRY_BASE_SECONDS
                            * (2 ** min(5, supply_retry_failures - 1)),
                        )
                        supply_retry_not_before = time.monotonic() + delay
                        supply_error = f"CDK 记录暂时无法读取：{type(error).__name__}"
                        set_supply_state("retry_wait", supply_error, delay)
                        wait_for_wakeup(min(delay, 5.0))
                        continue
                    reserve = current_mailbox_reserve_target()
                    available = max(0, raw_available - len(pending_allocations))
                    with JOB.lock:
                        JOB.params["mailbox_reserve_available"] = available
                        JOB.params["mailbox_reserve_target"] = reserve
                    if available >= reserve:
                        supply_blocked = False
                        supply_retryable = False
                        supply_retry_not_before = 0.0
                        supply_retry_failures = 0
                        supply_error = ""
                        set_supply_state("ready")
                        wait_for_wakeup(0.25)
                        continue
                    if not supply_can_refill:
                        set_supply_state("empty", "没有待用 CDK")
                        wait_for_wakeup(2.0)
                        continue

                    ready_cards = int(snapshot.get("ready") or 0)
                    pending_cards = int(snapshot.get("pending") or 0)
                    deficit = max(1, reserve - available)
                    # The supplier exposes a batch endpoint (up to 20 cards).
                    # One batch request is both faster and less likely to hit
                    # HTTP 429 than several simultaneous status requests.
                    batch_size = min(20, deficit, ready_cards) if not pending_cards else 1
                    worker_count = 1
                    with JOB.lock:
                        JOB.params["mailbox_supply_workers"] = worker_count
                        JOB.params["mailbox_supply_batch_size"] = batch_size

                    remaining = supply_retry_not_before - time.monotonic()
                    if remaining > 0:
                        wait_for_wakeup(min(0.5, remaining))
                        continue

                    set_supply_state(
                        "refilling",
                        f"智能批量补货中：本批 {batch_size} 张 CDK，库存 {available}/{reserve}",
                    )
                    JOB.append_log(
                        f"[邮箱线程] 可用库存 {available}/{reserve}，"
                        f"正在批量核对并补充 {batch_size} 张 CDK",
                    )
                    try:
                        result = (
                            manager.supply_many(
                                group_id,
                                limit=batch_size,
                                stop_check=stopping,
                            )
                            if batch_size >= 2
                            else manager.supply_one(group_id, stop_check=stopping)
                        )
                        JOB.append_log(
                            f"[邮箱线程] 本轮已新增 {int((result or {}).get('added') or 0)} 个邮箱",
                            level="success",
                        )
                    except SupplyError as error:
                        if error.kind == "invalid":
                            continue
                        if error.kind == "manual_review":
                            JOB.append_log(
                                f"[邮箱线程] 已保留需人工核对的卡密，继续使用下一张 CDK：{error}",
                                level="warning",
                            )
                            continue
                        if error.kind == "stopped" and stopping():
                            return
                        error_kind = str(error.kind or "pending")
                        retryable = error_kind in {
                            "pending", "busy", "deferred", "rate_limited", "service",
                        }
                        supply_error = str(error)
                        if not retryable:
                            supply_blocked = True
                            supply_retryable = False
                            set_supply_state("blocked", supply_error)
                            JOB.append_log(f"[邮箱线程] 补邮箱已暂停 · {error}", level="warning")
                            wait_for_wakeup(10.0)
                            continue
                        supply_retryable = True
                        supply_retry_failures += 1
                        requested_delay = max(0.0, float(getattr(error, "retry_after", 0) or 0))
                        exponential_delay = min(
                            MAILBOX_SUPPLY_RETRY_MAX_SECONDS,
                            MAILBOX_SUPPLY_RETRY_BASE_SECONDS
                            * (2 ** min(5, supply_retry_failures - 1)),
                        )
                        delay = max(requested_delay, exponential_delay)
                        supply_retry_not_before = time.monotonic() + delay
                        set_supply_state("retry_wait", supply_error, delay)
                        JOB.append_log(
                            f"[邮箱线程] 临时受阻，{delay:g} 秒后自动重试；注册主线程继续运行",
                            level="warning",
                        )
                    else:
                        supply_blocked = False
                        supply_retryable = False
                        supply_retry_not_before = 0.0
                        supply_retry_failures = 0
                        supply_error = ""
                        set_supply_state("ready")
                        wake_registration()
                        wait_for_wakeup(0.05)
            except Exception as error:  # noqa: BLE001
                supply_blocked = False
                supply_retryable = True
                supply_error = f"邮箱线程异常：{type(error).__name__}"
                set_supply_state("error", supply_error, 5.0)
                JOB.append_log(supply_error, level="error")
            finally:
                with JOB.lock:
                    JOB.params["mailbox_supply_thread_running"] = False

        async def launch(batch_total: int) -> bool:
            nonlocal scheduled
            batch_total = min(max(0, int(batch_total)), live_deficit())
            if batch_total <= 0:
                return False
            # The API sets drain_requested under this same lock.  Whichever
            # side wins the lock defines the boundary: a reserved batch is an
            # already-dispatched task and is allowed to finish; anything after
            # the drain request is rejected here.
            with JOB.lock:
                if JOB.stop_requested or JOB.drain_requested:
                    return False
                index_offset = scheduled
                indices = set(range(index_offset + 1, index_offset + batch_total + 1))
                scheduled += batch_total
                if quantity_mode == "unlimited":
                    JOB.total = scheduled
                JOB.params["_scheduled_total"] = scheduled
            active_indices.update(indices)
            pending_allocations.update(indices)
            with JOB.lock:
                JOB.params["registration_active_slots"] = len(active_indices)
            for index in indices:
                allocation_events[index] = asyncio.Event()
            JOB.append_log(
                f"[滚动注册] 第 {index_offset + 1}-{scheduled} 个任务已就绪 "
                f"· 当前窗口={len(active_indices)}/{current_concurrency()}"
            )

            async def execute() -> None:
                nonlocal completed_result_count
                try:
                    batch_results = await run_batch(
                        batch_total,
                        index_offset,
                        lifecycle_event=lifecycle,
                        drain_queued=False,
                    )
                    completed_result_count += len(batch_results)
                    # Drop references to tokens, cookies, fingerprints and
                    # response metadata immediately after the counters/events
                    # have consumed this batch.
                    batch_results.clear()
                except BaseException as error:  # noqa: BLE001
                    batch_errors.append(error)
                finally:
                    # Drain terminal callbacks queued by worker threads before
                    # adding fallback completions. Otherwise a fast batch can
                    # report ten anonymous non-successes before its success
                    # events reach the rolling admission guard.
                    await asyncio.sleep(0)
                    # A batch-level failure may precede per-task events. Make
                    # every slot observable so the dispatcher cannot hang.
                    for index in indices:
                        pending_allocations.discard(index)
                        completion_queue.put_nowait((index, None, {}))
                        event = allocation_events.get(index)
                        if event is not None:
                            event.set()

            task = asyncio.create_task(execute(), name=f"rolling-registration-{index_offset + 1}-{scheduled}")
            batch_tasks.add(task)
            task.add_done_callback(batch_tasks.discard)
            # Return immediately.  The dispatcher must keep consuming
            # completion events while slow workers are still waiting for a
            # proxy or mailbox.  The engine now atomically falls back from a
            # stale planned address, so this no longer risks duplicate use.
            await asyncio.sleep(0)
            return True

        async def fill_open_slots() -> bool:
            target = live_deficit()
            if target <= 0:
                return False
            # The registration coroutine only reads current inventory. It
            # never redeems a CDK; the dedicated mailbox thread does that.
            latest_cfg = effective_config()
            capacity_counter = eng.get("count_pool_capacity")
            if callable(capacity_counter):
                capacity = await asyncio.to_thread(
                    capacity_counter,
                    latest_cfg.get("mail") or {},
                    provider_type="icloud_api",
                )
                raw_available = int(capacity.get("available") or 0)
            else:
                # The registration engine owns mailbox selection in this
                # compatibility path, so admit only the current live deficit.
                raw_available = target + len(pending_allocations)
                capacity = {"available": raw_available, "total": raw_available}
            supply = {
                "available": max(0, raw_available - len(pending_allocations)),
                "pool_available": raw_available,
                "pool_total": int(capacity.get("total") or 0),
                "can_refill": supply_can_refill,
            }
            # The user may have lowered concurrency (or stopped) while the
            # mailbox thread was importing stock. Only the live deficit is
            # dispatched; surplus remains in the pool.
            target = live_deficit()
            available = int(supply.get("available") or 0)
            return bool(target > 0 and available > 0 and await launch(min(target, available)))

        def should_wait_for_supply() -> bool:
            if JOB.stop_requested or JOB.drain_requested or batch_errors:
                return False
            if quantity_mode == "fixed" and scheduled >= requested_total:
                return False
            return bool(
                cdk_auto_refill_enabled()
                and (
                supply_retryable
                or supply_can_refill
                or (
                    mailbox_supply_thread is not None
                    and mailbox_supply_thread.is_alive()
                )
                )
            )

        def accept_completion(item: tuple[int, str | None, dict[str, Any]]) -> None:
            nonlocal consecutive_no_success
            index, _status, _fields = item
            if index in terminal_indices:
                return
            terminal_indices.add(index)
            active_indices.discard(index)
            pending_allocations.discard(index)
            allocation_events.pop(index, None)
            with JOB.lock:
                JOB.params["registration_active_slots"] = len(active_indices)
            if pickup_no_success_guard_enabled:
                if _status == "success":
                    consecutive_no_success = 0
                elif _status != "cancelled":
                    consecutive_no_success += 1
                if (
                    consecutive_no_success >= 10
                    and not active_indices
                    and not JOB.stop_requested
                    and not JOB.drain_requested
                    and not batch_errors
                ):
                    batch_errors.append(RuntimeError(
                        "registration_no_success_guard: 连续 10 个注册任务没有成功，"
                        "已停止新派发，请查看取件服务、代理及官方拒绝原因"
                    ))

        async def wait_for_dispatch_signal() -> None:
            completion_task = asyncio.create_task(completion_queue.get())
            wake_task = asyncio.create_task(concurrency_wakeup.wait())
            done, pending = await asyncio.wait(
                {completion_task, wake_task},
                timeout=0.5,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in pending:
                waiter.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if wake_task in done:
                concurrency_wakeup.clear()
            if completion_task in done:
                accept_completion(completion_task.result())
            while True:
                try:
                    accept_completion(completion_queue.get_nowait())
                except asyncio.QueueEmpty:
                    break

        if not JOB.stop_requested and not JOB.drain_requested:
            mailbox_supply_thread = threading.Thread(
                target=maintain_registration_mailbox_reserve,
                name="mailbox-cdk-supply-monitor",
                daemon=True,
            )
            mailbox_supply_thread.start()
        await fill_open_slots()
        while True:
            if not active_indices:
                while JOB.paused and not JOB.stop_requested and not JOB.drain_requested:
                    await wait_for_dispatch_signal()
                if JOB.stop_requested or JOB.drain_requested or batch_errors:
                    break
                if not await fill_open_slots():
                    if should_wait_for_supply():
                        await wait_for_dispatch_signal()
                        continue
                    break
            await wait_for_dispatch_signal()
            if not JOB.stop_requested and not JOB.drain_requested and not batch_errors:
                await fill_open_slots()

        if batch_tasks:
            await asyncio.gather(*tuple(batch_tasks), return_exceptions=True)
        if mailbox_supply_thread is not None:
            mailbox_supply_stop.set()
            mailbox_supply_wakeup.set()
            await asyncio.to_thread(mailbox_supply_thread.join, 45)
            if mailbox_supply_thread.is_alive():
                JOB.append_log("邮箱线程仍在等待当前 CDK 请求返回，将自行安全退出", level="warning")
            with JOB.lock:
                JOB.params["mailbox_supply_thread_running"] = mailbox_supply_thread.is_alive()
                if not mailbox_supply_thread.is_alive():
                    JOB.params["mailbox_supply_state"] = "stopped"
                JOB.mailbox_supply_wakeup = None
        if batch_errors and not JOB.stop_requested and not JOB.drain_requested:
            error = batch_errors[0]
            raise RuntimeError(f"continuous_registration_batch_failed: {type(error).__name__}: {error}") from error

    if (
        not JOB.stop_requested
        and not JOB.drain_requested
        and quantity_mode == "fixed"
        and scheduled < requested_total
    ):
        shortage = requested_total - scheduled
        message = f"邮箱与 CDK 已不足：固定任务仍有 {shortage} 个未能派发"
        if supply_error:
            message += f"；CDK 补充原因：{supply_error}"
        with JOB.lock:
            JOB.last_error = message[:400]
        JOB.append_log(message, level="error")
    elif not JOB.drain_requested and supply_blocked and supply_error:
        with JOB.lock:
            JOB.last_error = f"CDK 自动补充已暂停：{supply_error}"[:400]

    succeeded = len(results) + completed_result_count
    with JOB.lock:
        JOB.success = max(JOB.success, succeeded)
    summary = JOB.snapshot()
    JOB.append_log(f"注册阶段结束：成功 {succeeded} 个，副线程补全 {summary['pending']} 个，失败 {summary['failed']} 个")


def start_job(params: dict[str, Any]) -> None:
    with JOB.lock:
        if JOB.running:
            message = "注册任务正在停止，请稍候" if JOB.drain_requested else "已有注册任务在运行"
            raise HTTPException(409, message)
        JOB.reset(params)
    thread = threading.Thread(
        target=_run_job_thread, args=(params,), name="registration-job", daemon=True
    )
    with JOB.lock:
        JOB.thread = thread
    thread.start()


# --------------------------------------------------------------------------
# FastAPI
# --------------------------------------------------------------------------

PANEL_SHUTDOWN_TIMEOUT_SECONDS = 48.0


def _shutdown_remaining(deadline: float, maximum: float | None = None) -> float:
    remaining = max(0.0, deadline - time.monotonic())
    return min(remaining, max(0.0, float(maximum))) if maximum is not None else remaining


async def _shutdown_panel_workers(
    timeout_seconds: float = PANEL_SHUTDOWN_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Stop panel workers concurrently under one systemd-safe deadline.

    Every component is signalled before any join begins.  The old shutdown
    path waited for each component serially (15 + 5 + 5 + 30 + 45 + 8s), so
    systemd's 60-second stop timeout killed an otherwise healthy process.
    """
    global IDLE_RECOVERY, MAILBOX_AFTER_SALE
    started = time.monotonic()
    deadline = started + max(0.0, float(timeout_seconds))

    with JOB.lock:
        registration_thread = JOB.thread
        if JOB.running:
            JOB.stop_requested = True
            JOB.paused = False
        loop = JOB.loop
        registration_wakeup = JOB.concurrency_wakeup
        mailbox_supply_wakeup = JOB.mailbox_supply_wakeup
    _wake_registration_dispatch(loop, registration_wakeup)
    if mailbox_supply_wakeup is not None:
        mailbox_supply_wakeup.set()

    with _SMS_BATCH_LOCK:
        for job_id, stop_event in _SMS_BATCH_STOPS.items():
            stop_event.set()
            sms_job = _SMS_BATCH_JOBS.get(job_id)
            if sms_job and str(sms_job.get("status") or "") == "running":
                sms_job["status"] = "stopping"

    _MEMORY_MAINTENANCE_HALT.set()
    idle_recovery = IDLE_RECOVERY
    mailbox_after_sale = MAILBOX_AFTER_SALE

    # Signal all independent loops first; joins below then run in parallel.
    for worker in (mailbox_after_sale, idle_recovery):
        signal = getattr(worker, "request_stop", None) if worker is not None else None
        if callable(signal):
            signal()
    PLUS_LIBRARY.request_stop()
    HERO_SMS_CANCELLATION_RECYCLER.request_stop()

    # Persist the stop request before waiting.  If one daemon is still inside
    # an upstream socket when the deadline expires, the next process can
    # recover from this checkpoint instead of losing the active task card.
    try:
        save_last_job()
    except Exception as error:  # noqa: BLE001
        JOB.append_log(f"停止进度保存失败：{type(error).__name__}", source="background")

    async def run_stop(label: str, function) -> tuple[str, str]:
        try:
            await asyncio.to_thread(function)
            return label, ""
        except Exception as error:  # noqa: BLE001
            return label, f"{type(error).__name__}: {error}"[:240]

    operations: list[tuple[str, Any]] = [
        (
            "sms",
            lambda: _join_sms_batch_threads(_shutdown_remaining(deadline)),
        ),
        (
            "sms_recycler",
            lambda: stop_hero_sms_cancellation_recycler(
                _shutdown_remaining(deadline, 5.0),
            ),
        ),
        (
            "memory",
            lambda: _MEMORY_MAINTENANCE_THREAD.join(
                _shutdown_remaining(deadline, 5.0),
            ) if _MEMORY_MAINTENANCE_THREAD is not None else None,
        ),
        (
            "plus_library",
            lambda: PLUS_LIBRARY.stop(
                timeout=_shutdown_remaining(deadline, 5.0),
            ),
        ),
        (
            "mailbox_after_sale",
            lambda: mailbox_after_sale.stop(
                timeout=_shutdown_remaining(deadline),
            ) if mailbox_after_sale is not None else None,
        ),
        (
            "idle_recovery",
            lambda: idle_recovery.stop(
                timeout=_shutdown_remaining(deadline),
            ) if idle_recovery is not None else None,
        ),
        (
            "registration",
            lambda: registration_thread.join(
                _shutdown_remaining(deadline),
            ) if registration_thread is not None
            and registration_thread is not threading.current_thread()
            and registration_thread.is_alive() else None,
        ),
    ]
    results = await asyncio.gather(*(
        run_stop(label, function) for label, function in operations
    ))

    errors = {label: error for label, error in results if error}
    if errors:
        JOB.append_log(
            "服务退出时部分组件收尾失败：" + "、".join(errors),
            level="error",
            source="background",
        )
    IDLE_RECOVERY = None
    MAILBOX_AFTER_SALE = None
    NETWORK_AUDIT.flush()
    return {
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "errors": errors,
        "deadline_seconds": max(0.0, float(timeout_seconds)),
    }

@asynccontextmanager
async def panel_lifespan(_app: FastAPI):
    global IDLE_RECOVERY, MAILBOX_AFTER_SALE
    NETWORK_AUDIT.configure(NETWORK_USAGE_STORE)
    restore_last_job()
    # Reconcile local evidence only; startup never sends verification emails.
    try:
        await asyncio.to_thread(reconcile_pending_accounts)
        await asyncio.to_thread(reconcile_task_outcomes)
    except Exception as error:
        JOB.append_log(f"待处理账号核对未完成：{type(error).__name__}，请检查引擎和配置")
    try:
        from idle_recovery import IdleRecovery
        from mailbox_after_sale import MailboxAfterSaleWorker
        eng = engine()
        MAILBOX_AFTER_SALE = MailboxAfterSaleWorker(
            MAILBOX_AFTER_SALE_STORE,
            _run_mailbox_after_sale,
            log=lambda text, level=None: JOB.append_log(
                text, level=level, source="background"
            ),
        )
        IDLE_RECOVERY = IdleRecovery(accounts_path=eng["ACCOUNTS_FILE"],
            settings_path=APP_ROOT / "data/idle_recovery.json", load_config=effective_config,
            registration_busy=lambda: JOB.running,
            log=lambda text, level=None, task=None, route_type=None: JOB.append_log(
                text, task=task, level=level, source="background", route_type=route_type
            ),
            parallel_with_registration=True,
            mailbox_issue_loader=_icloud_mailbox_rows,
            mailbox_retry_runner=_background_retry_mailbox_registration,
            mailbox_delete_runner=_background_delete_retry_mailbox,
            account_recycle_runner=_background_recycle_exhausted_account,
            outcome_callback=sync_foreground_recovery_outcome,
            mailbox_retry_path=APP_ROOT / "data/mailbox_auto_retry.json",
            active_registration_emails=foreground_account_emails,
            # Keep the requested 100 as a logical backlog target.  The recovery
            # scheduler itself enforces the measured ten-session physical cap
            # and live 2 GiB host-memory reserve.
            worker_count=100)
        if os.environ.get("REGISTER_PANEL_DISABLE_AUTO_RECOVERY") == "1":
            IDLE_RECOVERY.enabled = False  # Local UI fixtures must never send mail.
        else:
            if TRAFFIC_BREAKER.is_tripped():
                IDLE_RECOVERY.set_enabled(
                    False, pause_reason="traffic_exhausted",
                )
            else:
                MAILBOX_AFTER_SALE.start()
            IDLE_RECOVERY.start()
    except Exception as error:
        JOB.append_log(
            f"副线程补全未启动：{type(error).__name__}", source="background"
        )
    _start_memory_maintenance()
    try:
        yield
    finally:
        await _shutdown_panel_workers()


app = FastAPI(title="注册工作室", docs_url=None, redoc_url=None, lifespan=panel_lifespan)
app.mount("/assets", StaticFiles(directory=str(WEB_ROOT)), name="assets")

from plus_library import PlusLibraryManager, build_plus_library_router


def _delete_plus_library_accounts(keys: list[str]) -> int:
    """Delete only the exact PLUS-row keys through the protected account store."""
    eng = engine()
    delete_records = eng.get("delete_account_records")
    if not callable(delete_records):
        raise RuntimeError("账号删除功能不可用")
    removed, _remaining = delete_records(
        keys, include_records=False, path=eng["ACCOUNTS_FILE"],
    )
    return int(removed)


def _require_plus_library_delete_idle() -> None:
    """Avoid deleting credentials while any foreground consumer can own them."""
    with JOB.lock:
        if JOB.running:
            raise RuntimeError("注册任务正在运行，暂不能删除 PLUS 账号")
    for manager, message in (
        (OFFER_DETECTION, "优惠检测正在运行，暂不能删除 PLUS 账号"),
        (ACCOUNT_HEALTH_DETECTION, "账号测活正在运行，暂不能删除 PLUS 账号"),
        (ACCOUNT_COMBINED_DETECTION, "合并检测正在运行，暂不能删除 PLUS 账号"),
        (ACCOUNT_TOKEN_DETECTION, "AT 检测正在运行，暂不能删除 PLUS 账号"),
    ):
        if _job_is_active(manager):
            raise RuntimeError(message)
    plan_job = active_plan_detection_job()
    if plan_job and plan_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise RuntimeError("套餐检测正在运行，暂不能删除 PLUS 账号")
    with _SMS_BATCH_LOCK:
        if any(
            str(job.get("status") or "") in {"running", "stopping"}
            for job in _SMS_BATCH_JOBS.values()
        ):
            raise RuntimeError("批量接码正在运行，暂不能删除 PLUS 账号")
PLUS_LIBRARY = PlusLibraryManager(
    DATA_DIR / "account_libraries.sqlite3",
    accounts_path=lambda: Path(engine().get("ACCOUNTS_DB_FILE") or engine()["ACCOUNTS_FILE"]),
    account_deleter=_delete_plus_library_accounts,
    account_delete_guard=_require_plus_library_delete_idle,
    legacy_state_path=DATA_DIR / "one_stop.sqlite3",
)
app.include_router(build_plus_library_router(PLUS_LIBRARY))


@app.post("/api/one-stop/plus-library/plan-check")
def api_plus_library_plan_check() -> JSONResponse:
    """Detect plans for every visible PLUS-library account in the background."""
    if engine_or_none() is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    for manager, message in (
        (OFFER_DETECTION, "优惠检测正在运行；请等待结束后再全测套餐"),
        (ACCOUNT_HEALTH_DETECTION, "账号测活正在运行；请等待结束后再全测套餐"),
        (ACCOUNT_COMBINED_DETECTION, "测活+测优惠正在运行；请等待结束后再全测套餐"),
        (ACCOUNT_TOKEN_DETECTION, "AT 检测正在运行；请等待结束后再全测套餐"),
    ):
        if _job_is_active(manager):
            raise HTTPException(409, message)
    try:
        job = account_plan_detection_jobs().start_from_loader(
            PLUS_LIBRARY.plus_library_candidates,
            concurrency=account_detection_concurrency(),
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse(
        {"ok": True, "job": job},
        headers={"Cache-Control": "no-store"},
    )

class StartRequest(BaseModel):
    total: int = Field(1, ge=1, le=100_000)
    concurrency: int = Field(1, ge=1, le=MAX_CONCURRENCY)
    quantity_mode: Literal["fixed", "unlimited"] = "unlimited"
    engine: str = ""
    mail_type: str = "auto"
    group_name: str = ""
    email: str = ""
    keep_on_fail: bool = False
    cdk_auto_refill: bool = True
    mailbox_reserve_target: int = Field(
        UNLIMITED_MAILBOX_RESERVE_TARGET,
        ge=1,
        le=100_000,
    )


class ConcurrencyRequest(BaseModel):
    concurrency: int = Field(ge=1, le=MAX_CONCURRENCY)


class MailboxSupplySettingsRequest(BaseModel):
    enabled: bool
    minimum: int = Field(ge=1, le=100_000)


class LibrarySelectionExportRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    keys: list[str] = Field(min_length=1, max_length=2_000)
    format: Literal["at", "security"]
    library: Literal["plus", "sold"] = "plus"


def _selected_library_export_lines(keys: list[str], export_format: str):
    """Stream only the explicitly selected PLUS/sold credentials."""
    eng = engine()
    for start in range(0, len(keys), 250):
        chunk = keys[start:start + 250]
        records = eng["load_account_records_by_keys"](
            chunk, path=eng["ACCOUNTS_FILE"],
        )
        for key in chunk:
            record = records.get(key)
            if not isinstance(record, dict):
                continue
            if export_format == "at":
                session = record.get("session") if isinstance(record.get("session"), dict) else {}
                value = str(
                    record.get("access_token")
                    or session.get("accessToken")
                    or session.get("access_token")
                    or ""
                ).strip().replace("\r", "").replace("\n", "")
                if value:
                    yield value + "\n"
                continue
            values = tuple(
                str(record.get(field) or "").strip().replace("\r", "").replace("\n", "")
                for field in ("email", "password", "totp_secret")
            )
            if all(values):
                yield "----".join(values) + "\n"


@app.post("/api/one-stop/library/export")
def api_library_selection_export(body: LibrarySelectionExportRequest):
    """Download selected PLUS/sold rows without exposing them in list JSON."""
    if engine_or_none() is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    keys = PLUS_LIBRARY.library_keys(body.keys, sold=body.library == "sold")
    if not keys:
        raise HTTPException(404, "勾选的账号已不在当前账号库中，请刷新后重试")
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    label = "access-tokens" if body.format == "at" else "accounts-password-2fa"
    filename = f"{body.library}-library-{label}-{stamp}.txt"
    return StreamingResponse(
        _selected_library_export_lines(keys, body.format),
        media_type="text/plain; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Pragma": "no-cache",
            "X-Selected-Count": str(len(keys)),
        },
    )


class ConfigPayload(BaseModel):
    text: str


class CredentialQuery(BaseModel):
    email: str


class AccountCredentialFieldQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    key: str = Field(min_length=1, max_length=512)
    field: Literal[
        "password", "totp_secret", "totp_code", "access_token", "security_line",
    ]


class AccountRowActionQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")
    key: str = Field(min_length=1, max_length=512)


class AccountPageDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    keys: list[str] = Field(min_length=1, max_length=50)


class AccountFilteredDeleteRequest(BaseModel):
    """Exact account-panel filter snapshot approved by the operator."""

    model_config = ConfigDict(extra="forbid")
    q: str = Field(default="", max_length=200_000)
    status: str = Field(default="", max_length=64)
    registration_status: str = Field(default="", max_length=64)
    registered_age: str = Field(default="", max_length=64)
    registered_date: str = Field(default="", max_length=32)
    offer_status: str = Field(default="", max_length=64)
    exit_country: str = Field(default="", max_length=16)
    group: str = Field(default="", max_length=256)
    expected_count: int = Field(ge=1, le=100_000)


class ConfirmedProfilePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    email: str = Field(min_length=3, max_length=320)
    name: str = Field(min_length=1, max_length=100)
    birthdate: str = Field(min_length=10, max_length=10)
    confirmed: StrictBool


class GeneratedTestProfilePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    email: str = Field(min_length=3, max_length=320)
    name: str = Field(min_length=1, max_length=100)
    birthdate: str = Field(min_length=10, max_length=10)
    test_confirmed: StrictBool


class GeneratedTestProfileItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    key: str = Field(min_length=1, max_length=512)
    name: str = Field(min_length=1, max_length=100)
    birthdate: str = Field(min_length=10, max_length=10)


class GeneratedTestProfilesPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    profiles: list[GeneratedTestProfileItem] = Field(min_length=1, max_length=100_000)
    test_confirmed: StrictBool


class OriginalCredentialPayload(BaseModel):
    email: str = Field(min_length=3, max_length=320)
    password: str = Field(min_length=1, max_length=512)
    totp_secret: str = Field(min_length=16, max_length=256)


class AutoRecoveryPayload(BaseModel):
    enabled: bool


class MailboxImportPayload(BaseModel):
    provider_type: str
    text: str


class MailboxCDKConfigurePayload(BaseModel):
    enabled: bool = False
    codes: str = Field(default="", max_length=2_000_000)


class MailboxClearPayload(BaseModel):
    provider_type: str


class MailboxActionPayload(BaseModel):
    email: str = Field(min_length=3, max_length=320)
    provider_ref: str = ""
    limit: int = Field(10, ge=1, le=30)


class MailboxRecycleRestorePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    email: str = Field(min_length=3, max_length=320)
    provider_ref: str = ""


class MailboxIssueActionPayload(BaseModel):
    action: str


class ProxyImportPayload(BaseModel):
    text: str
    protocol: Literal["http", "socks5h"] = "http"
    country: str = Field(min_length=2, max_length=2)
    session_type: Literal["sticky"] = "sticky"


class ProxySettingsPayload(BaseModel):
    enabled: bool | None = None
    mode: str | None = None
    country: str | None = None


class NetworkSettingsPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    proxy_enabled: StrictBool
    proxy_mode: Literal["country_pool"]
    proxy_country: str = Field(default="", max_length=2)
    economy_mode: StrictBool
    economy_proxy_retries: int = Field(ge=0, le=10)


class HeroSmsConfigPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: StrictBool = False
    api_key: str = Field(default="", max_length=512)
    service: str = Field(default="dr", min_length=1, max_length=32)
    country: str = Field(default="4", min_length=1, max_length=8)
    max_price: float = Field(default=0.0, ge=0, le=1000)
    max_attempts: int = Field(default=3, ge=1, le=10)
    timeout: int = Field(default=90, ge=30, le=300)
    prewarm_enabled: StrictBool = False
    prewarm_count: int = Field(default=1, ge=1, le=20)
    clear_api_key: StrictBool = False


class SmsBatchStartPayload(BaseModel):
    """Ephemeral credentials used by one manual account-SMS run.

    The raw text is passed straight to the worker thread and is deliberately
    never copied into the public job object or written to disk.
    """

    model_config = ConfigDict(extra="forbid")
    entries_text: str = Field(min_length=1, max_length=1_000_000)
    concurrency: int = Field(default=10, ge=1, le=20)
    mode: Literal["normal", "shared_phone_test"] = "normal"


@app.get("/")
def index() -> FileResponse:
    page = WEB_ROOT / "index.html"
    if not page.is_file():
        raise HTTPException(500, "web/index.html 缺失")
    return FileResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/api/preflight")
def api_preflight() -> JSONResponse:
    """运行环境自检。"""
    checks: list[dict[str, Any]] = []

    root = ENGINE_ROOT
    checks.append(
        {
            "name": "内置引擎",
            "ok": (root / "register_gpt.py").is_file(),
            "detail": str(root),
        }
    )

    eng = engine_or_none()
    checks.append(
        {
            "name": "引擎导入",
            "ok": eng is not None,
            "detail": "ok" if eng else _ENGINE_ERROR,
        }
    )

    for module, label in (
        ("curl_cffi", "curl_cffi（协议引擎必需）"),
        ("playwright", "playwright（浏览器引擎必需）"),
    ):
        try:
            __import__(module)
            ok, detail = True, "ok"
        except Exception as exc:  # noqa: BLE001
            ok, detail = False, str(exc)
        checks.append({"name": label, "ok": ok, "detail": detail})

    import shutil

    node_path = shutil.which("node")
    checks.append(
        {
            "name": "Node.js（Sentinel 必需）",
            "ok": bool(node_path),
            "detail": node_path or "未找到 node",
        }
    )

    if eng:
        try:
            cfg = load_engine_config()
            providers = (cfg.get("mail") or {}).get("providers") or []
            checks.append(
                {
                    "name": "配置文件",
                    "ok": True,
                    "detail": f"{CONFIG_PATH.name} · {len(providers)} 个邮箱 provider",
                }
            )
        except Exception as exc:  # noqa: BLE001
            checks.append({"name": "配置文件", "ok": False, "detail": str(exc)})

    return JSONResponse(
        {"ok": all(item["ok"] for item in checks), "checks": checks},
        headers={"Cache-Control": "no-store"},
    )


def _pool_summary(capacity: dict[str, Any]) -> dict[str, Any]:
    fields = (
        "available", "total", "total_slots", "primary_available", "split_available",
        "used", "in_use", "pickup_timeout",
    )
    summary = {key: max(0, int(capacity.get(key) or 0)) for key in fields}
    summary["unavailable"] = max(0, summary["total_slots"] - summary["available"])
    summary["refillable"] = bool(capacity.get("refillable"))
    return summary


def _unavailable_mailbox_count(rows: list[dict[str, Any]]) -> int:
    return _mailbox_issue_counts(rows)["unavailable"]


def _mailbox_issue_counts(rows: list[dict[str, Any]]) -> dict[str, int]:
    from mailbox_panel import mailbox_issue_kind
    issues: dict[str, str] = {}
    priority = {"pending_check": 1, "verification_required": 2, "unavailable": 3}
    for row in rows:
        for slot in [row, *row.get("aliases", [])]:
            address = str(slot.get("email") or "").strip().lower()
            kind = mailbox_issue_kind(slot)
            if not address or not kind:
                continue
            # A supplier outage makes the slot unavailable for new work, but
            # must never enter the pending-check auto-deletion category.
            if kind == "supplier_unavailable":
                kind = "unavailable"
            if kind not in priority:
                continue
            if priority[kind] > priority.get(issues.get(address, ""), 0):
                issues[address] = kind
    return {kind: sum(value == kind for value in issues.values()) for kind in priority}


def _icloud_unavailable_mailbox_count(cfg: dict[str, Any], eng: dict[str, Any]) -> int:
    return _icloud_mailbox_issue_counts(cfg, eng)["unavailable"]


def _icloud_mailbox_issue_counts(cfg: dict[str, Any], eng: dict[str, Any]) -> dict[str, int]:
    from mailbox_panel import icloud_primary_addresses, list_icloud_mailboxes
    mailbox_loader = eng.get("load_mailbox_account_public_views")
    if callable(mailbox_loader):
        accounts = mailbox_loader(
            icloud_primary_addresses(cfg), eng["ACCOUNTS_FILE"],
        )
    else:
        accounts = eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
    return _mailbox_issue_counts(list_icloud_mailboxes(cfg, accounts, ENGINE_ROOT))


def _cached_registration_averages(eng: dict[str, Any]) -> dict[str, Any]:
    """Keep the polled status endpoint independent of total account history."""
    loader = eng["registration_metric_summary"]
    path = eng["ACCOUNTS_FILE"]
    key = (id(loader), str(path))
    current = time.monotonic()
    with _REGISTRATION_AVERAGES_LOCK:
        cached = _REGISTRATION_AVERAGES_CACHE.get(key)
        if cached and current - cached[0] < 30:
            return dict(cached[1])
        value = dict(loader(path))
        _REGISTRATION_AVERAGES_CACHE.clear()
        _REGISTRATION_AVERAGES_CACHE[key] = (current, value)
        return dict(value)


def _build_status_metrics(eng: dict[str, Any]) -> dict[str, Any]:
    """Build the slower inventory/account section outside the HTTP request."""
    value: dict[str, Any] = {}
    try:
        cfg = effective_config()
        mail_cfg = cfg.get("mail") if isinstance(cfg.get("mail"), dict) else {}
        capacity = eng["count_pool_capacity"](mail_cfg, provider_type="icloud_api")
        value["pool"] = _pool_summary(capacity)
        production = callable(eng.get("query_account_public_page")) and callable(
            eng.get("load_mailbox_account_public_views")
        )
        if not production:
            value["pool"].update(_icloud_mailbox_issue_counts(cfg, eng))
        value["groups"] = [
            {"id": item.get("id"), "name": item.get("name")}
            for item in eng["list_groups"](eng["GROUPS_FILE"])
        ]
        value["engine_config"] = {
            "engine": (cfg.get("registration") or {}).get("engine"),
            "threads": (cfg.get("registration") or {}).get("threads"),
        }
        value["account_count"] = eng["count_accounts"](eng["ACCOUNTS_FILE"])
        value["registration_averages"] = _cached_registration_averages(eng)
        value["account_health"] = eng["account_health_counts"](eng["ACCOUNTS_FILE"])
        revision = eng.get("account_store_revision")
        if callable(revision):
            value["account_revision"] = revision(eng["ACCOUNTS_FILE"])
        value["providers"] = [
            {"type": item.get("type"), "enable": item.get("enable"), "label": item.get("label")}
            for item in ((cfg.get("mail") or {}).get("providers") or [])
            if isinstance(item, dict)
        ]
    except Exception as exc:  # noqa: BLE001
        value["status_error"] = f"{type(exc).__name__}: {exc}"
    return value


def _status_metrics(eng: dict[str, Any]) -> dict[str, Any]:
    """Return cached metrics immediately and refresh them in one daemon.

    Full engines can contain hundreds of thousands of account/mailbox rows.
    Compatibility engines used by tests and embedded callers remain
    synchronous, while the production panel never blocks its first paint on
    those scans.
    """
    global _STATUS_METRICS_REFRESHING, _STATUS_METRICS_UPDATED_AT, _STATUS_METRICS_CACHE
    production = callable(eng.get("query_account_public_page")) and callable(
        eng.get("load_mailbox_account_public_views")
    )
    if not production:
        return _build_status_metrics(eng)

    current = time.monotonic()
    with _STATUS_METRICS_LOCK:
        cached = dict(_STATUS_METRICS_CACHE)
        stale = current - _STATUS_METRICS_UPDATED_AT >= 10
        if stale and not _STATUS_METRICS_REFRESHING:
            _STATUS_METRICS_REFRESHING = True

            def refresh() -> None:
                global _STATUS_METRICS_REFRESHING, _STATUS_METRICS_UPDATED_AT, _STATUS_METRICS_CACHE
                value = _build_status_metrics(eng)
                with _STATUS_METRICS_LOCK:
                    _STATUS_METRICS_CACHE = dict(value)
                    _STATUS_METRICS_UPDATED_AT = time.monotonic()
                    _STATUS_METRICS_REFRESHING = False

            threading.Thread(
                target=refresh,
                name="status-metrics-refresh",
                daemon=True,
            ).start()
    if cached:
        cached["status_loading"] = False
        return cached
    return {
        "pool": _pool_summary({}),
        "groups": [],
        "engine_config": {},
        "account_count": 0,
        "registration_averages": {},
        "account_health": {},
        "providers": [],
        "status_loading": True,
    }


def _registration_start_capacity(
    eng: dict[str, Any], cfg: dict[str, Any], *, max_cache_age: float = 120.0,
) -> dict[str, Any]:
    """Read production mailbox capacity without joining the busy state-file lock.

    A live recovery pool can update the multi-megabyte mailbox-state file dozens
    of times at once. Recounting it in the HTTP start request made the button
    wait behind those writers. Production status already builds the same count
    in one background refresher, so registration consumes that bounded cache.
    Small compatibility and test engines retain the direct call.
    """
    production = callable(eng.get("query_account_public_page")) and callable(
        eng.get("load_mailbox_account_public_views")
    )
    if not production:
        return eng["count_pool_capacity"](
            (cfg.get("mail") or {}), provider_type="icloud_api",
        )

    _status_metrics(eng)  # Starts the single background refresher when stale.
    with _STATUS_METRICS_LOCK:
        cached = dict(_STATUS_METRICS_CACHE)
        pool = cached.get("pool") if isinstance(cached.get("pool"), dict) else {}
        age = (
            max(0.0, time.monotonic() - _STATUS_METRICS_UPDATED_AT)
            if _STATUS_METRICS_UPDATED_AT
            else float("inf")
        )
    if "available" not in pool or age > max_cache_age:
        raise HTTPException(503, "邮箱库存正在后台刷新，请稍候再点开始注册")
    return dict(pool)


def _system_metrics(proc_root: Path = Path("/proc")) -> dict[str, float | None]:
    """Read host CPU and physical-memory percentages without extra packages."""
    cpu_percent: float | None = None
    memory_percent: float | None = None
    try:
        line = (proc_root / "stat").read_text(encoding="utf-8").splitlines()[0]
        fields = [int(value) for value in line.split()[1:]]
        total = sum(fields)
        idle = fields[3] + (fields[4] if len(fields) > 4 else 0)
        key = str(proc_root)
        with _SYSTEM_METRICS_LOCK:
            previous = _SYSTEM_CPU_SAMPLES.get(key)
            if previous is not None:
                total_delta = total - previous[0]
                idle_delta = idle - previous[1]
                if total_delta > 0:
                    cpu_percent = max(
                        0.0, min(100.0, 100.0 * (total_delta - idle_delta) / total_delta),
                    )
            if cpu_percent is None:
                cpu_percent = previous[2] if previous is not None else 0.0
            _SYSTEM_CPU_SAMPLES[key] = (total, idle, cpu_percent)
    except (OSError, ValueError, IndexError):
        pass
    try:
        values: dict[str, int] = {}
        for line in (proc_root / "meminfo").read_text(encoding="utf-8").splitlines():
            name, separator, raw = line.partition(":")
            if separator:
                values[name] = int(raw.strip().split()[0])
        total_memory = values.get("MemTotal", 0)
        available_memory = values.get("MemAvailable", values.get("MemFree", 0))
        if total_memory > 0:
            memory_percent = max(
                0.0, min(100.0, 100.0 * (total_memory - available_memory) / total_memory),
            )
    except (OSError, ValueError, IndexError):
        pass
    return {
        "cpu_percent": round(cpu_percent, 1) if cpu_percent is not None else None,
        "memory_percent": round(memory_percent, 1) if memory_percent is not None else None,
    }


@app.get("/api/status")
def api_status() -> JSONResponse:
    eng = engine_or_none()
    if eng:
        if callable(eng.get("query_account_public_page")):
            schedule_task_outcome_reconciliation(eng)
        else:
            reconcile_task_outcomes(eng)
    payload: dict[str, Any] = {
        "app": "注册工作室",
        "max_concurrency": MAX_CONCURRENCY,
        "account_detection": {
            "concurrency": account_detection_concurrency(),
            "idle_concurrency": ACCOUNT_DETECTION_IDLE_CONCURRENCY,
            "registration_concurrency": ACCOUNT_DETECTION_REGISTRATION_CONCURRENCY,
        },
        "engine_root": str(ENGINE_ROOT),
        "engine_ok": eng is not None,
        "engine_error": "" if eng else _ENGINE_ERROR,
        "system": _system_metrics(),
        "memory_maintenance": _memory_maintenance_snapshot(),
        "job": JOB.snapshot(),
        "idle_recovery": IDLE_RECOVERY.snapshot() if IDLE_RECOVERY is not None else {"enabled": True, "state": "starting", "active": False},
        "mailbox_cdk": mailbox_cdk_public() if eng is not None else {"enabled": False, "ready": 0, "pending": 0},
        "mailbox_after_sale": (
            MAILBOX_AFTER_SALE.snapshot()
            if MAILBOX_AFTER_SALE is not None
            else {"running": False, "active": False, "pending": 0, "due": 0}
        ),
        "traffic_breaker": TRAFFIC_BREAKER.snapshot(),
        "config_exists": CONFIG_PATH.is_file(),
    }
    if eng:
        payload.update(_status_metrics(eng))
    return JSONResponse(payload, headers={"Cache-Control": "no-store"})


@app.post("/api/traffic-breaker/reset")
def api_traffic_breaker_reset() -> JSONResponse:
    """Explicitly reopen producers after the user replenishes proxy traffic."""
    previous = TRAFFIC_BREAKER.snapshot()
    state = TRAFFIC_BREAKER.reset()
    automatic = IDLE_RECOVERY
    recovery_restored = False
    if (
        automatic is not None
        and not automatic.snapshot().get("enabled")
        and automatic.snapshot().get("pause_reason") == "traffic_exhausted"
    ):
        automatic.set_enabled(True)
        recovery_restored = True
    after_sale = MAILBOX_AFTER_SALE
    if after_sale is not None and not after_sale.snapshot().get("running"):
        after_sale.start()
    JOB.append_log(
        "[流量熔断] 已人工解除；副线程与售后队列已恢复，主注册需手动开始",
        level="success",
        source="background",
    )
    return JSONResponse(
        {
            "ok": True,
            "was_tripped": bool(previous.get("tripped")),
            "traffic_breaker": state,
            "recovery_restored": recovery_restored,
            "message": "流量熔断已解除；主注册不会自动重放，请手动开始",
        },
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/register/start")
def api_register_start(body: StartRequest) -> JSONResponse:
    if TRAFFIC_BREAKER.is_tripped():
        raise HTTPException(409, TRAFFIC_BREAKER.snapshot().get("reason") or "代理流量熔断已触发")
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    if JOB.snapshot()["running"]:
        raise HTTPException(409, "已有注册任务在运行，请先停止")
    cfg = effective_config()
    capacity = _registration_start_capacity(eng, cfg)
    available = int(capacity.get("available") or 0)
    supply_enabled = False
    can_refill = False
    if body.cdk_auto_refill:
        try:
            supply_manager = mailbox_cdk_supply()
            supply_snapshot = supply_manager.snapshot()
            can_refill = bool(
                supply_snapshot.get("enabled")
                and (supply_snapshot.get("ready") or supply_snapshot.get("pending"))
            )
            supply_enabled = bool(
                isinstance(supply_snapshot, dict) and supply_snapshot.get("enabled")
            )
        except RuntimeError:
            can_refill = False
    params = body.model_dump()
    params.update(
        _requested_total=body.total if body.quantity_mode == "fixed" else 0,
        _pool_available=available,
        _pool_total=int(capacity.get("total") or 0),
    )
    if body.quantity_mode == "fixed":
        params["_mailbox_cdk_refill"] = (
            bool(body.cdk_auto_refill) and available < body.total and can_refill
        )
        if available < body.total and not params["_mailbox_cdk_refill"]:
            raise HTTPException(400, f"邮箱不足：固定需要 {body.total} 个，当前可用 {available} 个")
    else:
        # Unlimited mode remains alive while an enabled CDK source is empty.
        # Adding new CDKs later wakes the dedicated supply thread; the job must
        # not auto-stop merely because the current ready count is zero.
        params["_mailbox_cdk_refill"] = bool(can_refill or supply_enabled)
        if available <= 0 and not params["_mailbox_cdk_refill"]:
            detail = (
                "邮箱池没有可用邮箱，请添加并开启 CDK，或取消勾选后先导入邮箱"
                if body.cdk_auto_refill
                else "邮箱池没有可用邮箱，请先导入邮箱或勾选 CDK 自动补邮箱"
            )
            raise HTTPException(400, detail)
        params["total"] = max(1, available)
    start_job(params)
    return JSONResponse({"ok": True, "job": JOB.snapshot()})


def _wake_registration_dispatch(
    loop: asyncio.AbstractEventLoop | None,
    wakeup: asyncio.Event | None,
) -> None:
    if loop is None or wakeup is None or loop.is_closed():
        return
    try:
        loop.call_soon_threadsafe(wakeup.set)
    except RuntimeError:
        pass


@app.put("/api/register/concurrency")
def api_register_concurrency(body: ConcurrencyRequest) -> JSONResponse:
    requested = int(body.concurrency)
    with JOB.lock:
        if not JOB.running:
            raise HTTPException(409, "当前没有运行中的注册任务")
        if JOB.params.get("operation") == "recovery":
            raise HTTPException(409, "账号补全任务不支持修改注册并发")
        if JOB.stop_requested or JOB.drain_requested:
            raise HTTPException(409, "注册任务正在停止，不能再修改并发")
        previous = JOB.current_concurrency()
        JOB.params["concurrency"] = requested
        JOB.params["concurrency_revision"] = int(
            JOB.params.get("concurrency_revision") or 0
        ) + 1
        controller = JOB.dispatch_controller
        loop = JOB.loop
        wakeup = JOB.concurrency_wakeup
    if controller is not None:
        controller.set_requested(requested)
    _wake_registration_dispatch(loop, wakeup)
    if requested != previous:
        JOB.append_log(
            f"运行并发已调整：{previous} → {requested}；正在执行的任务不会被中断"
        )
    return JSONResponse({"ok": True, "job": JOB.snapshot()})


@app.put("/api/register/mailbox-supply-settings")
def api_register_mailbox_supply_settings(
    body: MailboxSupplySettingsRequest,
) -> JSONResponse:
    """Apply the CDK reserve policy without interrupting active workers."""
    with JOB.lock:
        if not JOB.running:
            raise HTTPException(409, "当前没有运行中的注册任务")
        if JOB.params.get("operation") == "recovery":
            raise HTTPException(409, "账号补全任务不使用 CDK 邮箱库存")
        if JOB.stop_requested or JOB.drain_requested:
            raise HTTPException(409, "注册任务正在停止，不能再修改邮箱库存设置")
        JOB.params["cdk_auto_refill"] = bool(body.enabled)
        smart_target = max(1, min(MAX_CONCURRENCY, JOB.current_concurrency()))
        JOB.params["mailbox_reserve_target"] = smart_target
        if not body.enabled:
            JOB.params["_mailbox_cdk_refill"] = False
            JOB.params["mailbox_supply_state"] = "disabled"
            JOB.params["mailbox_supply_message"] = ""
        loop = JOB.loop
        wakeup = JOB.concurrency_wakeup
        supply_wakeup = JOB.mailbox_supply_wakeup
    _wake_registration_dispatch(loop, wakeup)
    if supply_wakeup is not None:
        supply_wakeup.set()
    JOB.append_log(
        "CDK 自动补邮箱"
        + (f"已开启：智能库存目标 {smart_target}，线程数自动调整" if body.enabled else "已关闭")
    )
    return JSONResponse({"ok": True, "job": JOB.snapshot()})


def _require_running() -> None:
    with JOB.lock:
        if not JOB.running:
            raise HTTPException(409, "当前没有运行中的任务")


@app.post("/api/register/stop")
def api_register_stop() -> JSONResponse:
    with JOB.lock:
        if not JOB.running:
            return JSONResponse({"ok": True, "message": "not running", "job": JOB.snapshot()})
        already_requested = JOB.drain_requested
        JOB.drain_requested = True
        # A legacy client may have paused the main job.  Graceful stop must
        # release that pause so already-started work can reach a safe finish.
        JOB.paused = False
        loop = JOB.loop
        wakeup = JOB.concurrency_wakeup
        supply_wakeup = JOB.mailbox_supply_wakeup
    _wake_registration_dispatch(loop, wakeup)
    if supply_wakeup is not None:
        supply_wakeup.set()
    if not already_requested:
        JOB.append_log("已停止派发新任务，正在等待现有主线程任务完成…")
    return JSONResponse({"ok": True, "message": "stopping", "job": JOB.snapshot()})


@app.post("/api/register/pause")
def api_register_pause() -> JSONResponse:
    _require_running()
    with JOB.lock:
        if JOB.drain_requested:
            raise HTTPException(409, "注册任务正在停止，不能再次暂停")
        JOB.paused = True
        loop = JOB.loop
        wakeup = JOB.concurrency_wakeup
    _wake_registration_dispatch(loop, wakeup)
    JOB.append_log("任务已暂停")
    return JSONResponse({"ok": True, "message": "paused", "job": JOB.snapshot()})


@app.post("/api/register/resume")
def api_register_resume() -> JSONResponse:
    _require_running()
    with JOB.lock:
        JOB.paused = False
        loop = JOB.loop
        wakeup = JOB.concurrency_wakeup
    _wake_registration_dispatch(loop, wakeup)
    JOB.append_log("任务已恢复")
    return JSONResponse({"ok": True, "message": "resumed", "job": JOB.snapshot()})


@app.get("/api/logs")
def api_logs(
    after: int = Query(0, ge=0),
    limit: int = Query(800, ge=50, le=2_000),
) -> JSONResponse:
    return JSONResponse(logs_after(after, limit), headers={"Cache-Control": "no-store"})


@app.get("/api/tasks")
def api_tasks(limit: int = Query(500, ge=1, le=500)) -> JSONResponse:
    reconcile_task_outcomes()
    try:
        bounded = max(1, min(500, int(limit)))
    except (TypeError, ValueError):
        bounded = 500
    return JSONResponse(
        {"items": tasks_snapshot(limit=bounded, prefer_active=True)},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/background/tasks")
def api_background_tasks(limit: int = Query(100, ge=1, le=500)) -> JSONResponse:
    recovery = IDLE_RECOVERY
    raw_items = recovery.task_snapshot(limit) if recovery is not None else []

    def public_text(value: Any, maximum: int) -> str:
        text = _clean_log_text(value)[:maximum]
        text = re.sub(r"(?i)\bBearer\s+\S+", "Bearer [已隐藏]", text)
        text = re.sub(
            r"(?i)\b(access[_ -]?token|session[_ -]?token|refresh[_ -]?token|authorization|password|totp[_ -]?secret)\b\s*[:=]\s*[^\s,;]+",
            r"\1=[已隐藏]",
            text,
        )
        text = re.sub(r"\b[A-Z0-9]{4}(?:-[A-Z0-9]{4}){3}\b", "[CDK已隐藏]", text)
        return re.sub(r"https?://[^\s)]+", "[链接已隐藏]", text)

    allowed_statuses = {"running", "success", "failed", "pending", "cancelled", "skipped"}
    items = []
    for raw in raw_items:
        if not isinstance(raw, dict):
            continue
        status = str(raw.get("status") or "pending")
        items.append({
            "index": max(0, int(raw.get("index") or 0)),
            "email": str(raw.get("email") or "").strip().lower()[:320],
            "status": status if status in allowed_statuses else "pending",
            "kind": str(raw.get("kind") or "account_recovery")[:40],
            "attempt": max(0, min(3, int(raw.get("attempt") or 0))),
            "route_type": str(raw.get("route_type") or "") if raw.get("route_type") in {"proxy", "direct", "local"} else "",
            "step": public_text(raw.get("step"), 300),
            "error": public_text(raw.get("error"), 400),
            "started_at": str(raw.get("started_at") or "")[:20],
            "updated_at": str(raw.get("updated_at") or "")[:20],
            "finished_at": str(raw.get("finished_at") or "")[:20],
        })
    return JSONResponse(
        {"items": items},
        headers={"Cache-Control": "no-store"},
    )


def _encode_account_export(lines, *, csv_bom: bool = False, chunk_size: int = 64 * 1024):
    """Coalesce small rows so a 300k-row response does not create 300k writes."""
    pending = bytearray(b"\xef\xbb\xbf" if csv_bom else b"")
    for line in lines:
        pending.extend(str(line).encode("utf-8"))
        if len(pending) >= chunk_size:
            yield bytes(pending)
            pending.clear()
    if pending:
        yield bytes(pending)


def _gzip_account_export(chunks):
    compressor = zlib.compressobj(level=6, wbits=31)
    for chunk in chunks:
        compressed = compressor.compress(chunk)
        if compressed:
            yield compressed
    tail = compressor.flush()
    if tail:
        yield tail


@app.get("/api/accounts/available-dates")
def api_account_available_dates(
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
) -> JSONResponse:
    """Return only dates that contain visible FREE accounts under these filters."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    try:
        dates = eng["query_account_registered_dates"](
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, offer_status=offer_status,
            exit_country=exit_country, group=group, exclude_plus=True,
            path=eng["ACCOUNTS_FILE"],
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    return JSONResponse({"dates": dates}, headers={"Cache-Control": "no-store"})


def api_accounts(
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=50),
) -> JSONResponse:
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")

    groups = {item.get("id"): item.get("name") for item in eng["list_groups"](eng["GROUPS_FILE"])}
    health_states = (
        "alive", "limited", "invalid", "reauth_required",
        "registration_incomplete", "error", "unknown",
    )

    def row_health(row: dict[str, Any]) -> str:
        value = str(row.get("health_status") or "").strip().lower()
        return value if value in health_states else "unknown"

    offer_states = {"eligible", "discount", "ineligible", "pending"}

    def row_offer(row: dict[str, Any]) -> str:
        value = str(row.get("trial_eligibility_status") or "").strip().lower()
        campaign = str(row.get("trial_eligibility_campaign_id") or "").strip()
        if value == "ineligible" and campaign and campaign != "plus-1-month-free":
            value = "discount"
        if value in {"eligible", "discount", "ineligible"}:
            return value
        return "pending"

    def row_offer_label(row: dict[str, Any]) -> str:
        return {
            "eligible": "0元",
            "discount": "半价",
            "ineligible": "无优惠",
            "pending": "待检测",
        }[row_offer(row)]

    def row_exit_country(row: dict[str, Any]) -> str:
        observed = row.get("network_exit") or {}
        code = str(observed.get("country") or "").strip().upper() if isinstance(observed, dict) else ""
        return code if re.fullmatch(r"[A-Z]{2}", code) else "unknown"

    from account_recovery import recovery_view
    page_loader = eng.get("query_account_public_page")
    # The indexed account store already persists the public recovery reason.
    # Never rebuild the legacy registration-history index while serving a page:
    # production can contain tens of thousands of trace files, and scanning
    # them here blocks both account-query workers and can retain a very large
    # in-memory cache.  The fallback remains only for old embedded engines that
    # do not provide the indexed page loader.
    allow_history_fallback = not callable(page_loader)
    if callable(page_loader):
        try:
            account_page = page_loader(
                q=q,
                status=status,
                registration_status=registration_status,
                registered_age=registered_age,
                registered_date=registered_date,
                offer_status=offer_status,
                exit_country=exit_country,
                group=group,
                exclude_plus=True,
                page=page,
                page_size=page_size,
                path=eng["ACCOUNTS_FILE"],
            )
        except ValueError as error:
            raise HTTPException(400, str(error)) from error
        rows = account_page["items"]
        total = account_page["total"]
        health_counts = account_page["health_counts"]
        registration_counts = account_page["registration_counts"]
        age_counts = account_page.get("age_counts") or {"older_than_3d": 0}
        offer_counts = account_page.get("offer_counts") or {}
        exit_country_counts = account_page.get("exit_country_counts") or {}
    else:
        # Compatibility for tests and older embedded engines.
        rows = eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
        rows = [
            row for row in rows
            if recovery_view(row).get("recovery_disposition") != "recycled"
            and "plus" not in re.sub(
                r"[^a-z0-9]+", "", str(row.get("plan_type") or "").lower()
            )
        ]
        keyword = q.strip().lower()
        if keyword:
            rows = [
                row for row in rows
                if keyword in str(row.get("email") or "").lower()
                or keyword in str(row.get("account_id") or "").lower()
            ]
        if group == "ungrouped":
            rows = [row for row in rows if not row.get("group_id")]
        elif group:
            rows = [row for row in rows if str(row.get("group_id") or "") == group]
        health_counts = {"all": len(rows), **dict.fromkeys(health_states, 0)}
        registration_counts = {"complete": 0, "pending": 0, "recycled": 0}
        registered_before = time.time() - 3 * 24 * 60 * 60
        offer_counts = {
            "all": len(rows),
            "eligible": 0, "discount": 0, "ineligible": 0, "pending": 0,
        }
        exit_country_counts: dict[str, int] = {"all": len(rows)}

        def registered_epoch(row: dict[str, Any]) -> float:
            try:
                return datetime.fromisoformat(
                    str(row.get("registered_at") or "").replace("Z", "+00:00")
                ).timestamp()
            except (TypeError, ValueError):
                return 0.0

        age_counts = {"older_than_3d": 0}
        for row in rows:
            health_counts[row_health(row)] += 1
            if str(row.get("registration_state") or "complete") == "complete":
                registration_counts["complete"] += 1
            elif recovery_view(row).get("recovery_disposition") == "recycled":
                registration_counts["recycled"] += 1
            else:
                registration_counts["pending"] += 1
            offer_counts[row_offer(row)] += 1
            code = row_exit_country(row)
            exit_country_counts[code] = exit_country_counts.get(code, 0) + 1
            stamp = registered_epoch(row)
            if 0 < stamp < registered_before:
                age_counts["older_than_3d"] += 1
        registration_counts.update(
            automatic_pending=registration_counts["pending"], manual_blocked=0,
        )
        requested_registration = registration_status.strip().lower()
        if requested_registration == "automatic_pending":
            requested_registration = "pending"
        if requested_registration in {"complete", "pending", "recycled"}:
            rows = [
                row for row in rows
                if (
                    "complete" if str(row.get("registration_state") or "complete") == "complete"
                    else "recycled" if recovery_view(row).get("recovery_disposition") == "recycled"
                    else "pending"
                ) == requested_registration
            ]
        if status.strip().lower():
            rows = [row for row in rows if row_health(row) == status.strip().lower()]
        if registered_age.strip().lower() == "older_than_3d":
            rows = [
                row for row in rows
                if 0 < registered_epoch(row) < registered_before
            ]
        selected_date = registered_date.strip()
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", selected_date):
            shanghai = timezone(timedelta(hours=8))
            rows = [
                row for row in rows
                if registered_epoch(row)
                and datetime.fromtimestamp(registered_epoch(row), shanghai).date().isoformat()
                == selected_date
            ]
        requested_offer = offer_status.strip().lower()
        if requested_offer in offer_states:
            rows = [row for row in rows if row_offer(row) == requested_offer]
        requested_exit = exit_country.strip().upper()
        if requested_exit and requested_exit != "UNKNOWN" and not re.fullmatch(r"[A-Z]{2}", requested_exit):
            raise HTTPException(400, "出口国家筛选值无效")
        if requested_exit:
            rows = [row for row in rows if row_exit_country(row) == ("unknown" if requested_exit == "UNKNOWN" else requested_exit)]
        rows.sort(key=lambda row: str(row.get("registered_at") or ""), reverse=True)
        total = len(rows)
        start = (page - 1) * page_size
        rows = rows[start:start + page_size]

    items = []
    registration_log_history: dict[str, dict[str, Any]] | None = None
    for row in rows:
        if (
            allow_history_fallback
            and str(row.get("registration_state") or "complete") != "complete"
            and not row.get("security_completion_error")
        ):
            from mailbox_panel import registration_history
            if registration_log_history is None:
                registration_log_history = registration_history(
                    ENGINE_ROOT / "data/registration_logs"
                )
            prior = registration_log_history.get(
                str(row.get("email") or "").lower(), {}
            )
            if prior.get("error"):
                row = {**row, "security_completion_error": prior["error"]}
        recovery = recovery_view(row)
        items.append(
            {
                "delete_key": row.get("delete_key"),
                "email": row.get("email"),
                "group": groups.get(row.get("group_id"), ""),
                "status": row.get("status"),
                "health_status": row_health(row),
                "registration_state": row.get("registration_state"),
                "registration_profile_required": bool(row.get("registration_profile_required")),
                "has_registration_profile": bool(row.get("has_registration_profile")),
                "has_confirmed_registration_profile": bool(row.get("has_confirmed_registration_profile")),
                "registration_state_label": (
                    recovery["recovery_label"]
                    if str(row.get("registration_state") or "complete") != "complete"
                    else row.get("registration_state_label")
                ),
                **recovery,
                "mfa_enabled": row.get("mfa_enabled"),
                "has_password": row.get("has_password"),
                "password_masked": row.get("password_masked"),
                "has_totp": row.get("has_totp"),
                "totp_secret_masked": row.get("totp_secret_masked"),
                "has_access_token": row.get("has_access_token"),
                "plan_type": row.get("plan_type"),
                "registration_method": row.get("registration_method"),
                "registration_metrics": row.get("registration_metrics"),
                "network_exit": row.get("network_exit") or {},
                "proxy_country": eng.get("country_code_from_proxy", lambda _proxy: "")(row.get("proxy")),
                "provider_type": row.get("provider_type"),
                "registered_at": row.get("registered_at"),
                "updated_at": row.get("updated_at"),
                "health_error": row.get("health_error"),
                "trial_eligibility_status": row_offer(row),
                "trial_eligibility_label": row_offer_label(row),
                "trial_eligibility_checked_at": row.get("trial_eligibility_checked_at"),
                "trial_eligibility_has_promotion": row.get("trial_eligibility_has_promotion"),
                "trial_eligibility_promotion_count": row.get("trial_eligibility_promotion_count"),
            }
        )
    return JSONResponse(
        {"items": items, "total": total, "page": page, "page_size": page_size,
         "health_counts": health_counts, "registration_counts": registration_counts,
         "age_counts": age_counts, "offer_counts": offer_counts,
         "exit_country_counts": exit_country_counts},
        headers={"Cache-Control": "no-store"},
    )


_ACCOUNT_QUERY_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="account-query")


@app.get("/api/accounts")
async def api_accounts_route(
    q: str = "", status: str = "", registration_status: str = "",
    registered_age: str = "", registered_date: str = "",
    offer_status: str = "", exit_country: str = "",
    group: str = "", page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=50),
) -> JSONResponse:
    """Keep account queries responsive while registration uses the shared worker pool."""
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(
        _ACCOUNT_QUERY_EXECUTOR,
        lambda: api_accounts(
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status, exit_country=exit_country,
            group=group, page=page,
            page_size=page_size,
        ),
    )


@app.post("/api/accounts/delete-page")
def api_accounts_delete_page(body: AccountPageDeleteRequest) -> JSONResponse:
    """Permanently delete only the explicit, bounded keys shown on one page."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    delete_records = eng.get("delete_account_records")
    if not callable(delete_records):
        raise HTTPException(503, "账号删除功能不可用")

    keys: list[str] = []
    seen: set[str] = set()
    for raw in body.keys:
        key = str(raw or "").strip()
        if not key or len(key) > 512:
            raise HTTPException(400, "账号标识无效")
        if key not in seen:
            seen.add(key)
            keys.append(key)
    if not keys:
        raise HTTPException(400, "当前页没有可删除账号")

    removed, _remaining = delete_records(
        keys, include_records=False, path=eng["ACCOUNTS_FILE"],
    )
    return JSONResponse(
        {
            "ok": True,
            "requested": len(keys),
            "deleted": int(removed),
            "message": f"已删除当前页 {int(removed)} 个账号",
        },
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/accounts/delete-filtered")
def api_accounts_delete_filtered(body: AccountFilteredDeleteRequest) -> JSONResponse:
    """Permanently delete every account in the last confirmed panel filter.

    The browser submits the total it displayed. The server rebuilds the same
    filter immediately before deletion and refuses the request if that count
    changed, preventing a stale page or edited filter from deleting a wider
    selection than the operator confirmed.
    """
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    candidate_loader = eng.get("load_account_health_candidates")
    delete_records = eng.get("delete_account_records")
    if not callable(candidate_loader) or not callable(delete_records):
        raise HTTPException(503, "账号筛选删除功能不可用")

    try:
        selected = candidate_loader(
            q=body.q,
            status=body.status,
            registration_status=body.registration_status,
            registered_age=body.registered_age,
            registered_date=body.registered_date,
            offer_status=body.offer_status,
            exit_country=body.exit_country,
            group=body.group,
            exclude_plus=True,
            path=eng["ACCOUNTS_FILE"],
            limit=100_000,
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from None

    keys = list(dict.fromkeys(
        str(row.get("key") or "").strip()
        for row in selected
        if str(row.get("key") or "").strip()
    ))
    matched = len(keys)
    if matched != body.expected_count:
        raise HTTPException(
            409,
            f"当前筛选结果已从 {body.expected_count} 个变为 {matched} 个，"
            "为防止误删，本次未执行；请重新点击查询后再确认删除。",
        )
    if not keys:
        raise HTTPException(400, "当前筛选没有可删除账号")

    removed, _remaining = delete_records(
        keys, include_records=False, path=eng["ACCOUNTS_FILE"],
    )
    return JSONResponse(
        {
            "ok": True,
            "requested": matched,
            "deleted": int(removed),
            "message": f"已永久删除当前筛选的 {int(removed)} 个账号",
        },
        headers={"Cache-Control": "no-store"},
    )


def _require_token_detection_idle(message: str) -> None:
    job = active_token_detection_job()
    if job and job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, message)


@app.post("/api/accounts/trial-eligibility")
def api_accounts_trial_eligibility(
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    concurrency: int | None = Query(None, ge=1, le=200),
) -> JSONResponse:
    """Start a bounded offer check for exactly the current account filters."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    _require_token_detection_idle("AT 检测正在运行；请等待结束后再测优惠")
    plan_job = active_plan_detection_job()
    if plan_job and plan_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "套餐检测正在运行；请等待结束后再测优惠")
    health_job = account_health_detection_jobs().active()
    if health_job and health_job.get("status") in {"queued", "running", "stopping"}:
        raise HTTPException(409, "账号测活正在运行；两项检测共享账号接口和代理通道，请等待测活结束")
    combined_job = active_combined_detection_job()
    if combined_job and combined_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "测活+测优惠正在运行；请等待合并检测结束")
    try:
        records = eng["load_account_offer_candidates"](
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status,
            exit_country=exit_country,
            group=group,
            exclude_plus=True,
            path=eng["ACCOUNTS_FILE"],
        )
        job = offer_detection_jobs().start(
            records, concurrency=account_detection_concurrency(),
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/trial-eligibility/one")
def api_account_trial_eligibility_one(body: AccountRowActionQuery) -> JSONResponse:
    """Start an offer check for exactly the selected account row."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    _require_token_detection_idle("AT 检测正在运行；请等待结束后再测优惠")
    plan_job = active_plan_detection_job()
    if plan_job and plan_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "套餐检测正在运行；请等待结束后再测优惠")
    health_job = account_health_detection_jobs().active()
    if health_job and health_job.get("status") in {"queued", "running", "stopping"}:
        raise HTTPException(409, "账号测活正在运行；请等待结束后再测优惠")
    combined_job = active_combined_detection_job()
    if combined_job and combined_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "测活+测优惠正在运行；请等待结束后再测优惠")
    records = eng["load_account_records_by_keys"](
        [body.key], path=eng["ACCOUNTS_FILE"],
    )
    record = records.get(body.key)
    if record is None or str(record.get("recovery_disposition") or "").lower() == "recycled":
        raise HTTPException(404, "账号不存在")
    candidate = dict(record)
    candidate["key"] = body.key
    session = record.get("session") if isinstance(record.get("session"), dict) else {}
    candidate["access_token"] = str(
        record.get("access_token")
        or session.get("accessToken")
        or session.get("access_token")
        or ""
    ).strip()
    try:
        job = offer_detection_jobs().start([candidate], concurrency=1)
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.get("/api/accounts/trial-eligibility/progress")
def api_accounts_trial_eligibility_progress() -> JSONResponse:
    return JSONResponse({"ok": True, "job": offer_detection_jobs().active()}, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/trial-eligibility/{job_id}/stop")
def api_accounts_trial_eligibility_stop(job_id: str) -> JSONResponse:
    job = offer_detection_jobs().stop(job_id)
    if job is None:
        raise HTTPException(404, "优惠检测任务不存在")
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/health-check")
def api_accounts_health_check(
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    concurrency: int | None = Query(None, ge=1, le=200),
) -> JSONResponse:
    """Start health checks for all accounts matching the applied filters."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    _require_token_detection_idle("AT 检测正在运行；请等待结束后再测活")
    plan_job = active_plan_detection_job()
    if plan_job and plan_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "套餐检测正在运行；请等待结束后再测活")
    offer_job = offer_detection_jobs().active()
    if offer_job and offer_job.get("status") in {"queued", "running", "stopping"}:
        raise HTTPException(409, "优惠检测正在运行；两项检测共享账号接口和代理通道，请等待优惠检测结束")
    combined_job = active_combined_detection_job()
    if combined_job and combined_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "测活+测优惠正在运行；请等待合并检测结束")
    try:
        candidates = eng["load_account_health_candidates"](
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status,
            exit_country=exit_country,
            group=group, exclude_plus=True, path=eng["ACCOUNTS_FILE"],
        )
        job = account_health_detection_jobs().start(
            candidates, concurrency=account_detection_concurrency(),
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/health-check/one")
def api_account_health_check_one(body: AccountRowActionQuery) -> JSONResponse:
    """Start a health check for exactly the selected account row."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    _require_token_detection_idle("AT 检测正在运行；请等待结束后再测活")
    plan_job = active_plan_detection_job()
    if plan_job and plan_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "套餐检测正在运行；请等待结束后再测活")
    offer_job = offer_detection_jobs().active()
    if offer_job and offer_job.get("status") in {"queued", "running", "stopping"}:
        raise HTTPException(409, "优惠检测正在运行；请等待结束后再测活")
    combined_job = active_combined_detection_job()
    if combined_job and combined_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "测活+测优惠正在运行；请等待结束后再测活")
    records = eng["load_account_records_by_keys"](
        [body.key], path=eng["ACCOUNTS_FILE"],
    )
    record = records.get(body.key)
    if record is None or str(record.get("recovery_disposition") or "").lower() == "recycled":
        raise HTTPException(404, "账号不存在")
    candidate = {"key": body.key, "email": str(record.get("email") or "").strip().lower()}
    try:
        job = account_health_detection_jobs().start([candidate], concurrency=1)
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.get("/api/accounts/health-check/progress")
def api_accounts_health_check_progress() -> JSONResponse:
    return JSONResponse(
        {"ok": True, "job": account_health_detection_jobs().active()},
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/accounts/health-check/{job_id}/stop")
def api_accounts_health_check_stop(job_id: str) -> JSONResponse:
    job = account_health_detection_jobs().stop(job_id)
    if job is None:
        raise HTTPException(404, "测活任务不存在")
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/token-check")
def api_accounts_token_check(
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    concurrency: int | None = Query(None, ge=1, le=200),
) -> JSONResponse:
    """Validate ATs and repair them with Session / Refresh Token only."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    for manager, message in (
        (OFFER_DETECTION, "优惠检测正在运行；请等待结束后再测 AT"),
        (ACCOUNT_HEALTH_DETECTION, "账号测活正在运行；请等待结束后再测 AT"),
        (ACCOUNT_COMBINED_DETECTION, "测活+测优惠正在运行；请等待结束后再测 AT"),
        (ACCOUNT_PLAN_DETECTION, "套餐检测正在运行；请等待结束后再测 AT"),
    ):
        if _job_is_active(manager):
            raise HTTPException(409, message)
    try:
        candidates = eng["load_account_health_candidates"](
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status, exit_country=exit_country,
            group=group, exclude_plus=True,
            path=eng["ACCOUNTS_FILE"],
        )
        job = account_token_detection_jobs().start(
            candidates, concurrency=account_detection_concurrency(),
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse(
        {"ok": True, "job": job}, headers={"Cache-Control": "no-store"},
    )


@app.get("/api/accounts/token-check/progress")
def api_accounts_token_check_progress() -> JSONResponse:
    return JSONResponse(
        {"ok": True, "job": account_token_detection_jobs().active()},
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/accounts/token-check/{job_id}/stop")
def api_accounts_token_check_stop(job_id: str) -> JSONResponse:
    job = account_token_detection_jobs().stop(job_id)
    if job is None:
        raise HTTPException(404, "AT 检测任务不存在")
    return JSONResponse(
        {"ok": True, "job": job}, headers={"Cache-Control": "no-store"},
    )


@app.post("/api/accounts/plan-check")
def api_accounts_plan_check(
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    concurrency: int | None = Query(None, ge=1, le=200),
) -> JSONResponse:
    """Detect current plans for all accounts matching the applied filters."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    _require_token_detection_idle("AT 检测正在运行；请等待结束后再检测套餐")
    for manager, message in (
        (OFFER_DETECTION, "优惠检测正在运行；请等待结束后再检测套餐"),
        (ACCOUNT_HEALTH_DETECTION, "账号测活正在运行；请等待结束后再检测套餐"),
        (ACCOUNT_COMBINED_DETECTION, "测活+测优惠正在运行；请等待结束后再检测套餐"),
    ):
        if _job_is_active(manager):
            raise HTTPException(409, message)
    try:
        filter_args = {
            "q": q,
            "status": status,
            "registration_status": registration_status,
            "registered_age": registered_age,
            "registered_date": registered_date,
            "offer_status": offer_status,
            "exit_country": exit_country,
            "group": group,
            "exclude_plus": True,
            "path": eng["ACCOUNTS_FILE"],
        }
        job = account_plan_detection_jobs().start_from_loader(
            lambda: eng["load_account_health_candidates"](**filter_args),
            concurrency=account_detection_concurrency(),
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/plan-check/one")
def api_account_plan_check_one(body: AccountRowActionQuery) -> JSONResponse:
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    _require_token_detection_idle("AT 检测正在运行；请等待结束后再检测套餐")
    for manager, message in (
        (OFFER_DETECTION, "优惠检测正在运行；请等待结束后再检测套餐"),
        (ACCOUNT_HEALTH_DETECTION, "账号测活正在运行；请等待结束后再检测套餐"),
        (ACCOUNT_COMBINED_DETECTION, "测活+测优惠正在运行；请等待结束后再检测套餐"),
    ):
        if _job_is_active(manager):
            raise HTTPException(409, message)
    records = eng["load_account_records_by_keys"]([body.key], path=eng["ACCOUNTS_FILE"])
    record = records.get(body.key)
    if record is None or str(record.get("recovery_disposition") or "").lower() == "recycled":
        raise HTTPException(404, "账号不存在")
    candidate = {"key": body.key, "email": str(record.get("email") or "").strip().lower()}
    try:
        job = account_plan_detection_jobs().start([candidate], concurrency=1)
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.get("/api/accounts/plan-check/progress")
def api_accounts_plan_check_progress() -> JSONResponse:
    return JSONResponse(
        {"ok": True, "job": account_plan_detection_jobs().active()},
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/accounts/plan-check/{job_id}/stop")
def api_accounts_plan_check_stop(job_id: str) -> JSONResponse:
    job = account_plan_detection_jobs().stop(job_id)
    if job is None:
        raise HTTPException(404, "套餐检测任务不存在")
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/combined-check")
def api_accounts_combined_check(
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    concurrency: int | None = Query(None, ge=1, le=200),
) -> JSONResponse:
    """Run health and offer detection with one shared accounts/check request."""
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    _require_token_detection_idle("AT 检测正在运行；请等待结束后再启动合并检测")
    plan_job = active_plan_detection_job()
    if plan_job and plan_job.get("status") in DETECTION_ACTIVE_STATUSES:
        raise HTTPException(409, "套餐检测正在运行；请等待结束后再启动合并检测")
    offer_job = offer_detection_jobs().active()
    if offer_job and offer_job.get("status") in {"queued", "running", "stopping"}:
        raise HTTPException(409, "优惠检测正在运行；请等待结束后再启动合并检测")
    health_job = account_health_detection_jobs().active()
    if health_job and health_job.get("status") in {"queued", "running", "stopping"}:
        raise HTTPException(409, "账号测活正在运行；请等待结束后再启动合并检测")
    try:
        filter_args = {
            "q": q,
            "status": status,
            "registration_status": registration_status,
            "registered_age": registered_age,
            "registered_date": registered_date,
            "offer_status": offer_status,
            "exit_country": exit_country,
            "group": group,
            "exclude_plus": True,
            "path": eng["ACCOUNTS_FILE"],
        }
        job = account_combined_detection_jobs().start_from_loader(
            lambda: eng["load_account_health_candidates"](**filter_args),
            concurrency=account_detection_concurrency(),
        )
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    except RuntimeError as error:
        raise HTTPException(409, str(error)) from None
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


@app.get("/api/accounts/combined-check/progress")
def api_accounts_combined_check_progress() -> JSONResponse:
    return JSONResponse(
        {"ok": True, "job": account_combined_detection_jobs().active()},
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/accounts/combined-check/{job_id}/stop")
def api_accounts_combined_check_stop(job_id: str) -> JSONResponse:
    job = account_combined_detection_jobs().stop(job_id)
    if job is None:
        raise HTTPException(404, "测活+测优惠任务不存在")
    return JSONResponse({"ok": True, "job": job}, headers={"Cache-Control": "no-store"})


def _account_export_filters(
    eng: dict[str, Any],
    *,
    format: str,
    scope: str,
    q: str,
    status: str,
    registration_status: str,
    registered_age: str,
    registered_date: str,
    offer_status: str,
    exit_country: str,
    group: str,
) -> dict[str, Any]:
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    if scope == "complete":
        q = status = registered_age = registered_date = offer_status = exit_country = group = ""
        registration_status = "complete"
    elif scope == "all":
        q = status = registration_status = registered_age = registered_date = offer_status = exit_country = group = ""

    return {
        "export_format": format,
        "q": q,
        "status": status,
        "registration_status": registration_status,
        "registered_age": registered_age,
        "registered_date": registered_date,
        "offer_status": offer_status,
        "exit_country": exit_country,
        "group": group,
        "exclude_plus": True,
        "path": eng["ACCOUNTS_FILE"],
    }


@app.get("/api/accounts/export/count")
def api_accounts_export_count(
    format: Literal["at", "security"] = "security",
    scope: Literal["current", "complete", "all"] = "current",
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
) -> JSONResponse:
    """Preflight a private export without returning any credential value."""
    eng = engine_or_none()
    filters = _account_export_filters(
        eng, format=format, scope=scope, q=q, status=status,
        registration_status=registration_status,
        registered_age=registered_age, registered_date=registered_date,
        offer_status=offer_status,
        exit_country=exit_country,
        group=group,
    )
    try:
        exported = eng["count_account_export_rows"](**filters)
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    return JSONResponse(
        {"exported": exported, "format": format, "scope": scope},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/accounts/export")
def api_accounts_export(
    format: Literal["at", "security", "csv", "jsonl"] = "security",
    scope: Literal["current", "complete", "all"] = "current",
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    compressed: bool = True,
):
    """Stream an account export without materializing the collection in RAM."""
    eng = engine_or_none()
    filters = _account_export_filters(
        eng, format=format, scope=scope, q=q, status=status,
        registration_status=registration_status,
        registered_age=registered_age, registered_date=registered_date,
        offer_status=offer_status,
        exit_country=exit_country,
        group=group,
    )
    try:
        exported = eng["count_account_export_rows"](**filters)
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    if exported <= 0:
        detail = {
            "at": "当前范围没有已保存 AT 的账号",
            "security": "当前范围没有同时具备账号、密码和 2FA 的账号",
        }.get(format, "当前范围没有可导出的账号")
        raise HTTPException(404, detail)

    lines = eng["iter_account_export_lines"](**filters)
    chunks = _encode_account_export(lines, csv_bom=format == "csv")
    extension = {"at": "txt", "security": "txt", "csv": "csv", "jsonl": "jsonl"}[format]
    media_type = {
        "at": "text/plain; charset=utf-8",
        "security": "text/plain; charset=utf-8",
        "csv": "text/csv; charset=utf-8",
        "jsonl": "application/x-ndjson; charset=utf-8",
    }[format]
    if compressed:
        chunks = _gzip_account_export(chunks)
        extension += ".gz"
        media_type = "application/gzip"
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    export_name = "access-tokens" if format == "at" else format
    filename = f"registration-studio-accounts-{export_name}-{stamp}.{extension}"
    return StreamingResponse(
        chunks,
        media_type=media_type,
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Pragma": "no-cache",
            "X-Exported-Count": str(exported),
            "X-Export-Scope": scope,
        },
    )


@app.post("/api/accounts/profile")
def api_account_profile(body: ConfirmedProfilePayload) -> JSONResponse:
    from common.registration_profile import normalize_registration_profile

    try:
        profile = normalize_registration_profile({
            "name": body.name, "birthdate": body.birthdate, "confirmed": body.confirmed,
        })
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    return _save_account_registration_profile(body.email, profile, label="资料")


@app.put("/api/accounts/test-profile")
def api_account_test_profile(body: GeneratedTestProfilePayload) -> JSONResponse:
    from common.registration_profile import normalize_registration_profile

    try:
        profile = normalize_registration_profile({
            "name": body.name,
            "birthdate": body.birthdate,
            "source": "generated_test",
            "test_confirmed": body.test_confirmed,
            "confirmed": False,
        })
    except ValueError as error:
        raise HTTPException(400, str(error)) from None
    return _save_account_registration_profile(body.email, profile, label="测试资料")


@app.get("/api/accounts/profile-targets")
def api_account_profile_targets() -> JSONResponse:
    from account_recovery import recovery_view
    from common.account_store import account_delete_key, load_recovery_accounts

    eng = engine()
    items = []
    for record in load_recovery_accounts(eng["ACCOUNTS_FILE"]):
        view = recovery_view(record)
        key = account_delete_key(record)
        if view["recovery_pending"] and view["recovery_block_reason"] == "profile_information_required" and key:
            items.append({"key": key, "email": str(record.get("email") or "")})
    return JSONResponse({"ok": True, "count": len(items), "items": items},
                        headers={"Cache-Control": "no-store"})


@app.put("/api/accounts/test-profiles")
def api_account_test_profiles(body: GeneratedTestProfilesPayload) -> JSONResponse:
    from account_recovery import now, recovery_view
    from common.account_store import account_delete_key, load_recovery_accounts, update_account_record_fields
    from common.registration_profile import normalize_registration_profile

    profiles: dict[str, dict[str, Any]] = {}
    try:
        for item in body.profiles:
            key = item.key.strip()
            if key in profiles:
                raise HTTPException(400, "测试资料包含重复账号，请重新生成")
            profiles[key] = normalize_registration_profile({
                "name": item.name,
                "birthdate": item.birthdate,
                "source": "generated_test",
                "test_confirmed": body.test_confirmed,
                "confirmed": False,
            })
    except ValueError as error:
        raise HTTPException(400, str(error)) from None

    eng = engine()
    with JOB.lock:
        automatic = IDLE_RECOVERY
        lock = automatic.lock if automatic is not None else nullcontext()
        with lock:
            records = load_recovery_accounts(eng["ACCOUNTS_FILE"])
            record_map = {account_delete_key(record): record for record in records if account_delete_key(record)}
            missing_keys = set()
            for key, record in record_map.items():
                view = recovery_view(record)
                if view["recovery_pending"] and view["recovery_block_reason"] == "profile_information_required":
                    missing_keys.add(key)
            if not missing_keys:
                raise HTTPException(409, "当前没有需要补全资料的账号")
            if set(profiles) != missing_keys:
                raise HTTPException(409, "待补资料账号列表已变化，请重新打开弹窗后再试")
            from common.account_activity import active_account_emails
            busy = foreground_account_emails() | active_account_emails()
            if any(str(record_map[key].get("email") or "").strip().lower() in busy
                   for key in missing_keys):
                raise HTTPException(409, "部分待补资料账号正在处理中，请稍后再保存")
            current = automatic.snapshot() if automatic is not None else {}
            active_email = str(current.get("email") or "").strip().lower()
            if current.get("active") and any(
                str(record_map[key].get("email") or "").strip().lower() == active_email
                for key in missing_keys
            ):
                raise HTTPException(409, "待补资料账号正在副线程补全，请稍后再试")
            stamp = now()
            updates = {
                key: {
                    "registration_profile": profiles[key],
                    "registration_profile_required": True,
                    "recovery_next_attempt_at": 0,
                    "updated_at": stamp,
                }
                for key in missing_keys
            }
            try:
                changed, _ = update_account_record_fields(
                    updates, path=eng["ACCOUNTS_FILE"], require_all=True,
                )
            except KeyError:
                raise HTTPException(409, "账号记录已变化，请重新打开弹窗后再试") from None
            if changed != len(missing_keys):
                raise HTTPException(409, "测试资料未完整保存，请刷新后重试")
            if automatic is not None:
                automatic.wake.set()
    return JSONResponse({
        "ok": True,
        "updated": changed,
        "message": f"已为全部 {changed} 个待补账号保存测试资料，后台将继续处理。",
    }, headers={"Cache-Control": "no-store"})


def _save_account_registration_profile(email_value: str, profile: dict[str, Any], *, label: str) -> JSONResponse:
    from account_recovery import find_account, now, recovery_view
    from common.account_store import account_delete_key, update_account_records

    eng = engine()
    email = email_value.strip().lower()
    with JOB.lock:
        from common.account_activity import active_account_emails
        if email in foreground_account_emails() | active_account_emails():
            raise HTTPException(409, f"该账号正在处理中，请稍后再保存{label}")
        automatic = IDLE_RECOVERY
        lock = automatic.lock if automatic is not None else nullcontext()
        with lock:
            current = automatic.snapshot() if automatic is not None else {}
            if current.get("active") and str(current.get("email") or "").strip().lower() == email:
                raise HTTPException(409, f"该账号正在副线程补全，请稍后再保存{label}")
            record = find_account(email, eng["ACCOUNTS_FILE"])
            if not record:
                raise HTTPException(404, "账号库中没有这个邮箱")
            if not recovery_view(record)["recovery_pending"]:
                raise HTTPException(409, f"该账号已完成，无需覆盖{label}")
            try:
                changed, records = update_account_records(
                    [account_delete_key(record)],
                    {"registration_profile": profile, "registration_profile_required": True,
                     "recovery_next_attempt_at": 0, "updated_at": now()},
                    path=eng["ACCOUNTS_FILE"], require_all=True,
                )
            except KeyError:
                raise HTTPException(404, "该账号记录已变化，请刷新列表后重试") from None
            if changed != 1:
                raise HTTPException(409, f"{label}未保存，请刷新列表后重试")
            updated = next((row for row in records if str(row.get("email") or "").lower() == email), record)
            view = recovery_view(updated)
            if automatic is not None:
                automatic.wake.set()
    message = f"{label}已保存，后台将继续处理原账号。" if view["can_continue"] else f"{label}已保存；" + view["recovery_hint"]
    return JSONResponse({"ok": True, "message": message, "recovery_label": view["recovery_label"]},
                        headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/recover")
def api_account_recover(body: CredentialQuery) -> JSONResponse:
    """Queue an account for the secondary workers; never occupy registration."""
    from account_recovery import find_account, now, recovery_view
    from common.account_store import account_delete_key, update_account_records

    eng = engine()
    automatic = IDLE_RECOVERY
    if automatic is None:
        raise HTTPException(503, "副线程尚未启动，请稍后重试")
    email = body.email.strip().lower()
    with automatic.lock:
        if email in automatic._claimed_emails:
            raise HTTPException(409, "该账号已经在副线程处理中")
        record = find_account(body.email, eng["ACCOUNTS_FILE"])
        if not record:
            raise HTTPException(404, "账号库没有这个邮箱的待处理记录")
        view = recovery_view(record)
        if not view["recovery_pending"]:
            raise HTTPException(409, "这个账号已完成，无需重复补全")
        if not view["can_continue"]:
            raise HTTPException(409, view["recovery_hint"])
        try:
            changed, _records = update_account_records(
                [account_delete_key(record)],
                {"recovery_next_attempt_at": 0, "updated_at": now()},
                path=eng["ACCOUNTS_FILE"],
                require_all=True,
            )
        except KeyError:
            raise HTTPException(409, "账号记录已变化，请刷新后重试") from None
        if changed != 1:
            raise HTTPException(409, "账号未加入副线程，请刷新后重试")
        automatic.wake.set()
    return JSONResponse({
        "ok": True,
        "message": "已加入副线程补全；主注册任务不受影响",
        "idle_recovery": automatic.snapshot(),
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/retry-auto-recovery")
def api_account_retry_auto_recovery(body: CredentialQuery) -> JSONResponse:
    """Requeue an established account after the user clears an official gate."""
    from account_recovery import find_account, now, recovery_view
    from common.account_store import account_delete_key, update_account_records

    eng = engine()
    automatic = IDLE_RECOVERY
    if automatic is None:
        raise HTTPException(503, "副线程尚未启动，请稍后重试")
    email = body.email.strip().lower()
    with JOB.lock, automatic.lock:
        current = automatic.snapshot()
        if current.get("active") and str(current.get("email") or "").strip().lower() == email:
            raise HTTPException(409, "该账号已经在副线程处理中")
        record = find_account(email, eng["ACCOUNTS_FILE"])
        if not record:
            raise HTTPException(404, "账号库没有这个邮箱的待处理记录")
        view = recovery_view(record)
        if not view["recovery_pending"]:
            raise HTTPException(409, "这个账号已完成，无需重新核实")
        if not view.get("identity_retry_available") or view.get("recovery_disposition") == "recycled":
            raise HTTPException(409, "该账号当前不是可重新核实的官方验证状态")
        try:
            changed, _records = update_account_records(
                [account_delete_key(record)],
                {
                    "identity_recovery_attempts": 0,
                    "secondary_recovery_attempts": 0,
                    "auto_recovery_attempts": 0,
                    "recovery_proxy_failures": 0,
                    "recovery_next_attempt_at": 0,
                    "recovery_disposition": "",
                    "recovery_failure_kind": "",
                    "recovery_recycled_at": "",
                    "last_recovery_block_reason": "",
                    "updated_at": now(),
                },
                path=eng["ACCOUNTS_FILE"],
                require_all=True,
            )
        except KeyError:
            raise HTTPException(409, "账号记录已变化，请刷新后重试") from None
        if changed != 1:
            raise HTTPException(409, "账号未重新排队，请刷新后重试")
        automatic.wake.set()
    return JSONResponse({
        "ok": True,
        "message": "已重新加入副线程；将轮换代理核实原账号并继续补密码、会话和 TOTP",
    }, headers={"Cache-Control": "no-store"})


@app.post("/api/accounts/original-credentials")
def api_original_credentials(body: OriginalCredentialPayload) -> JSONResponse:
    from account_recovery import save_original_credentials
    eng = engine()
    with JOB.lock:
        if JOB.running:
            raise HTTPException(409, "请先结束当前任务，再导入原凭据")
        if IDLE_RECOVERY is not None:
            idle = IDLE_RECOVERY.snapshot()
            if idle["active"] and idle["email"].lower() == body.email.strip().lower():
                raise HTTPException(409, "这个账号正在副线程补全，请先暂停副线程，待当前步骤保存后再导入原凭据")
        try:
            save_original_credentials(body.email, body.password, body.totp_secret, eng["ACCOUNTS_FILE"])
        except ValueError as error:
            raise HTTPException(400, str(error)) from None
    return JSONResponse({"ok": True, "message": "原凭据已保存，尚未验证；请点击继续补全验证登录"})


@app.put("/api/accounts/auto-recovery")
def api_auto_recovery(body: AutoRecoveryPayload) -> JSONResponse:
    if IDLE_RECOVERY is None:
        raise HTTPException(503, "副线程补全服务未启动，请检查引擎与配置")
    if body.enabled and TRAFFIC_BREAKER.is_tripped():
        raise HTTPException(
            409,
            TRAFFIC_BREAKER.snapshot().get("reason") or "代理流量熔断已触发",
        )
    IDLE_RECOVERY.set_enabled(body.enabled)
    return JSONResponse({"ok": True, "idle_recovery": IDLE_RECOVERY.snapshot()})


@app.post("/api/accounts/credentials")
def api_account_credentials(body: CredentialQuery) -> JSONResponse:
    """查看单个账号的完整凭据。

    面板只监听本机回环地址，因此这里直接返回明文；
    不要把这个接口暴露到公网。
    """
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    wanted = (body.email or "").strip().lower()
    if not wanted:
        raise HTTPException(400, "请提供邮箱地址")
    from common.account_store import find_account_record
    record = find_account_record(wanted, eng["ACCOUNTS_FILE"])
    if record:
        payload = {
            "email": record.get("email"),
            "password": record.get("password") or "",
            "totp_secret": record.get("totp_secret") or "",
            "mfa_enabled": record.get("mfa_enabled"),
            "mfa_factor_type": record.get("mfa_factor_type") or "",
            "access_token": record.get("access_token") or "",
            "session_token": record.get("session_token") or "",
            "account_id": record.get("account_id") or "",
            "plan_type": record.get("plan_type") or "",
            "expires_at": record.get("expires_at") or "",
            "registration_state": record.get("registration_state") or "",
            "registered_at": record.get("registered_at") or "",
            "proxy": record.get("proxy") or "",
            "cookies": record.get("cookies") or {},
        }
        return JSONResponse(payload, headers={"Cache-Control": "no-store"})
    raise HTTPException(404, "没有找到这个邮箱的账号记录")


@app.post("/api/accounts/credential-field")
def api_account_credential_field(body: AccountCredentialFieldQuery) -> JSONResponse:
    """Return only the explicitly requested account credential.

    Account list rows contain presence flags and masked hints only.  A button
    click loads one full record by its stable key, then returns just the field
    the operator requested so unrelated credentials never enter the browser.
    """
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    records = eng["load_account_records_by_keys"](
        [body.key], path=eng["ACCOUNTS_FILE"],
    )
    record = records.get(body.key)
    if record is None:
        raise HTTPException(404, "账号不存在")

    extra: dict[str, Any] = {}
    if body.field == "security_line":
        values = tuple(
            str(record.get(field) or "").strip()
            for field in ("email", "password", "totp_secret")
        )
        if not all(values):
            raise HTTPException(409, "该账号缺少邮箱、密码或 2FA，无法复制完整凭据")
        value = "----".join(
            part.replace("\r", "").replace("\n", "") for part in values
        )
        label = "账号密码+2FA"
    elif body.field == "access_token":
        session = record.get("session") if isinstance(record.get("session"), dict) else {}
        value = str(
            record.get("access_token")
            or session.get("accessToken")
            or session.get("access_token")
            or ""
        ).strip()
        label = "AT"
    elif body.field in {"totp_secret", "totp_code"}:
        value = str(record.get("totp_secret") or "").strip()
        label = "2FA"
        if value and body.field == "totp_code":
            from common.totp import totp_code
            now = time.time()
            try:
                value = totp_code(value, now)
            except ValueError as error:
                raise HTTPException(409, str(error)) from error
            expires_at = (int(now) // 30 + 1) * 30
            extra = {
                "code": value,
                "expires_at": expires_at,
                "remaining": max(0, expires_at - int(now)),
            }
    else:
        value = str(record.get("password") or "").strip()
        label = "密码"
    if not value:
        raise HTTPException(409, f"该账号没有已保存的{label}")
    return JSONResponse(
        {"ok": True, "field": body.field, "value": value, **extra},
        headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
    )


@app.get("/api/groups")
def api_groups() -> JSONResponse:
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    return JSONResponse(
        {"items": eng["list_groups"](eng["GROUPS_FILE"])}, headers={"Cache-Control": "no-store"}
    )


@app.get("/api/pool")
def api_pool(mail_type: str = "auto") -> JSONResponse:
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    cfg = effective_config()
    mail_cfg = cfg.get("mail") if isinstance(cfg.get("mail"), dict) else {}
    provider = None if mail_type in {"", "auto", "any", "all"} else mail_type
    production = callable(eng.get("query_account_public_page")) and callable(
        eng.get("load_mailbox_account_public_views")
    )
    cached_capacity = production and (provider is None or provider in {"icloud", "icloud_api"})
    capacity_loading = False
    capacity_refreshing = False
    capacity_age_seconds: float | None = None
    if cached_capacity:
        # count_pool_capacity can wait behind dozens of writers on the
        # multi-megabyte mailbox-state file.  The status refresher already
        # performs that scan as one background singleton, so a polled panel
        # endpoint must return its newest snapshot instead of occupying an
        # AnyIO worker for minutes and spawning overlapping scans.
        _status_metrics(eng)
        with _STATUS_METRICS_LOCK:
            status_cache = dict(_STATUS_METRICS_CACHE)
            capacity_refreshing = bool(_STATUS_METRICS_REFRESHING)
            updated_at = float(_STATUS_METRICS_UPDATED_AT or 0.0)
        cached_pool = status_cache.get("pool")
        capacity = dict(cached_pool) if isinstance(cached_pool, dict) else {}
        capacity_loading = not bool(capacity)
        if updated_at:
            capacity_age_seconds = round(
                max(0.0, time.monotonic() - updated_at), 1,
            )
    else:
        capacity = eng["count_pool_capacity"](mail_cfg, provider_type=provider)
    emails = capacity.get("emails") or []
    summary = _pool_summary(capacity)
    if provider is None or provider in {"icloud", "icloud_api"}:
        if production:
            with _MAILBOX_ROWS_CACHE_LOCK:
                cached_mailboxes = list(_MAILBOX_ROWS_CACHE)
                mailbox_rows_refreshing = bool(_MAILBOX_ROWS_CACHE_REFRESHING)
            if cached_mailboxes:
                summary.update(_mailbox_issue_counts(cached_mailboxes))
                summary["issues_loading"] = False
            else:
                # The detailed mailbox list builds this cache in its own
                # background-aware path. Never make the lightweight capacity
                # endpoint rescan the 2 GB account database synchronously.
                summary.update({
                    "pending_check": 0,
                    "verification_required": 0,
                    "issues_loading": True,
                    "issues_refreshing": mailbox_rows_refreshing,
                })
        else:
            summary.update(_icloud_mailbox_issue_counts(cfg, eng))
    return JSONResponse(
        {
            **summary,
            "emails": list(emails)[:200],
            "capacity_loading": capacity_loading,
            "capacity_refreshing": capacity_refreshing,
            "capacity_age_seconds": capacity_age_seconds,
            "providers": [
                {"type": item.get("type"), "enable": item.get("enable"), "label": item.get("label")}
                for item in (mail_cfg.get("providers") or [])
                if isinstance(item, dict) and (provider is None or item.get("type") == provider)
            ],
        },
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/mailboxes")
def api_mailboxes() -> JSONResponse:
    """各 provider 的邮箱数量：配置里的 + 面板导入的。"""
    eng = engine_or_none()
    store = load_mailbox_store()
    providers: list[dict[str, Any]] = []

    config_counts: dict[str, int] = {}
    if eng:
        try:
            raw_cfg = load_engine_config()
            for entry in (raw_cfg.get("mail") or {}).get("providers") or []:
                if isinstance(entry, dict):
                    text = str(entry.get("mailboxes") or entry.get("pool") or "")
                    config_counts[str(entry.get("type") or "")] = count_mailbox_lines(text)
        except Exception:  # noqa: BLE001
            pass

    for provider_type, spec in MAILBOX_PROVIDERS.items():
        if provider_type != "icloud_api":
            continue
        imported = store.get(provider_type) or []
        providers.append(
            {
                "type": provider_type,
                "label": spec["label"],
                "hint": spec["hint"],
                "fields": spec["fields"],
                "imported": len(imported),
                "from_config": config_counts.get(provider_type, 0),
                "emails": [line.split("----", 1)[0] for line in imported[:200]],
            }
        )

    extra = [key for key in store if key not in MAILBOX_PROVIDERS and store[key]]
    return JSONResponse(
        {"providers": providers, "extra": extra, "store_path": str(MAILBOX_STORE)},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/mailboxes/cdk")
def api_mailbox_cdk_status() -> JSONResponse:
    return JSONResponse({"ok": True, "supply": mailbox_cdk_public()}, headers={"Cache-Control": "no-store"})


@app.put("/api/mailboxes/cdk")
def api_mailbox_cdk_configure(body: MailboxCDKConfigurePayload) -> JSONResponse:
    from common.mailbox_cdk_supply import SupplyError
    try:
        value = mailbox_cdk_supply().configure(enabled=body.enabled, codes=body.codes)
    except (SupplyError, ValueError) as error:
        raise HTTPException(400, str(error)) from None
    return JSONResponse({"ok": True, "supply": value}, headers={"Cache-Control": "no-store"})


def _load_icloud_mailbox_rows() -> list[dict[str, Any]]:
    eng = engine()
    from mailbox_panel import icloud_primary_addresses, list_icloud_mailboxes
    cfg = effective_config()
    # The mailbox scheduler only needs registration/recovery state.  Loading
    # the full panel public view for every alias expands tens of thousands of
    # JSON objects and used to multiply that memory once per recovery worker.
    mailbox_loader = (
        eng.get("load_mailbox_account_recovery_views")
        or eng.get("load_mailbox_account_public_views")
    )
    if callable(mailbox_loader):
        accounts = mailbox_loader(
            icloud_primary_addresses(cfg), eng["ACCOUNTS_FILE"],
        )
    else:
        accounts = eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
    return list_icloud_mailboxes(cfg, accounts, ENGINE_ROOT)


def _icloud_mailbox_rows() -> list[dict[str, Any]]:
    """Return inventory immediately after the first build and refresh stale data in back."""
    global _MAILBOX_ROWS_CACHE, _MAILBOX_ROWS_CACHE_UPDATED_AT, _MAILBOX_ROWS_CACHE_REFRESHING
    current = time.monotonic()
    with _MAILBOX_ROWS_CACHE_LOCK:
        cached = list(_MAILBOX_ROWS_CACHE)
        stale = current - _MAILBOX_ROWS_CACHE_UPDATED_AT >= 5
        if cached:
            if stale and not _MAILBOX_ROWS_CACHE_REFRESHING:
                _MAILBOX_ROWS_CACHE_REFRESHING = True

                def refresh() -> None:
                    global _MAILBOX_ROWS_CACHE, _MAILBOX_ROWS_CACHE_UPDATED_AT, _MAILBOX_ROWS_CACHE_REFRESHING
                    try:
                        value = _load_icloud_mailbox_rows()
                    except Exception:
                        with _MAILBOX_ROWS_CACHE_LOCK:
                            _MAILBOX_ROWS_CACHE_REFRESHING = False
                        return
                    with _MAILBOX_ROWS_CACHE_LOCK:
                        _MAILBOX_ROWS_CACHE = list(value)
                        _MAILBOX_ROWS_CACHE_UPDATED_AT = time.monotonic()
                        _MAILBOX_ROWS_CACHE_REFRESHING = False

                threading.Thread(
                    target=refresh, name="mailbox-inventory-refresh", daemon=True,
                ).start()
            return cached
    # Empty-cache construction is single-flight.  Ten idle-recovery workers
    # can arrive here together at startup; without this lock every worker
    # independently decoded the same 34k-account mailbox catalogue and the
    # process grew by gigabytes before the first result reached the cache.
    with _MAILBOX_ROWS_BUILD_LOCK:
        with _MAILBOX_ROWS_CACHE_LOCK:
            cached = list(_MAILBOX_ROWS_CACHE)
            if cached:
                return cached
            _MAILBOX_ROWS_CACHE_REFRESHING = True
        try:
            value = _load_icloud_mailbox_rows()
        except BaseException:
            with _MAILBOX_ROWS_CACHE_LOCK:
                _MAILBOX_ROWS_CACHE_REFRESHING = False
            raise
        with _MAILBOX_ROWS_CACHE_LOCK:
            _MAILBOX_ROWS_CACHE = list(value)
            _MAILBOX_ROWS_CACHE_UPDATED_AT = time.monotonic()
            _MAILBOX_ROWS_CACHE_REFRESHING = False
            return list(_MAILBOX_ROWS_CACHE)


@app.get("/api/mailboxes/list")
def api_icloud_mailbox_list(q: str = "", state: str = "all", page: int = Query(1, ge=1), page_size: int = Query(10, ge=1, le=100)) -> JSONResponse:
    rows = _icloud_mailbox_rows()
    keyword = q.strip().lower()
    if keyword:
        rows = [row for row in rows if any(
            keyword in " ".join(str(slot.get(key) or "") for key in ("email", "reason", "registration_label")).lower()
            for slot in [row, *row.get("aliases", [])]
        )]
    states = ("all", "available", "used", "in_use", "pending_check", "unavailable",
              "pickup_timeout", "verification_required", "failed")
    def matches(row: dict[str, Any], selected: str) -> bool:
        slots = [row, *row.get("aliases", [])]
        if selected == "available":
            return any(slot.get("state") == "available" and slot.get("enabled", True) and not slot.get("registered") and not slot.get("registration_blocked") and not slot.get("pickup_quarantined") for slot in slots)
        if selected == "verification_required":
            return any(slot.get("registration_blocked") for slot in slots)
        if selected == "pending_check":
            return any(slot.get("issue_kind") == "pending_check" for slot in slots)
        if selected == "unavailable":
            return any(slot.get("issue_kind") in {"unavailable", "supplier_unavailable"} for slot in slots)
        if selected == "failed":
            return any(slot.get("state") == "failed" or slot.get("registration_blocked") for slot in slots)
        return selected == "all" or any((slot.get("pickup_quarantined") if selected == "pickup_timeout" else slot.get("state") == selected) for slot in slots)
    state_counts = {value: sum(matches(row, value) for row in rows) for value in states}
    rows = [row for row in rows if matches(row, state)]
    total = len(rows)
    start = (page - 1) * page_size
    return JSONResponse({"items": rows[start:start + page_size], "total": total, "page": page,
                         "page_size": page_size, "state_counts": state_counts}, headers={"Cache-Control": "no-store"})


def api_mailbox_recycle_bin(
    q: str = "",
    page: int = Query(1, ge=1),
    page_size: int = Query(25, ge=1, le=100),
) -> JSONResponse:
    if engine_or_none() is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    from mailbox_panel import list_recycled_icloud_mailboxes

    items = list_recycled_icloud_mailboxes(effective_config())
    keyword = q.strip().lower()
    if keyword:
        items = [
            item for item in items
            if keyword in str(item.get("email") or "").lower()
            or keyword in str(item.get("primary_email") or "").lower()
            or keyword in str(item.get("reason") or "").lower()
        ]
    total = len(items)
    restorable_total = sum(bool(item.get("restorable")) for item in items)
    start = (page - 1) * page_size
    return JSONResponse({
        "items": items[start:start + page_size],
        "total": total,
        "restorable_total": restorable_total,
        "page": page,
        "page_size": page_size,
        "pages": max(1, (total + page_size - 1) // page_size),
    }, headers={"Cache-Control": "no-store"})


def _restore_recycled_mailbox_and_requeue(
    email: str,
    provider_ref: str = "",
) -> dict[str, Any]:
    from account_recovery import find_account, now
    from common.account_store import account_delete_key, update_account_records
    from mailbox_panel import restore_recycled_icloud_mailbox

    result = restore_recycled_icloud_mailbox(
        effective_config(), email, provider_ref,
    )
    requeued = 0
    if result.get("restored"):
        eng = engine()
        record = find_account(str(result.get("email") or email), eng["ACCOUNTS_FILE"])
        if record and str(record.get("recovery_disposition") or "") in {"recycle_pending", "recycled"}:
            changed, _records = update_account_records(
                [account_delete_key(record)],
                {
                    "secondary_recovery_attempts": 0,
                    "auto_recovery_attempts": 0,
                    "identity_recovery_attempts": 0,
                    "recovery_proxy_failures": 0,
                    "recovery_next_attempt_at": 0,
                    "recovery_disposition": "",
                    "recovery_failure_kind": "",
                    "recovery_recycled_at": "",
                    "updated_at": now(),
                },
                path=eng["ACCOUNTS_FILE"],
                require_all=True,
            )
            requeued = changed
    result["account_requeued"] = requeued
    if requeued:
        # Existing accounts are handled by account recovery, not by the
        # registration-retry queue even though the restored mailbox carries a
        # pending marker for non-account addresses.
        import mail

        mail.update_mailbox_states(
            [str(result.get("email") or email)],
            action="used",
        )
        result["mailbox_requeued"] = 0
        result["message"] = "已恢复到邮箱池并重新加入副线程补全队列。"
    reset_retries = getattr(IDLE_RECOVERY, "reset_mailbox_retries", None)
    if result.get("restored") and callable(reset_retries):
        reset_retries([str(result.get("email") or email)])
    schedule_reviews = getattr(IDLE_RECOVERY, "schedule_restored_mailbox_reviews", None)
    if result.get("restored") and not requeued and callable(schedule_reviews):
        scheduled = schedule_reviews([{
            "email": str(result.get("email") or email),
            "provider_ref": str(result.get("provider_ref") or provider_ref),
        }])
        result["mailbox_requeued"] = int(scheduled or 0)
    return result


def _restore_recycled_mailboxes_and_requeue(
    items: list[dict[str, Any]],
) -> dict[str, Any]:
    """Bulk counterpart that avoids rewriting large state files per address."""
    from account_recovery import find_account, now
    from common.account_store import account_delete_key, update_account_records
    from mailbox_panel import restore_recycled_icloud_mailboxes

    batch = restore_recycled_icloud_mailboxes(effective_config(), items)
    restored_items = list(batch.get("items") or [])
    eng = engine()
    account_keys: list[str] = []
    account_emails: set[str] = set()
    errors = list(batch.get("errors") or [])
    for row in restored_items:
        email = str(row.get("email") or "").strip().lower()
        if not email:
            continue
        try:
            record = find_account(email, eng["ACCOUNTS_FILE"])
        except Exception as error:
            errors.append({"email": email, "error": type(error).__name__})
            continue
        if record and str(record.get("recovery_disposition") or "") in {"recycle_pending", "recycled"}:
            account_keys.append(account_delete_key(record))
            account_emails.add(email)

    requeued = 0
    if account_keys:
        requeued, _records = update_account_records(
            account_keys,
            {
                "secondary_recovery_attempts": 0,
                "auto_recovery_attempts": 0,
                "identity_recovery_attempts": 0,
                "recovery_proxy_failures": 0,
                "recovery_next_attempt_at": 0,
                "recovery_disposition": "",
                "recovery_failure_kind": "",
                "recovery_recycled_at": "",
                "updated_at": now(),
            },
            path=eng["ACCOUNTS_FILE"],
            require_all=True,
        )
        # The recycle restore first changes every address to pickup_pending.
        # Account-owned addresses must be hidden from foreground registration
        # in the same operation; waiting for one of the background workers to
        # normalize it creates a race where the main dispatcher can claim it.
        if requeued:
            import mail

            mail.update_mailbox_states(account_emails, action="used")

    restored_emails = [
        str(row.get("email") or "").strip().lower()
        for row in restored_items
        if str(row.get("email") or "").strip()
    ]
    reset_retries = getattr(IDLE_RECOVERY, "reset_mailbox_retries", None)
    if restored_emails and callable(reset_retries):
        reset_retries(restored_emails)
    mailbox_rows = [
        {
            "email": str(row.get("email") or "").strip().lower(),
            "provider_ref": str(row.get("provider_ref") or ""),
        }
        for row in restored_items
        if str(row.get("email") or "").strip().lower() not in account_emails
    ]
    mailbox_requeued = 0
    schedule_reviews = getattr(IDLE_RECOVERY, "schedule_restored_mailbox_reviews", None)
    if mailbox_rows and callable(schedule_reviews):
        mailbox_requeued = int(schedule_reviews(mailbox_rows) or 0)
    return {
        "restored": int(batch.get("restored") or 0),
        "account_requeued": requeued,
        "mailbox_requeued": mailbox_requeued,
        "skipped": int(batch.get("skipped") or 0),
        "failed": len(errors),
        "errors": errors,
    }


def api_mailbox_recycle_restore(body: MailboxRecycleRestorePayload) -> JSONResponse:
    if JOB.snapshot()["running"]:
        raise HTTPException(409, "当前注册任务运行中，请在本批结束后恢复邮箱")
    try:
        result = _restore_recycled_mailbox_and_requeue(body.email, body.provider_ref)
    except ValueError as error:
        raise HTTPException(400, str(error)) from error
    if IDLE_RECOVERY is not None:
        IDLE_RECOVERY.wake.set()
    return JSONResponse(result)


def api_mailbox_recycle_restore_all() -> JSONResponse:
    if JOB.snapshot()["running"]:
        raise HTTPException(409, "当前注册任务运行中，请在本批结束后批量恢复")
    if IDLE_RECOVERY is not None and IDLE_RECOVERY.snapshot().get("active"):
        raise HTTPException(409, "副线程正在处理邮箱，请稍后再批量恢复")
    from mailbox_panel import list_recycled_icloud_mailboxes

    items = list_recycled_icloud_mailboxes(effective_config())
    restorable = [
        item for item in items
        if str(item.get("email") or "").strip() and item.get("restorable")
    ]
    result = _restore_recycled_mailboxes_and_requeue(restorable)
    restored = int(result.get("restored") or 0)
    requeued = int(result.get("account_requeued") or 0)
    mailbox_requeued = int(result.get("mailbox_requeued") or 0)
    skipped = len(items) - len(restorable) + int(result.get("skipped") or 0)
    errors = list(result.get("errors") or [])
    if IDLE_RECOVERY is not None:
        IDLE_RECOVERY.wake.set()
    message = (
        f"已恢复 {restored} 个邮箱并按 10 分钟间隔重新复查"
        f"；其中 {requeued} 个未完成账号、{mailbox_requeued} 个纯邮箱已重置为第 1/3 次"
    )
    if skipped:
        message += f"；{skipped} 个因原取件配置缺失未恢复"
    if errors:
        message += f"；{len(errors)} 个恢复失败"
    return JSONResponse({
        "ok": not errors,
        "total": len(items),
        "restored": restored,
        "account_requeued": requeued,
        "mailbox_requeued": mailbox_requeued,
        "skipped": skipped,
        "failed": len(errors),
        "errors": errors[:20],
        "message": message,
    })


@app.post("/api/mailboxes/issues/action")
def api_mailbox_issue_action(body: MailboxIssueActionPayload) -> JSONResponse:
    from mailbox_panel import act_on_mailbox_issues
    action = body.action.strip().lower()
    if action not in {"release", "delete"}:
        raise HTTPException(400, "请选择释放或删除")
    eng = engine()
    with JOB.lock:
        if JOB.running:
            raise HTTPException(409, "请先结束当前注册任务，再处理异常邮箱")
        cfg = effective_config()
        automatic = IDLE_RECOVERY.snapshot() if IDLE_RECOVERY is not None else {}
        active_email = str(automatic.get("email") or "") if automatic.get("active") else ""
        if action == "delete" and int(automatic.get("active_count") or 0) > 0:
            raise HTTPException(409, "副线程正在处理邮箱，请稍后再删除异常邮箱")
        try:
            if action == "delete":
                result = _delete_mailbox_issues_now(active_email=active_email)
            else:
                accounts = eng["load_account_public_views"](None, eng["ACCOUNTS_FILE"])
                result = act_on_mailbox_issues(
                    cfg, accounts, ENGINE_ROOT, action=action,
                    backup_root=DATA_DIR / "issue_action_backups", active_email=active_email,
                )
        except ValueError as error:
            raise HTTPException(400, str(error)) from None
        except OSError:
            raise HTTPException(500, "异常邮箱处理未完成，原记录和备份已保留，请刷新后重试") from None
    return JSONResponse(result, headers={"Cache-Control": "no-store"})


@app.post("/api/mailbox/messages")
def api_icloud_messages(body: MailboxActionPayload) -> JSONResponse:
    engine()
    from mailbox_panel import read_icloud_messages
    try:
        return JSONResponse(read_icloud_messages(effective_config(), body.email, body.provider_ref, body.limit), headers={"Cache-Control": "no-store"})
    except ValueError as error:
        raise HTTPException(400, str(error)) from None


@app.post("/api/mailbox/check")
def api_icloud_check(body: MailboxActionPayload) -> JSONResponse:
    engine()
    from mailbox_panel import read_icloud_messages
    try:
        result = read_icloud_messages(effective_config(), body.email, body.provider_ref, 10, confirm_delivery=True)
        cleared = bool(result.get("quarantine_cleared"))
        return JSONResponse({
            "ok": True, "quarantine_cleared": cleared,
            "message": ("已确认收到隔离后的新邮件，已解除收码超时隔离"
                        if cleared else "取件链接可访问，未能确认隔离后的新邮件，保留原状态"),
        }, headers={"Cache-Control": "no-store"})
    except ValueError as error:
        raise HTTPException(400, str(error)) from None


@app.post("/api/mailbox/restore")
def api_icloud_restore(body: MailboxActionPayload) -> JSONResponse:
    if JOB.snapshot()["running"]:
        raise HTTPException(409, "请先结束当前注册任务，再移回可用")
    automatic = IDLE_RECOVERY
    with automatic.lock if automatic is not None else nullcontext():
        current = automatic.snapshot() if automatic is not None else {}
        email = body.email.strip().lower()
        if current.get("active") and str(current.get("email") or "").strip().lower() == email:
            raise HTTPException(409, "该邮箱正在后台处理中，请等待本次处理结束")
        slots = [slot for row in _icloud_mailbox_rows() for slot in [row, *row.get("aliases", [])]]
        target = next((slot for slot in slots if slot["email"] == email and (not body.provider_ref or slot["provider_ref"] == body.provider_ref)), None)
        if target is None:
            raise HTTPException(404, "邮箱不在已导入的 iCloud 邮箱池中")
        if target["registered"] or target.get("registration_blocked") or target.get("state") in {"in_use", "auto_retry_reserved"}:
            raise HTTPException(409, "该邮箱已建立账号或正在处理，请等待当前步骤结束")
        from mailbox_panel import restore_icloud_mailbox
        return JSONResponse(restore_icloud_mailbox(effective_config(), body.email, body.provider_ref))


@app.post("/api/mailboxes/import")
def api_mailboxes_import(body: MailboxImportPayload) -> JSONResponse:
    provider_type = (body.provider_type or "").strip()
    if provider_type not in MAILBOX_PROVIDERS:
        raise HTTPException(400, f"不支持的邮箱类型：{provider_type or '空'}")
    if not (body.text or "").strip():
        raise HTTPException(400, "请粘贴要导入的邮箱内容")

    good, bad = parse_mailbox_lines(body.text, provider_type)
    if not good:
        raise HTTPException(
            400,
            f"没有可导入的有效行。格式应为 {MAILBOX_PROVIDERS[provider_type]['hint']}",
        )

    added, duplicate, imported_total = add_mailbox_store_lines(provider_type, good)

    return JSONResponse(
        {
            "ok": True,
            "provider_type": provider_type,
            "added": added,
            "duplicate": duplicate,
            "invalid": len(bad),
            "invalid_examples": bad[:5],
            "total": imported_total + config_counts_for(provider_type),
        }
    )


def config_counts_for(provider_type: str) -> int:
    """config.yaml 里该 provider 已有的邮箱数量。"""
    eng = engine_or_none()
    if not eng:
        return 0
    try:
        cfg = load_engine_config()
    except Exception:  # noqa: BLE001
        return 0
    for entry in (cfg.get("mail") or {}).get("providers") or []:
        if isinstance(entry, dict) and str(entry.get("type") or "") == provider_type:
            text = str(entry.get("mailboxes") or entry.get("pool") or "")
            return count_mailbox_lines(text)
    return 0


@app.post("/api/mailboxes/clear")
def api_mailboxes_clear(body: MailboxClearPayload) -> JSONResponse:
    from engine.common.rust_cdk_bridge import exclusive_json_lock
    provider_type = (body.provider_type or "").strip()
    if provider_type == "icloud_api":
        raise HTTPException(410, "邮箱回收站已移除，不再支持批量移入后恢复")
    with _MAILBOX_STORE_LOCK, exclusive_json_lock(MAILBOX_STORE):
        store = load_mailbox_store()
        removed = len(store.pop(provider_type, []) or [])
        save_mailbox_store(store)
    return JSONResponse({"ok": True, "removed": removed})


@app.get("/api/proxies")
def api_proxies() -> JSONResponse:
    eng = engine_or_none()
    store = load_proxy_store()
    lines = store["lines"]
    countries: dict[str, int] = {}
    for line in lines:
        code = eng["country_code_from_proxy"](line) if eng else ""
        countries[code or "未识别"] = countries.get(code or "未识别", 0) + 1
    return JSONResponse(
        {
            "enabled": store["enabled"],
            "mode": "country_pool",
            "provider": "b2proxy",
            "country": store["country"],
            "count": len(lines),
            "countries": countries,
            "providers": {"b2proxy": len(lines)},
            "pool_file": str(PROXY_POOL_FILE),
        },
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/proxies/import")
def api_proxies_import(body: ProxyImportPayload) -> JSONResponse:
    eng = engine_or_none()
    if eng is None:
        raise HTTPException(503, f"引擎不可用：{_ENGINE_ERROR}")
    if not (body.text or "").strip():
        raise HTTPException(400, "请粘贴要导入的代理")
    country = body.country.strip().upper()
    if len(country) != 2 or not country.isalpha():
        raise HTTPException(400, "B2Proxy 国家代码必须是两个英文字母")

    normalized = eng["normalize_proxy_url"]
    good: list[str] = []
    bad: list[str] = []
    for raw in (body.text or "").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        value = normalized(line)
        # 必须有 host:port 才认
        if not value or "://" not in value or ":" not in value.split("://", 1)[-1]:
            bad.append(line)
            continue
        good.append(value)

    if not good:
        raise HTTPException(400, "没有可导入的有效代理，格式应为 socks5h://user:pass@host:port")

    store = load_proxy_store()
    current = store["lines"]
    known = set(current)
    added: list[str] = []
    duplicate = 0
    for line in good:
        if line in known:
            duplicate += 1
            continue
        known.add(line)
        added.append(line)

    countries: dict[str, int] = {}
    for line in added:
        code = eng["country_code_from_proxy"](line) or ""
        if code:
            countries[code] = countries.get(code, 0) + 1

    store["lines"] = list(current) + added
    store["enabled"] = True
    store["provider"] = "b2proxy"
    store["mode"] = "country_pool"
    if not store.get("country"):
        store["country"] = country
    save_proxy_store(store)

    return JSONResponse(
        {
            "ok": True,
            "added": len(added),
            "duplicate": duplicate,
            "invalid": len(bad),
            "invalid_examples": bad[:5],
            "total": len(store["lines"]),
            "countries": countries,
            "country": store["country"],
        }
    )


@app.put("/api/proxies/settings")
def api_proxies_settings(body: ProxySettingsPayload) -> JSONResponse:
    store = load_proxy_store()
    if body.enabled is not None:
        store["enabled"] = bool(body.enabled)
    if body.mode is not None:
        mode = body.mode.strip().lower()
        if mode != "country_pool":
            raise HTTPException(400, "B2Proxy 只能使用指定国家池模式")
    store["mode"] = "country_pool"
    store["provider"] = "b2proxy"
    if body.country is not None:
        country = body.country.strip().upper()
        if country and (len(country) != 2 or not country.isalpha()):
            raise HTTPException(400, "国家代码必须是两个英文字母")
        store["country"] = country
    validate_proxy_group_selection(store)
    save_proxy_store(store)
    return JSONResponse({
        "ok": True,
        **{k: store[k] for k in ("enabled", "mode", "country")},
        "provider": "b2proxy",
    })


@app.post("/api/proxies/clear")
def api_proxies_clear() -> JSONResponse:
    store = load_proxy_store()
    removed = len(store["lines"])
    store["lines"] = []
    store["enabled"] = False
    save_proxy_store(store)
    return JSONResponse({"ok": True, "removed": removed})


def network_audit_snapshot() -> dict[str, Any]:
    """Return counters plus current routing without exposing proxy secrets."""
    try:
        cfg = effective_config()
    except Exception:
        cfg = {}
    proxy_cfg = cfg.get("proxy") if isinstance(cfg.get("proxy"), dict) else {}
    registration_cfg = (
        cfg.get("registration") if isinstance(cfg.get("registration"), dict) else {}
    )
    settings = load_network_settings(registration_cfg)
    proxy_store = load_proxy_store()
    proxy_enabled = bool(proxy_store.get("enabled"))
    configured = bool(proxy_store.get("lines"))
    dynamic_route = "proxy" if proxy_enabled else "direct"
    routes = {
        "registration": dynamic_route,
        "account_recovery": dynamic_route,
        "account_health": dynamic_route,
        "browser_egress_check": dynamic_route,
        "mail_pickup": "direct",
        "mailbox_cdk_supply": "direct",
        "chatgpt2api": "direct",
        "browser_page_traffic": "external",
        "local_control": "local",
        "other_network": "direct",
    }
    result = NETWORK_AUDIT.snapshot(current_routes=routes, settings=settings)
    mode = "country_pool"
    country = str(proxy_store.get("country") or "").strip().upper()
    result["settings"] = {
        "proxy_enabled": proxy_enabled,
        "proxy_ready": bool(configured),
        "proxy_count": len(proxy_store.get("lines") or []),
        "proxy_mode": mode,
        "proxy_country": country,
        **settings,
    }
    result["routing_summary"] = {
        route: sum(1 for value in routes.values() if value == route)
        for route in ("proxy", "direct", "external", "local")
    }
    traffic_breaker = TRAFFIC_BREAKER.snapshot()
    result["traffic_breaker"] = traffic_breaker
    if proxy_enabled and not configured:
        result["warnings"].insert(0, "代理已启用但没有检测到可用线路，新任务可能持续失败重试。")
    if traffic_breaker.get("tripped"):
        result["warnings"].insert(
            0,
            str(traffic_breaker.get("reason") or "代理流量熔断已触发，所有新任务已停止。"),
        )
    return result


@app.get("/api/network/usage")
def api_network_usage() -> JSONResponse:
    return JSONResponse(network_audit_snapshot(), headers={"Cache-Control": "no-store"})


@app.post("/api/network/usage/reset")
def api_network_usage_reset() -> JSONResponse:
    NETWORK_AUDIT.reset()
    return JSONResponse({"ok": True, **network_audit_snapshot()})


@app.put("/api/network/settings")
def api_network_settings(body: NetworkSettingsPayload) -> JSONResponse:
    country = body.proxy_country.strip().upper()
    if country and (len(country) != 2 or not country.isalpha()):
        raise HTTPException(400, "国家代码必须是两个英文字母")
    proxy_store = load_proxy_store()
    proxy_store["enabled"] = bool(body.proxy_enabled)
    proxy_store["mode"] = body.proxy_mode
    proxy_store["country"] = country
    validate_proxy_group_selection(proxy_store)
    save_proxy_store(proxy_store)
    save_network_settings({
        "economy_mode": body.economy_mode,
        "economy_proxy_retries": body.economy_proxy_retries,
    })
    return JSONResponse({"ok": True, **network_audit_snapshot()})


def _normalize_sms_batch_totp(value: str) -> str:
    """Return a raw Base32 TOTP secret without retaining a pasted URI."""
    raw = str(value or "").strip()
    if raw.lower().startswith("otpauth://"):
        try:
            from urllib.parse import parse_qs, urlparse

            raw = str((parse_qs(urlparse(raw).query).get("secret") or [""])[0])
        except Exception:
            raw = ""
    else:
        match = re.search(r"(?i)/2fa/([A-Z2-7\s-]+)", raw)
        if match:
            raw = match.group(1)
    return re.sub(r"[\s-]+", "", raw).upper()


def _parse_sms_batch_entries(text: str) -> list[dict[str, str]]:
    """Validate the complete paste before any account is submitted.

    The returned dictionaries contain secrets and therefore must only be held
    by the short-lived worker thread.  Public job state is built separately.
    """
    entries: list[dict[str, str]] = []
    seen: set[str] = set()
    for line_number, raw_line in enumerate(str(text or "").splitlines(), 1):
        line = raw_line.strip()
        if not line:
            continue
        parts = [part.strip() for part in line.split("----", 2)]
        if len(parts) != 3:
            raise HTTPException(
                422,
                f"第 {line_number} 行格式不正确，请使用：邮箱----密码----2FA",
            )
        email, password, raw_totp = parts
        email = email.lower()
        if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", email):
            raise HTTPException(422, f"第 {line_number} 行邮箱格式不正确")
        if not password:
            raise HTTPException(422, f"第 {line_number} 行缺少密码")
        totp_secret = _normalize_sms_batch_totp(raw_totp)
        if not re.fullmatch(r"[A-Z2-7]{16,128}", totp_secret):
            raise HTTPException(422, f"第 {line_number} 行 2FA 密钥格式不正确")
        if email in seen:
            continue
        seen.add(email)
        entries.append(
            {"email": email, "password": password, "totp_secret": totp_secret}
        )
        if len(entries) > 500:
            raise HTTPException(422, "单次接码最多 500 个账号")
    if not entries:
        raise HTTPException(400, "请填写需要接码的账号")
    return entries


def _sms_batch_safe_text(value: Any, *secrets_to_hide: str) -> str:
    """Remove credentials, provider tokens, phone numbers and OTPs from UI text."""
    text = str(value or "").replace("\r", " ").replace("\n", " ")
    for secret in secrets_to_hide:
        secret = str(secret or "")
        if secret:
            text = text.replace(secret, "***")
    lowered = text.lower()
    if "curl: (28)" in lowered or (
        "operation timed out" in lowered and "0 bytes received" in lowered
    ):
        text = "代理线路连接 OpenAI 超时（30 秒未收到响应）"
    elif "curl: (97)" in lowered or "socks5 connection" in lowered:
        text = "代理线路无法连接 OpenAI（SOCKS5 连接失败）"
    # Exact credentials are removed before any length bound is applied.  If a
    # long password crossed the old 500-character boundary, truncating first
    # could leave a credential prefix that no longer matched the full secret.
    text = text[:2_000]
    text = re.sub(
        r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+",
        "Bearer ***",
        text,
    )
    text = re.sub(
        r"(?i)((?:api[_-]?key|authorization|bearer|password|totp|secret|token)\s*[:=]\s*)\S+",
        r"\1***",
        text,
    )
    text = re.sub(r"\b[A-Z2-7]{16,128}\b", "[2FA已隐藏]", text)
    text = re.sub(r"(?<!\d)\d{6}(?!\d)", "[验证码已隐藏]", text)
    text = re.sub(
        r"(?<!\d)\+?\d{7,15}(?!\d)",
        lambda match: "***" + re.sub(r"\D", "", match.group(0))[-4:],
        text,
    )
    return text[:500]


def _sms_batch_log(
    job_id: str,
    *,
    email: str = "",
    stage: str = "",
    message: Any = "",
    level: str = "info",
    http_status: Any = 0,
    provider_status: Any = "",
    response: Any = "",
    retry_after: Any = "",
    secrets_to_hide: tuple[str, ...] = (),
) -> None:
    """Append one bounded, redacted task log without bloating job snapshots."""
    safe_level = str(level or "info").strip().lower()
    if safe_level not in {"info", "success", "warning", "error"}:
        safe_level = "info"
    try:
        safe_http_status = max(0, int(http_status or 0))
    except (TypeError, ValueError):
        safe_http_status = 0
    safe_email = str(email or "").strip().lower()[:320]
    safe_stage = _sms_batch_safe_text(stage, *secrets_to_hide)[:80]
    safe_message = _sms_batch_safe_text(message, *secrets_to_hide)
    safe_provider = _sms_batch_safe_text(provider_status, *secrets_to_hide)[:120]
    safe_response = _sms_batch_safe_text(response, *secrets_to_hide)
    safe_retry = _sms_batch_safe_text(retry_after, *secrets_to_hide)[:80]
    with _SMS_BATCH_LOCK:
        if job_id not in _SMS_BATCH_JOBS:
            return
        sequence = int(_SMS_BATCH_LOG_SEQUENCES.get(job_id) or 0) + 1
        _SMS_BATCH_LOG_SEQUENCES[job_id] = sequence
        logs = _SMS_BATCH_LOGS.setdefault(
            job_id,
            deque(maxlen=_SMS_BATCH_LOG_LIMIT),
        )
        logs.append({
            "seq": sequence,
            "time": now_iso(),
            "email": safe_email,
            "stage": safe_stage,
            "level": safe_level,
            "message": safe_message,
            "http_status": safe_http_status,
            "provider_status": safe_provider,
            "response": safe_response,
            "retry_after": safe_retry,
        })


def _sms_batch_logs_snapshot(
    job_id: str,
    *,
    after: int = 0,
    limit: int = 200,
) -> tuple[list[dict[str, Any]], int, bool]:
    safe_after = max(0, int(after or 0))
    safe_limit = max(1, min(500, int(limit or 200)))
    with _SMS_BATCH_LOCK:
        if job_id not in _SMS_BATCH_JOBS:
            raise KeyError(job_id)
        source = list(_SMS_BATCH_LOGS.get(job_id) or ())
        rows = [row for row in source if int(row.get("seq") or 0) > safe_after]
        selected = copy.deepcopy(rows[:safe_limit])
        latest = int(_SMS_BATCH_LOG_SEQUENCES.get(job_id) or 0)
    return selected, latest, len(rows) > len(selected)


def _sms_batch_activation_update(
    job_id: str,
    email: str,
    payload: dict[str, Any],
) -> None:
    """Track purchased numbers for the operator, including estimated expiry."""
    activation_id = str((payload or {}).get("activation_id") or "").strip()[:120]
    if not activation_id:
        return
    event = str((payload or {}).get("event") or "").strip().lower()
    raw_phone = str(
        (payload or {}).get("phone_number")
        or (payload or {}).get("phone")
        or ""
    ).strip()
    phone_digits = re.sub(r"\D", "", raw_phone)
    phone_number = f"+{phone_digits}" if 7 <= len(phone_digits) <= 15 else ""
    try:
        price = max(0.0, float((payload or {}).get("price") or 0))
    except (TypeError, ValueError):
        price = 0.0
    now_epoch = time.time()
    try:
        rented_at_epoch = max(
            0.0,
            float((payload or {}).get("rented_at_epoch") or now_epoch),
        )
    except (TypeError, ValueError):
        rented_at_epoch = now_epoch
    try:
        estimated_expires_at_epoch = max(
            rented_at_epoch,
            float(
                (payload or {}).get("estimated_expires_at_epoch")
                or rented_at_epoch + _SMS_ACTIVATION_ESTIMATED_LIFETIME_SECONDS
            ),
        )
    except (TypeError, ValueError):
        estimated_expires_at_epoch = (
            rented_at_epoch + _SMS_ACTIVATION_ESTIMATED_LIFETIME_SECONDS
        )
    status_by_event = {
        "prewarm_rented": "号码预热中",
        "prewarm_wait": "等待号码预热完成",
        "prewarm_assigned": "预热完成，已分配",
        "prewarm_recycle_queued": "未使用，等待后台回收",
        "prewarm_recycle_failed": "预热号码回收排队失败",
        "rented": "号码已购买",
        "shared_waiting_first": "等待账号 1 绑定",
        "shared_waiting_second": "账号 1 已绑定，等待账号 2",
        "shared_second_sending": "正在尝试绑定账号 2",
        "waiting_code": "等待短信验证码",
        "wait_progress": "等待短信验证码",
        "finished": "手机绑定成功",
        "shared_finalized": "号码激活已完成",
        "recycle_queued": "等待后台回收",
        "recycle_queue_failed": "回收排队失败",
        "cancelled": "已取消并回收",
        "cancel_failed": "取消失败",
    }
    with _SMS_BATCH_LOCK:
        job = _SMS_BATCH_JOBS.get(job_id)
        if not job:
            return
        activations = job.setdefault("activations", [])
        item = next(
            (
                row for row in activations
                if str(row.get("activation_id") or "") == activation_id
            ),
            None,
        )
        if item is None:
            item = {
                "activation_id": activation_id,
                "phone_number": phone_number,
                "country": str((payload or {}).get("country") or "")[:16],
                "country_name": str((payload or {}).get("country_name") or "")[:80],
                "price": price,
                "currency": str((payload or {}).get("currency") or "USD")[:12],
                "service": str((payload or {}).get("service") or "dr")[:32],
                "status": status_by_event.get(event, "处理中"),
                "accounts": [],
                "rented_at_epoch": rented_at_epoch,
                "estimated_expires_at_epoch": estimated_expires_at_epoch,
                "updated_at_epoch": now_epoch,
            }
            activations.append(item)
        if phone_number:
            item["phone_number"] = phone_number
        for key, bound in (
            ("country", 16), ("country_name", 80),
            ("currency", 12), ("service", 32),
        ):
            value = str((payload or {}).get(key) or "").strip()
            if value:
                item[key] = value[:bound]
        if price > 0:
            item["price"] = price
        if (payload or {}).get("ready_at_epoch") is not None:
            try:
                item["ready_at_epoch"] = max(
                    0.0,
                    float((payload or {}).get("ready_at_epoch") or 0),
                )
            except (TypeError, ValueError):
                pass
        item["rented_at_epoch"] = rented_at_epoch
        item["estimated_expires_at_epoch"] = estimated_expires_at_epoch
        account = str(email or "").strip().lower()[:320]
        accounts = item.setdefault("accounts", [])
        if account and account not in accounts:
            accounts.append(account)
        explicit_status = str((payload or {}).get("display_status") or "").strip()
        if explicit_status:
            item["status"] = _sms_batch_safe_text(explicit_status)[:80]
        elif event in status_by_event:
            item["status"] = status_by_event[event]
        item["updated_at_epoch"] = now_epoch
        if (
            event in {"shared_finalized", "cancelled"}
            or (event == "finished" and not (payload or {}).get("shared_phone_test"))
        ):
            item["completed_at_epoch"] = now_epoch


def _sms_batch_prewarm_event(job_id: str, payload: dict[str, Any]) -> None:
    """Project pool lifecycle events into the public job and bounded log."""

    data = dict(payload or {})
    event = str(data.get("event") or "").strip().lower()
    _sms_batch_activation_update(job_id, "", data)
    with _SMS_BATCH_LOCK:
        job = _SMS_BATCH_JOBS.get(job_id)
        if not job:
            return
        state = job.setdefault("prewarm", {})
        state["state"] = {
            "prewarm_started": "warming",
            "prewarm_rented": "warming",
            "prewarm_assigned": "running",
            "prewarm_closed": "closed",
        }.get(event, str(state.get("state") or "warming"))
        if event == "prewarm_started":
            state["target_count"] = max(
                1,
                int(data.get("requested_count") or state.get("target_count") or 1),
            )
            state["prewarm_seconds"] = max(
                0,
                int(data.get("prewarm_seconds") or state.get("prewarm_seconds") or 0),
            )
        elif event == "prewarm_rented":
            state["purchased"] = int(state.get("purchased") or 0) + 1
        elif event == "prewarm_assigned":
            state["assigned"] = int(state.get("assigned") or 0) + 1
        elif event == "prewarm_recycle_queued":
            state["recycle_queued"] = int(state.get("recycle_queued") or 0) + 1
        elif event in {"prewarm_error", "prewarm_recycle_failed"}:
            state["failed"] = int(state.get("failed") or 0) + 1
            state["last_error"] = _sms_batch_safe_text(
                data.get("provider_status") or data.get("display_status") or "预热失败",
            )
        elif event == "prewarm_closed":
            for key in (
                "purchased", "ready", "warming", "pending_purchase", "assigned",
                "recycle_queued", "purchase_failures", "last_error", "closed",
            ):
                if key in data:
                    state[key] = data[key]
    if event in {
        "prewarm_started", "prewarm_rented", "prewarm_assigned",
        "prewarm_recycle_queued", "prewarm_recycle_failed", "prewarm_error",
        "prewarm_closed",
    }:
        label = {
            "prewarm_started": "号码预热池已启动",
            "prewarm_rented": "已购买预热号码",
            "prewarm_assigned": "成熟号码已分配给账号",
            "prewarm_recycle_queued": "未使用预热号码已进入回收队列",
            "prewarm_recycle_failed": "预热号码回收排队失败",
            "prewarm_error": "预热号码购买失败",
            "prewarm_closed": "号码预热池已关闭",
        }.get(event, event)
        _sms_batch_log(
            job_id,
            stage="号码预热",
            message=data.get("display_status") or label,
            level=(
                "error"
                if event in {"prewarm_error", "prewarm_recycle_failed"}
                else "warning" if event == "prewarm_recycle_queued" else "info"
            ),
            provider_status=data.get("provider_status"),
        )


def _sms_batch_snapshot(job_id: str) -> dict[str, Any] | None:
    with _SMS_BATCH_LOCK:
        job = _SMS_BATCH_JOBS.get(str(job_id or ""))
        snapshot = copy.deepcopy(job) if job else None
    if snapshot is not None:
        snapshot["server_now_epoch"] = time.time()
    return snapshot


def _sms_batch_update(job_id: str, index: int, **fields: Any) -> None:
    with _SMS_BATCH_LOCK:
        job = _SMS_BATCH_JOBS.get(job_id)
        if not job or index < 0 or index >= len(job.get("items") or []):
            return
        item = job["items"][index]
        for key, value in fields.items():
            if key in {"stage", "result", "error"}:
                item[key] = _sms_batch_safe_text(value)
            elif key in {"status", "phone_status", "provider_status", "phone_mask"}:
                item[key] = str(value or "")[:80]
            elif key in {
                "phone_attempt", "phone_attempts", "wait_timeout_seconds",
                "poll_count", "provider_errors", "resend_count", "cancel_attempts",
            }:
                try:
                    item[key] = max(0, int(value or 0))
                except (TypeError, ValueError):
                    item[key] = 0
            elif key in {"countdown_started_at", "countdown_deadline_at"}:
                try:
                    item[key] = max(0.0, float(value or 0))
                except (TypeError, ValueError):
                    item[key] = 0.0
        items = job["items"]
        terminal = {"success", "failed", "cancelled"}
        if item.get("status") in terminal:
            item["countdown_started_at"] = 0.0
            item["countdown_deadline_at"] = 0.0
        job["done"] = sum(row.get("status") in terminal for row in items)
        job["success"] = sum(row.get("status") == "success" for row in items)
        job["failed"] = sum(row.get("status") == "failed" for row in items)
        job["cancelled"] = sum(row.get("status") == "cancelled" for row in items)


def _prune_sms_batch_jobs() -> None:
    """Retain a few secret-free summaries; raw credentials are never retained."""
    with _SMS_BATCH_LOCK:
        finished = sorted(
            (
                (job_id, job)
                for job_id, job in _SMS_BATCH_JOBS.items()
                if str(job.get("status") or "") not in {"running", "stopping"}
            ),
            key=lambda pair: str(pair[1].get("started_at") or ""),
            reverse=True,
        )
        for job_id, _job in finished[5:]:
            _SMS_BATCH_JOBS.pop(job_id, None)
            _SMS_BATCH_STOPS.pop(job_id, None)
            _SMS_BATCH_THREADS.pop(job_id, None)
            _SMS_BATCH_LOGS.pop(job_id, None)
            _SMS_BATCH_LOG_SEQUENCES.pop(job_id, None)


def _join_sms_batch_threads(timeout: float = 15.0) -> int:
    """Give stopped SMS workers a bounded window to cancel rented numbers."""
    deadline = time.monotonic() + max(0.0, float(timeout))
    with _SMS_BATCH_LOCK:
        threads = list(_SMS_BATCH_THREADS.values())
    joined = 0
    current = threading.current_thread()
    for thread in threads:
        if thread is current or not thread.is_alive():
            continue
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        thread.join(remaining)
        if not thread.is_alive():
            joined += 1
    return joined


def _run_sms_batch_job_inner(
    job_id: str,
    entries: list[dict[str, str]],
    concurrency: int,
    mode: str = "normal",
) -> None:
    """Log in pasted accounts and complete the official phone gate when asked."""
    # Import the embedded engine only in the worker so app startup stays light.
    eng = engine()
    if str(ENGINE_ROOT) not in sys.path:
        sys.path.insert(0, str(ENGINE_ROOT))
    from common.account_store import find_account_record, upsert_account_record
    from proxy_util import is_proxy_transport_error, resolve_proxy_pool
    from register.protocol import (
        SharedPhoneTestCoordinator,
        _account_fingerprint,
        login_with_password_totp_one,
    )
    from register.protocol_runtime import ProtocolRuntimeSettings
    from register.sessions import JobCancelled

    stop_event = _SMS_BATCH_STOPS[job_id]
    config = effective_config()
    sms_config = load_hero_sms_config()
    proxy_config = config.get("proxy") if isinstance(config.get("proxy"), dict) else {}
    proxies = resolve_proxy_pool(proxy_config) or [""]
    registration = (
        dict(config.get("registration"))
        if isinstance(config.get("registration"), dict)
        else {}
    )
    # Credential login plus Codex phone authorization can legitimately outlive
    # the ordinary registration request timeout.
    try:
        configured_timeout = int(registration.get("protocol_account_timeout") or 0)
    except (TypeError, ValueError):
        configured_timeout = 0
    registration["protocol_account_timeout"] = max(360, configured_timeout)
    runtime = ProtocolRuntimeSettings.from_config(registration)
    accounts_path = eng["ACCOUNTS_FILE"]
    shared_phone_test = str(mode or "normal") == "shared_phone_test"
    shared_coordinator = (
        SharedPhoneTestCoordinator(sms_config) if shared_phone_test else None
    )
    prewarm_pool: HeroSmsPrewarmPool | None = None
    if bool(sms_config.get("prewarm_enabled")) and not shared_phone_test:
        prewarm_pool = HeroSmsPrewarmPool(
            sms_config,
            count=int(sms_config.get("prewarm_count") or 1),
            wait_timeout=int(sms_config.get("timeout") or 90),
            stop_check=stop_event.is_set,
            event=lambda payload: _sms_batch_prewarm_event(job_id, payload),
        )
        sms_config["_prewarm_pool"] = prewarm_pool
        prewarm_pool.start()

    _sms_batch_log(
        job_id,
        stage="任务启动",
        message=(
            "双账号同号测试已启动：两个账号并发登录，只购买一个手机号，按输入顺序绑定"
            if shared_phone_test
            else (
                f"普通批量接码已启动，并发 {max(1, int(concurrency))}；"
                f"安全预热池 {prewarm_pool.target_count} 个，号码成熟需 "
                f"{prewarm_pool.prewarm_seconds} 秒"
                if prewarm_pool is not None
                else f"普通批量接码已启动，并发 {max(1, int(concurrency))}"
            )
        ),
    )

    def run_one(index: int, entry: dict[str, str]) -> None:
        email = entry["email"]
        password = entry["password"]
        totp_secret = entry["totp_secret"]
        shared_slot = index + 1 if shared_phone_test else 0

        def abort_shared(reason: str) -> None:
            if shared_coordinator is not None:
                shared_coordinator.abort_slot(shared_slot, reason)

        if stop_event.is_set():
            _sms_batch_update(
                job_id,
                index,
                status="cancelled",
                stage="已停止",
                result="已取消",
            )
            abort_shared("任务在账号登录前已停止")
            return
        first_proxy = proxies[index % len(proxies)]
        original = dict(find_account_record(email, accounts_path) or {})
        last_error = ""
        last_error_raw = ""
        fingerprint = _account_fingerprint(
            original or {"email": email}, first_proxy,
        )
        device_id = str(original.get("device_id") or "").strip()
        try:
            configured_proxy_retries = int(
                registration.get("protocol_login_retries") or 1
            )
        except (TypeError, ValueError):
            configured_proxy_retries = 1
        proxy_attempts = (
            max(2, min(3, configured_proxy_retries + 1))
            if first_proxy
            else 1
        )

        last_logged_stage = ""

        def task_event(_task_index: int, _status: str | None = None, **fields: Any) -> None:
            nonlocal last_logged_stage
            stage = fields.get("step") or fields.get("error") or "处理中"
            _sms_batch_update(
                job_id,
                index,
                status="running",
                stage=_sms_batch_safe_text(stage, password, totp_secret),
            )
            safe_stage = _sms_batch_safe_text(stage, password, totp_secret)
            if safe_stage and safe_stage != last_logged_stage:
                last_logged_stage = safe_stage
                _sms_batch_log(
                    job_id,
                    email=email,
                    stage="账号流程",
                    message=safe_stage,
                    level="error" if fields.get("error") else "info",
                    secrets_to_hide=(password, totp_secret),
                )

        def sms_activation_event(payload: dict[str, Any]) -> None:
            event = str((payload or {}).get("event") or "")
            attempt = max(0, int((payload or {}).get("attempt") or 0))
            max_attempts = max(
                attempt,
                int((payload or {}).get("max_attempts") or sms_config.get("max_attempts") or 0),
            )
            update: dict[str, Any] = {
                "phone_attempt": attempt,
                "phone_attempts": max_attempts,
                "phone_mask": str((payload or {}).get("phone_mask") or ""),
            }
            _sms_batch_activation_update(job_id, email, payload or {})
            if event == "prewarm_wait":
                remaining = max(0, int((payload or {}).get("remaining_seconds") or 0))
                deadline = float((payload or {}).get("countdown_deadline_at") or 0)
                update.update(
                    stage=str(
                        (payload or {}).get("display_status")
                        or "正在等待安全预热号码"
                    ),
                    provider_status="号码预热中" if remaining > 0 else "正在购买预热号码",
                    countdown_started_at=time.time() if deadline > 0 else 0,
                    countdown_deadline_at=deadline,
                )
            elif event == "prewarm_assigned":
                update.update(
                    stage="安全预热号码已成熟，开始提交手机号",
                    provider_status="预热完成",
                    countdown_started_at=0,
                    countdown_deadline_at=0,
                )
            elif event == "rented":
                update.update(
                    provider_status="号码已租用",
                    countdown_started_at=0,
                    countdown_deadline_at=0,
                    poll_count=0,
                    provider_errors=0,
                    resend_count=0,
                )
            elif event == "waiting_code":
                started_at = time.time()
                timeout_seconds = max(
                    0, int((payload or {}).get("wait_timeout_seconds") or 0),
                )
                update.update(
                    provider_status="等待短信",
                    wait_timeout_seconds=timeout_seconds,
                    countdown_started_at=started_at,
                    countdown_deadline_at=float(
                        (payload or {}).get("countdown_deadline_at")
                        or started_at + timeout_seconds
                    ),
                )
            elif event == "wait_progress":
                wait_event = str((payload or {}).get("wait_event") or "")
                provider_status = str((payload or {}).get("provider_status") or "")
                update.update(
                    provider_status=provider_status or "等待短信",
                    poll_count=int((payload or {}).get("poll_count") or 0),
                    provider_errors=int((payload or {}).get("provider_errors") or 0),
                    resend_count=1 if (payload or {}).get("resent") else 0,
                )
                if wait_event in {"code_received", "cancelled", "stopped", "timeout"}:
                    update.update(countdown_started_at=0, countdown_deadline_at=0)
            elif event == "cancelling":
                remaining = max(0, int((payload or {}).get("remaining_seconds") or 0))
                cancel_event = str((payload or {}).get("cancel_event") or "")
                update.update(
                    stage=(
                        "号码未收到验证码，等待平台允许取消回收"
                        if remaining > 0
                        else "正在取消号码并确认退款状态"
                    ),
                    provider_status=str((payload or {}).get("provider_status") or "正在取消"),
                    cancel_attempts=int((payload or {}).get("cancel_attempts") or 0),
                    provider_errors=int((payload or {}).get("provider_errors") or 0),
                    countdown_started_at=time.time() if remaining > 0 else 0,
                    countdown_deadline_at=float(
                        (payload or {}).get("countdown_deadline_at")
                        or (time.time() + remaining if remaining > 0 else 0)
                    ),
                )
                if cancel_event in {"cancel_request", "cancel_retry"}:
                    update.update(countdown_started_at=0, countdown_deadline_at=0)
            elif event == "recycle_queued":
                recycle_after = max(
                    0, int((payload or {}).get("recycle_after_seconds") or 0),
                )
                update.update(
                    stage=(
                        "未收到验证码，旧号码已进入后台回收队列；正在立即换号"
                    ),
                    provider_status=(
                        f"后台回收已排队（约 {recycle_after} 秒后可取消）"
                        if recycle_after > 0 else "后台回收已排队"
                    ),
                    countdown_started_at=0,
                    countdown_deadline_at=0,
                )
            elif event == "recycle_queue_failed":
                update.update(
                    stage="旧号码回收排队失败，已停止继续换号",
                    provider_status=str((payload or {}).get("provider_status") or "排队失败"),
                    countdown_started_at=0,
                    countdown_deadline_at=0,
                )
            elif event == "cancel_failed":
                update.update(
                    stage="号码取消未确认，已停止继续换号",
                    provider_status=str((payload or {}).get("provider_status") or "取消失败"),
                    countdown_started_at=0,
                    countdown_deadline_at=0,
                )
            elif event == "cancelled":
                update.update(
                    stage="号码已取消回收，余额由平台退回",
                    provider_status=str((payload or {}).get("provider_status") or "ACCESS_CANCEL"),
                    countdown_started_at=0,
                    countdown_deadline_at=0,
                )
            elif event == "finished":
                update.update(countdown_started_at=0, countdown_deadline_at=0)
                record_hero_sms_success(email, payload)
            _sms_batch_update(job_id, index, **update)

            log_events = {
                "prewarm_assigned", "rented", "waiting_code", "finished", "recycle_queued",
                "recycle_queue_failed", "cancelled", "cancel_failed",
                "openai_response", "provider_response", "shared_waiting_first",
                "shared_waiting_second", "shared_second_sending",
                "shared_finalized",
            }
            wait_event = str((payload or {}).get("wait_event") or "")
            if event == "wait_progress" and wait_event in {
                "code_received", "timeout", "cancelled", "provider_error", "stopped",
            }:
                log_events.add("wait_progress")
            if event in log_events:
                operation = str((payload or {}).get("operation") or "").strip()
                provider_status = str((payload or {}).get("provider_status") or "").strip()
                display_status = str((payload or {}).get("display_status") or "").strip()
                labels = {
                    "rented": "已购买手机号",
                    "prewarm_assigned": "安全预热号码已分配",
                    "waiting_code": "等待短信验证码",
                    "finished": "手机绑定成功",
                    "recycle_queued": "号码已进入后台回收队列",
                    "recycle_queue_failed": "号码回收排队失败",
                    "cancelled": "号码已取消回收",
                    "cancel_failed": "号码取消失败",
                    "shared_waiting_first": "等待账号 1 完成绑定",
                    "shared_waiting_second": "账号 1 已绑定，等待账号 2",
                    "shared_second_sending": "账号 2 正在使用同一号码",
                    "shared_finalized": "同号测试号码已结束",
                    "openai_response": operation or "OpenAI 接口返回",
                    "provider_response": operation or "HeroSMS 接口返回",
                    "wait_progress": {
                        "code_received": "HeroSMS 已收到验证码",
                        "timeout": "等待短信验证码超时",
                        "cancelled": "号码已被平台取消",
                        "provider_error": "HeroSMS 轮询异常",
                        "stopped": "验证码等待已停止",
                    }.get(wait_event, "短信状态更新"),
                }
                level = "info"
                if event in {"finished", "shared_finalized"}:
                    level = "success"
                elif event in {"recycle_queue_failed", "cancel_failed"} or (
                    event == "wait_progress" and wait_event in {"timeout", "provider_error"}
                ):
                    level = "error"
                elif event in {"recycle_queued", "shared_waiting_second"}:
                    level = "warning"
                _sms_batch_log(
                    job_id,
                    email=email,
                    stage=("同号测试" if (payload or {}).get("shared_phone_test") else "接码"),
                    message=display_status or labels.get(event, event),
                    level=level,
                    http_status=(payload or {}).get("http_status"),
                    provider_status=provider_status,
                    response=(payload or {}).get("response"),
                    retry_after=(payload or {}).get("retry_after"),
                    secrets_to_hide=(password, totp_secret),
                )

        def error_sink(detail: str) -> None:
            nonlocal last_error, last_error_raw
            last_error_raw = str(detail or "")
            last_error = _sms_batch_safe_text(detail, password, totp_secret)
            _sms_batch_log(
                job_id,
                email=email,
                stage="失败诊断",
                message=detail,
                level="error",
                secrets_to_hide=(password, totp_secret),
            )

        _sms_batch_update(
            job_id,
            index,
            status="running",
            stage="正在使用账号密码和 2FA 登录",
            result="",
            error="",
        )
        _sms_batch_log(
            job_id,
            email=email,
            stage="登录",
            message=(
                f"账号 {shared_slot} 开始并发登录；到达手机验证后按输入顺序处理"
                if shared_phone_test else "开始使用账号密码和 2FA 登录"
            ),
            secrets_to_hide=(password, totp_secret),
        )
        tokens = None
        try:
            for proxy_attempt in range(proxy_attempts):
                proxy = proxies[(index + proxy_attempt) % len(proxies)]
                last_error = ""
                last_error_raw = ""
                account_sms_config = dict(sms_config)
                if shared_coordinator is not None:
                    account_sms_config["_shared_phone_coordinator"] = shared_coordinator
                    account_sms_config["_shared_phone_slot"] = shared_slot
                tokens = login_with_password_totp_one(
                    index + 1,
                    email=email,
                    password=password,
                    totp_secret=totp_secret,
                    proxy=proxy,
                    fingerprint=fingerprint,
                    device_id=device_id,
                    stop_check=stop_event.is_set,
                    task_event=task_event,
                    error_sink=error_sink,
                    proxy_config=proxy_config,
                    protocol_runtime=runtime,
                    mail_config=None,
                    provider_type=None,
                    require_password_method=True,
                    sms_config=account_sms_config,
                    confirm_phone=True,
                    sms_activation_event=sms_activation_event,
                    silent_log=True,
                )
                if tokens or stop_event.is_set():
                    break
                if not is_proxy_transport_error(last_error_raw or last_error):
                    break
                if proxy_attempt + 1 < proxy_attempts:
                    _sms_batch_update(
                        job_id,
                        index,
                        status="running",
                        stage=(
                            "代理线路超时，正在切换下一条代理重试 "
                            f"{proxy_attempt + 2}/{proxy_attempts}"
                        ),
                        error="",
                    )
        except JobCancelled:
            abort_shared("任务停止")
            _sms_batch_update(
                job_id,
                index,
                status="cancelled",
                stage="已停止并取消当前号码",
                result="已取消",
            )
            return
        except Exception as error:  # defensive boundary around one account
            last_error = _sms_batch_safe_text(error, password, totp_secret)
            tokens = None

        if stop_event.is_set() and not tokens:
            abort_shared("任务停止")
            _sms_batch_update(
                job_id,
                index,
                status="cancelled",
                stage="已停止",
                result="已取消",
            )
            return
        if not isinstance(tokens, dict) or not tokens:
            abort_shared(last_error or "账号登录或手机验证失败")
            _sms_batch_update(
                job_id,
                index,
                status="failed",
                stage="处理失败",
                result="失败",
                error=last_error or "账号登录或手机验证失败",
            )
            return

        token_fields = dict(tokens)
        phone_status = str(
            token_fields.pop("phone_verification_status", "")
            or ("verified" if token_fields.get("phone_status") == "verified" else "not_required")
        )
        phone_verified_now = bool(
            token_fields.pop("phone_verified", False)
            or phone_status == "verified"
        )
        if shared_coordinator is not None and shared_slot == 1 and not phone_verified_now:
            shared_coordinator.abort_slot(
                1,
                "账号 1 登录成功，但官方没有要求手机验证，无法执行同号复用实验",
            )
        # Re-read immediately before the atomic upsert.  More importantly,
        # submit only fields owned by this login instead of spreading the old
        # pre-network snapshot over concurrent offer/health/export updates.
        latest = dict(find_account_record(email, accounts_path) or original)
        phone_verified_saved = bool(
            phone_verified_now or latest.get("phone_verified")
        )
        saved_phone_status = (
            "verified"
            if phone_verified_saved
            else str(latest.get("phone_verification_status") or phone_status)
        )
        saved = {
            **token_fields,
            "email": email,
            "password": password,
            "totp_secret": totp_secret,
            "phone_verification_status": saved_phone_status,
            "phone_verified": phone_verified_saved,
            "last_reauthenticated_at": now_iso(),
            "updated_at": now_iso(),
        }
        if latest.get("registered_at"):
            saved["registered_at"] = latest["registered_at"]
        if phone_verified_now:
            saved["phone_verified_at"] = now_iso()
        try:
            upsert_account_record(saved, accounts_path)
        except Exception as error:
            safe_error = _sms_batch_safe_text(error, password, totp_secret)
            if phone_verified_now:
                # Do not ask the operator to retry and rent another number when
                # the remote phone verification already succeeded.
                _sms_batch_update(
                    job_id,
                    index,
                    status="success",
                    phone_status=phone_status,
                    stage="手机验证已完成",
                    result="接码成功（账号库保存失败）",
                    error=safe_error,
                )
                return
            _sms_batch_update(
                job_id,
                index,
                status="failed",
                phone_status=phone_status,
                stage="账号库保存失败",
                result="失败",
                error=safe_error,
            )
            return

        if phone_verified_now:
            result = "接码成功"
            stage = "手机验证码已完成并保存"
        elif phone_status == "not_confirmed":
            result = "登录正常，未触发接码"
            stage = "手机验证状态未确认，可稍后重试"
        else:
            result = "官方未要求手机验证"
            stage = "登录及 Codex 授权已完成"
        _sms_batch_update(
            job_id,
            index,
            status="success",
            phone_status=phone_status,
            stage=stage,
            result=result,
            error="",
        )
        _sms_batch_log(
            job_id,
            email=email,
            stage="完成",
            message=result,
            level="success",
            secrets_to_hide=(password, totp_secret),
        )

    try:
        with ThreadPoolExecutor(
            max_workers=max(1, min(20, int(concurrency))),
            thread_name_prefix="sms-account",
        ) as pool:
            futures = {
                pool.submit(run_one, index, entry): index
                for index, entry in enumerate(entries)
            }
            for future in as_completed(futures):
                try:
                    future.result()
                except Exception as error:
                    index = futures[future]
                    entry = entries[index]
                    _sms_batch_update(
                        job_id,
                        index,
                        status="failed",
                        stage="处理异常",
                        result="失败",
                        error=_sms_batch_safe_text(
                            error,
                            entry.get("password", ""),
                            entry.get("totp_secret", ""),
                        ),
                    )
    finally:
        if shared_coordinator is not None:
            shared_coordinator.finalize()
        if prewarm_pool is not None:
            # A purchase request may already be inside the provider's 20-second
            # read timeout. Wait long enough for it to return and persist its
            # cancellation instead of abandoning a paid activation on exit.
            prewarm_pool.close(wait_timeout=25.0)
        if stop_event.is_set():
            with _SMS_BATCH_LOCK:
                rows = list((_SMS_BATCH_JOBS.get(job_id) or {}).get("items") or [])
            for index, item in enumerate(rows):
                if item.get("status") == "queued":
                    _sms_batch_update(
                        job_id,
                        index,
                        status="cancelled",
                        stage="已停止",
                        result="已取消",
                    )
        with _SMS_BATCH_LOCK:
            job = _SMS_BATCH_JOBS.get(job_id)
            if job:
                job["status"] = "stopped" if stop_event.is_set() else "done"
                job["finished_at"] = now_iso()
        _prune_sms_batch_jobs()


def _run_sms_batch_job(
    job_id: str,
    entries: list[dict[str, str]],
    concurrency: int,
    mode: str = "normal",
) -> None:
    """Ensure setup/import failures also leave a terminal, secret-free job."""
    try:
        try:
            _run_sms_batch_job_inner(job_id, entries, concurrency, mode)
        except Exception as error:
            credentials = [
                str(entry.get(field) or "")
                for entry in entries
                for field in ("password", "totp_secret")
            ]
            safe_error = _sms_batch_safe_text(error, *credentials)
            with _SMS_BATCH_LOCK:
                job = _SMS_BATCH_JOBS.get(job_id)
                stop_event = _SMS_BATCH_STOPS.get(job_id)
                rows = list((job or {}).get("items") or [])
            stopped = bool(stop_event and stop_event.is_set())
            for index, item in enumerate(rows):
                if item.get("status") in {"success", "failed", "cancelled"}:
                    continue
                _sms_batch_update(
                    job_id,
                    index,
                    status="cancelled" if stopped else "failed",
                    stage="已停止" if stopped else "任务初始化失败",
                    result="已取消" if stopped else "失败",
                    error="" if stopped else safe_error,
                )
            with _SMS_BATCH_LOCK:
                job = _SMS_BATCH_JOBS.get(job_id)
                if job:
                    job["status"] = "stopped" if stopped else "done"
                    job["finished_at"] = now_iso()
            _prune_sms_batch_jobs()
    finally:
        with _SMS_BATCH_LOCK:
            _SMS_BATCH_THREADS.pop(job_id, None)


@app.post("/api/sms/batch/start")
def api_sms_batch_start(body: SmsBatchStartPayload) -> JSONResponse:
    entries = _parse_sms_batch_entries(body.entries_text)
    mode = str(body.mode or "normal")
    if mode == "shared_phone_test" and len(entries) != 2:
        raise HTTPException(422, "双账号同号测试必须且只能填写 2 个账号")
    if TRAFFIC_BREAKER.is_tripped():
        raise HTTPException(
            409,
            TRAFFIC_BREAKER.snapshot().get("reason") or "代理流量熔断已触发",
        )
    sms_config = load_hero_sms_config()
    if not bool(sms_config.get("enabled")):
        raise HTTPException(409, "请先保存并启用 Hero-SMS 接码配置")
    if not str(sms_config.get("api_key") or "").strip():
        raise HTTPException(409, "Hero-SMS API Key 尚未配置")

    with _SMS_BATCH_LOCK:
        active = next(
            (
                job
                for job in _SMS_BATCH_JOBS.values()
                if str(job.get("status") or "") in {"running", "stopping"}
            ),
            None,
        )
        if active:
            raise HTTPException(409, "已有接码任务正在运行")
        with JOB.lock:
            registration_running = bool(JOB.running)
        requested_concurrency = 2 if mode == "shared_phone_test" else body.concurrency
        concurrency = min(
            requested_concurrency,
            5 if registration_running else requested_concurrency,
        )
        prewarm_enabled = bool(sms_config.get("prewarm_enabled")) and mode == "normal"
        prewarm_count = max(1, min(20, int(sms_config.get("prewarm_count") or 1)))
        prewarm_seconds = hero_sms_prewarm_delay_seconds(
            int(sms_config.get("timeout") or 90),
        )
        job_id = secrets.token_hex(8)
        job = {
            "job_id": job_id,
            "status": "running",
            "mode": mode,
            "started_at": now_iso(),
            "finished_at": "",
            "concurrency": concurrency,
            "total": len(entries),
            "done": 0,
            "success": 0,
            "failed": 0,
            "cancelled": 0,
            "activations": [],
            "prewarm": {
                "enabled": prewarm_enabled,
                "state": "starting" if prewarm_enabled else "disabled",
                "target_count": prewarm_count if prewarm_enabled else 0,
                "prewarm_seconds": prewarm_seconds if prewarm_enabled else 0,
                "purchased": 0,
                "assigned": 0,
                "recycle_queued": 0,
                "failed": 0,
                "last_error": "",
            },
            "items": [
                {
                    "email": entry["email"],
                    "status": "queued",
                    "phone_status": "",
                    "phone_attempt": 0,
                    "phone_attempts": int(sms_config.get("max_attempts") or 3),
                    "phone_mask": "",
                    "provider_status": "",
                    "wait_timeout_seconds": int(sms_config.get("timeout") or 90),
                    "countdown_started_at": 0.0,
                    "countdown_deadline_at": 0.0,
                    "poll_count": 0,
                    "provider_errors": 0,
                    "resend_count": 0,
                    "cancel_attempts": 0,
                    "stage": "等待处理",
                    "result": "",
                    "error": "",
                }
                for entry in entries
            ],
        }
        _SMS_BATCH_JOBS[job_id] = job
        _SMS_BATCH_STOPS[job_id] = threading.Event()
        _SMS_BATCH_LOGS[job_id] = deque(maxlen=_SMS_BATCH_LOG_LIMIT)
        _SMS_BATCH_LOG_SEQUENCES[job_id] = 0

    thread = threading.Thread(
        target=_run_sms_batch_job,
        args=(job_id, entries, concurrency, mode),
        name=f"sms-batch-{job_id[:8]}",
        daemon=True,
    )
    with _SMS_BATCH_LOCK:
        _SMS_BATCH_THREADS[job_id] = thread
    try:
        thread.start()
    except Exception as error:
        safe_error = _sms_batch_safe_text(error)
        for index in range(len(entries)):
            _sms_batch_update(
                job_id,
                index,
                status="failed",
                stage="任务线程启动失败",
                result="失败",
                error=safe_error,
            )
        with _SMS_BATCH_LOCK:
            _SMS_BATCH_THREADS.pop(job_id, None)
            job["status"] = "done"
            job["finished_at"] = now_iso()
        raise HTTPException(500, "接码任务启动失败") from None
    return JSONResponse(
        {"ok": True, "job": _sms_batch_snapshot(job_id)},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/sms/batch/latest")
def api_sms_batch_latest() -> JSONResponse:
    with _SMS_BATCH_LOCK:
        latest = max(
            _SMS_BATCH_JOBS.values(),
            key=lambda item: str(item.get("started_at") or ""),
            default=None,
        )
        job_id = str((latest or {}).get("job_id") or "")
    return JSONResponse(
        {"ok": True, "job": _sms_batch_snapshot(job_id) if job_id else None},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/sms/batch/{job_id}")
def api_sms_batch_progress(job_id: str) -> JSONResponse:
    job = _sms_batch_snapshot(job_id)
    if not job:
        raise HTTPException(404, "接码任务不存在或服务已重启")
    return JSONResponse(
        {"ok": True, "job": job},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/sms/batch/{job_id}/logs")
def api_sms_batch_logs(
    job_id: str,
    after: int = Query(default=0, ge=0),
    limit: int = Query(default=200, ge=1, le=500),
) -> JSONResponse:
    try:
        rows, latest, has_more = _sms_batch_logs_snapshot(
            job_id,
            after=after,
            limit=limit,
        )
    except KeyError:
        raise HTTPException(404, "接码任务不存在或服务已重启") from None
    return JSONResponse(
        {
            "ok": True,
            "items": rows,
            "latest_seq": latest,
            "has_more": has_more,
        },
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/sms/batch/{job_id}/stop")
def api_sms_batch_stop(job_id: str) -> JSONResponse:
    with _SMS_BATCH_LOCK:
        job = _SMS_BATCH_JOBS.get(job_id)
        stop_event = _SMS_BATCH_STOPS.get(job_id)
        if not job or stop_event is None:
            raise HTTPException(404, "接码任务不存在或服务已重启")
        stop_event.set()
        if str(job.get("status") or "") == "running":
            job["status"] = "stopping"
    return JSONResponse(
        {"ok": True, "job": _sms_batch_snapshot(job_id)},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/sms/config")
def api_hero_sms_config() -> JSONResponse:
    return JSONResponse(
        {"ok": True, "config": public_hero_sms_config(load_hero_sms_config())},
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/sms/config/copy-key")
def api_hero_sms_copy_key() -> JSONResponse:
    """Return the saved key only for an explicit operator copy action."""
    api_key = str(load_hero_sms_config().get("api_key") or "").strip()
    if not api_key:
        raise HTTPException(404, "尚未保存接码 API Key，请先填写并保存。")
    return JSONResponse(
        {"api_key": api_key},
        headers={"Cache-Control": "no-store", "Pragma": "no-cache"},
    )


@app.get("/api/sms/success-stats")
def api_hero_sms_success_stats() -> JSONResponse:
    return JSONResponse(
        {
            "ok": True,
            **hero_sms_success_stats(),
            "recycler": HERO_SMS_CANCELLATION_RECYCLER.snapshot(),
        },
        headers={"Cache-Control": "no-store"},
    )


@app.put("/api/sms/config")
def api_hero_sms_config_save(body: HeroSmsConfigPayload) -> JSONResponse:
    previous = load_hero_sms_config()
    api_key = "" if body.clear_api_key else body.api_key.strip() or previous.get("api_key", "")
    if body.enabled and not api_key:
        raise HTTPException(400, "启用接码前请先填写 Hero-SMS API Key")
    try:
        saved = save_hero_sms_config({
            "enabled": body.enabled,
            "api_key": api_key,
            "service": body.service,
            "country": body.country,
            "max_price": body.max_price,
            "max_attempts": body.max_attempts,
            "timeout": body.timeout,
            "prewarm_enabled": body.prewarm_enabled,
            "prewarm_count": body.prewarm_count,
        })
    except (TypeError, ValueError) as error:
        raise HTTPException(400, str(error)) from None
    return JSONResponse(
        {"ok": True, "config": public_hero_sms_config(saved)},
        headers={"Cache-Control": "no-store"},
    )


@app.post("/api/sms/test")
def api_hero_sms_test() -> JSONResponse:
    try:
        balance = HeroSmsClient(load_hero_sms_config()).get_balance()
    except HeroSmsError as error:
        raise HTTPException(502, f"Hero-SMS 连接失败：{error}") from None
    return JSONResponse(
        {
            "ok": True,
            "provider": "HeroSMS",
            "balance": balance,
            "currency": "USD",
            "message": f"Hero-SMS 连接成功，余额 {balance:g} USD",
        },
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/sms/countries")
def api_hero_sms_countries(service: str = Query(default="", max_length=32)) -> JSONResponse:
    try:
        config = load_hero_sms_config()
        if service.strip():
            config["service"] = service.strip()
        items = HeroSmsClient(config).get_countries()
    except HeroSmsError as error:
        raise HTTPException(502, f"Hero-SMS 国家库存查询失败：{error}") from None
    return JSONResponse(
        {"ok": True, "items": items, "total": len(items)},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/sms/services")
def api_hero_sms_services() -> JSONResponse:
    try:
        items = HeroSmsClient(load_hero_sms_config()).get_services()
    except HeroSmsError as error:
        raise HTTPException(502, f"Hero-SMS 服务列表查询失败：{error}") from None
    return JSONResponse(
        {"ok": True, "items": items, "total": len(items)},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/config")
def api_config() -> JSONResponse:
    if not CONFIG_PATH.is_file():
        return JSONResponse({"text": "", "exists": False})
    return JSONResponse(
        {"text": CONFIG_PATH.read_text(encoding="utf-8"), "exists": True},
        headers={"Cache-Control": "no-store"},
    )


@app.put("/api/config")
def api_config_save(body: ConfigPayload) -> JSONResponse:
    text = body.text or ""
    try:
        import yaml

        parsed = yaml.safe_load(text)
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"YAML 解析失败：{exc}") from exc

    if not isinstance(parsed, dict) or not parsed:
        raise HTTPException(400, "配置内容为空或根节点不是对象，已拒绝保存。")
    for section, expect_list in (("mail", False), ("proxy", False), ("registration", False)):
        value = parsed.get(section)
        if value is not None and not isinstance(value, dict):
            raise HTTPException(400, f"配置段 {section} 必须是对象。")
    mail = parsed.get("mail") or {}
    providers = mail.get("providers")
    if providers is not None and not isinstance(providers, list):
        raise HTTPException(400, "mail.providers 必须是列表。")

    # 覆盖前留一份备份，避免一次误保存把邮箱凭据冲掉
    if CONFIG_PATH.is_file():
        backup = CONFIG_PATH.with_suffix(CONFIG_PATH.suffix + ".bak")
        try:
            backup.write_text(CONFIG_PATH.read_text(encoding="utf-8"), encoding="utf-8", newline="\n")
        except OSError:
            pass

    # newline="\n"：避免 Windows 上把 LF 悄悄改成 CRLF，破坏原始格式
    CONFIG_PATH.write_text(text, encoding="utf-8", newline="\n")
    return JSONResponse(
        {
            "ok": True,
            "bytes": len(text.encode("utf-8")),
            "providers": len(providers) if isinstance(providers, list) else 0,
        }
    )


# --------------------------------------------------------------------------
# 启动
# --------------------------------------------------------------------------

# 接码配置与批量接码已从产品中移除。历史实现暂留在源码中，便于审计
# 旧任务记录；中间件统一关闭旧入口，避免直接调用遗留 API。
@app.middleware("http")
async def reject_retired_sms_api(request, call_next):
    if request.url.path.startswith("/api/sms"):
        return JSONResponse(
            {"detail": "接码配置功能已移除"},
            status_code=404,
            headers={"Cache-Control": "no-store"},
        )
    return await call_next(request)


def main() -> None:
    import uvicorn

    host = SETTINGS["host"]
    port = int(SETTINGS["port"])

    if not SETTINGS_PATH.is_file():
        SETTINGS_PATH.write_text(
            json.dumps(DEFAULT_SETTINGS, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
            newline="\n",
        )

    print(f"注册工作室 -> http://{host}:{port}")
    print(f"引擎目录     -> {ENGINE_ROOT}")
    print(f"引擎配置     -> {CONFIG_PATH}")
    engine_or_none()  # 预热，失败不阻塞启动（面板会显示错误）
    uvicorn.run(app, host=host, port=port, log_level="warning")


if __name__ == "__main__":
    main()
