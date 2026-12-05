# -*- coding: utf-8 -*-
"""Dedicated country proxy pool for Plus/free-trial eligibility checks."""
from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from config import ROOT
from config_loader import load_config
from proxy_util import (
    normalize_proxy_url,
    resolve_rotating_proxy_pool,
    rotate_proxy_candidates,
)

PATH = ROOT / "data" / "trial_eligibility_proxy_pool.json"
REGISTRATION_PROXY_SOURCE = "registration"


def _registration_proxies(count: int = 1, *, advance: int = 1) -> tuple[list[str], bool]:
    config = load_config()
    proxy_config = config.get("proxy") or {}
    proxies = resolve_rotating_proxy_pool(proxy_config, count=max(1, count), advance=advance)
    if not proxies:
        raise ValueError("请先在“代理设置”中启用并保存可用的注册代理")
    return proxies, bool(proxy_config.get("rotate_per_task", True))


def trial_proxy_route_label(source: str, has_proxy: bool) -> str:
    if not has_proxy:
        return "direct"
    return "注册代理" if source == REGISTRATION_PROXY_SOURCE else f"{source} proxy"


def trial_proxy_location(source: str) -> str:
    return "注册代理" if source == REGISTRATION_PROXY_SOURCE else (source or "网络")


def _clean_lines(text: Any) -> list[str]:
    values: list[str] = []
    seen: set[str] = set()
    for raw in str(text or "").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        normalized = normalize_proxy_url(line)
        if normalized and normalized not in seen:
            seen.add(normalized)
            values.append(line)
    return values


def read_trial_proxy_config() -> dict[str, Any]:
    raw: dict[str, Any] = {}
    try:
        raw = json.loads(PATH.read_text(encoding="utf-8")) if PATH.is_file() else {}
    except Exception:
        raw = {}
    rows: list[dict[str, Any]] = []
    for item in raw.get("countries", []) if isinstance(raw, dict) else []:
        if not isinstance(item, dict):
            continue
        country = str(item.get("country") or "").upper().strip()
        if len(country) != 2 or not country.isalpha():
            continue
        lines = _clean_lines(item.get("text"))
        rows.append({"country": country, "label": str(item.get("label") or country).strip()[:40], "text": "\n".join(lines), "count": len(lines)})
    return {
        "selected_country": str(raw.get("selected_country") or "").upper().strip(),
        "use_registration_proxy": bool(raw.get("use_registration_proxy", False)),
        "countries": rows,
        "path": str(PATH),
    }


def write_trial_proxy_config(
    selected_country: str,
    countries: list[dict[str, Any]],
    *,
    use_registration_proxy: bool = False,
) -> dict[str, Any]:
    selected = str(selected_country or "").upper().strip()
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in countries or []:
        country = str((item or {}).get("country") or "").upper().strip()
        if len(country) != 2 or not country.isalpha() or country in seen:
            continue
        seen.add(country)
        lines = _clean_lines((item or {}).get("text"))
        rows.append({"country": country, "label": str((item or {}).get("label") or country).strip()[:40], "text": "\n".join(lines)})
    if selected and selected not in seen:
        raise ValueError("资格检测默认国家未在代理池中")
    if use_registration_proxy:
        _registration_proxies(advance=0)
    PATH.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=".trial-proxy.", suffix=".json", dir=str(PATH.parent), text=True)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump({"selected_country": selected, "use_registration_proxy": bool(use_registration_proxy), "countries": rows}, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush(); os.fsync(handle.fileno())
        os.chmod(temp, 0o600); os.replace(temp, PATH)
    finally:
        Path(temp).unlink(missing_ok=True)
    return read_trial_proxy_config()


def selected_trial_proxies(
    *,
    limit: int = 0,
    exclude: set[str] | None = None,
) -> tuple[str, list[str]]:
    config = read_trial_proxy_config()
    selected = config.get("selected_country") or ""
    blocked = {normalize_proxy_url(value) for value in (exclude or set()) if value}
    if config.get("use_registration_proxy"):
        proxies, rotate = _registration_proxies(limit if limit > 0 else 16)
        values = list(dict.fromkeys(proxy for proxy in proxies if proxy not in blocked))
        if limit > 0:
            values = values[: max(1, int(limit))]
        return REGISTRATION_PROXY_SOURCE, values
    for item in config["countries"]:
        if item["country"] == selected:
            lines = _clean_lines(item.get("text"))
            base = [normalize_proxy_url(line) for line in lines]
            base = [value for value in base if value and value not in blocked]
            values = rotate_proxy_candidates(
                base,
                count=limit if limit > 0 else max(1, len(base)),
                advance=1,
            )
            if limit > 0:
                values = values[: max(1, int(limit))]
            return selected, values
    return "", []


def selected_trial_proxy() -> tuple[str, str]:
    country, proxies = selected_trial_proxies(limit=1)
    return country, proxies[0] if proxies else ""
