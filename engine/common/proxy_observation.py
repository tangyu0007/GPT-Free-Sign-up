"""Observe the task's configured outbound connection without exposing credentials."""
from __future__ import annotations

import ipaddress
import re
import time
from typing import Any
from urllib.parse import urlparse

from proxy_util import normalize_proxy_url, resolve_proxy_pool


TRACE_URLS = ("https://chatgpt.com/cdn-cgi/trace", "https://www.cloudflare.com/cdn-cgi/trace")
COUNTRY_NAMES = {
    "US": "美国", "JP": "日本", "SG": "新加坡", "GB": "英国", "DE": "德国",
    "FR": "法国", "CA": "加拿大", "AU": "澳大利亚", "KR": "韩国", "HK": "中国香港",
    "TW": "中国台湾", "CN": "中国", "PH": "菲律宾", "TH": "泰国", "VN": "越南",
    "BR": "巴西", "TR": "土耳其", "NL": "荷兰", "IN": "印度", "MY": "马来西亚",
}


def exit_observation_fields(facts: dict[str, Any]) -> dict[str, Any]:
    """Retain safe exit facts separately from the rolling task steps."""
    country = str(facts.get("country") or "") if facts.get("ok") else ""
    return {
        "network_exit": {
            "ok": bool(facts.get("ok")),
            "ip": str(facts.get("ip") or "") if facts.get("ok") else "",
            "country": country,
            "country_name": COUNTRY_NAMES.get(country, country),
            "error": "" if facts.get("ok") else str(facts.get("error") or "检测失败"),
        }
    }


def parse_trace(status: int, body: str) -> dict[str, Any]:
    if status != 200:
        return {"ok": False, "error": f"检测 HTTP {status}"}
    fields = dict(line.split("=", 1) for line in body[:16000].splitlines() if "=" in line)
    try:
        ip = str(ipaddress.ip_address(fields.get("ip", "").strip()))
    except ValueError:
        return {"ok": False, "error": "检测响应缺少有效 IP"}
    country = fields.get("loc", "").strip().upper()
    if not re.fullmatch(r"[A-Z]{2}", country):
        return {"ok": False, "error": "检测响应缺少出口国家"}
    return {"ok": True, "ip": ip, "country": country, "error": ""}


def observe_session_exit(session, *, timeout: float = 8.0, verify=True) -> dict[str, Any]:
    """Use the existing task session and proxy; never retry through direct access."""
    deadline = time.monotonic() + max(0.1, timeout)
    result = {"ok": False, "error": "出口检测暂不可用"}
    for url in TRACE_URLS:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            response = session.get(url, timeout=min(4.0, remaining), verify=verify, allow_redirects=False)
            result = parse_trace(response.status_code, str(response.text or ""))
            if result["ok"]:
                return result
        except Exception:
            # Transport errors can contain the complete proxy URL and password.
            result = {"ok": False, "error": "出口检测连接失败或超时"}
    return result


async def observe_browser_exit(context, *, timeout: float = 8.0) -> dict[str, Any]:
    deadline = time.monotonic() + max(0.1, timeout)
    result = {"ok": False, "error": "出口检测暂不可用"}
    for url in TRACE_URLS:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            response = await context.request.get(
                url, timeout=min(4.0, remaining) * 1000,
                ignore_https_errors=False, max_redirects=0,
            )
            result = parse_trace(response.status, await response.text())
            if result["ok"]:
                return result
        except Exception:
            result = {"ok": False, "error": "出口检测连接失败或超时"}
    return result


def format_exit_observation(facts: dict[str, Any], proxy: str, proxy_config: dict | None = None) -> str:
    cfg = proxy_config if isinstance(proxy_config, dict) else {}
    normalized = normalize_proxy_url(proxy)
    if normalized:
        try:
            route = urlparse(normalized)
            gateway = route.hostname or "代理"
            if route.port:
                gateway += f":{route.port}"
        except ValueError:
            gateway = "已配置代理"
        rotation = ("开启" if cfg["rotate_per_task"] else "关闭") if "rotate_per_task" in cfg else "未指定"
        pool = resolve_proxy_pool(cfg)
        routing = f"入口={gateway} · 每任务轮换={rotation} · 代理池={len(pool)}条"
        if normalized in pool:
            routing += f" · 本次线路={pool.index(normalized) + 1}/{len(pool)}"
        else:
            routing += " · 本次线路=账号保存或单独指定的代理"
        if len(pool) == 1:
            routing += "（仅一个入口，出口变化取决于代理服务）"
    else:
        routing = "连接=直连 · 每任务轮换=未使用代理"
    if facts.get("ok"):
        country = str(facts["country"])
        label = f"{COUNTRY_NAMES[country]} ({country})" if country in COUNTRY_NAMES else country
        return f"本任务出口 · IP={facts['ip']} · 国家={label} · {routing}"
    return f"本任务出口 · IP=未获取 · 国家=未获取 · 原因={facts.get('error') or '检测失败'} · {routing}"
