"""Privacy-safe network routing and HTTP body traffic accounting.

Only fixed feature/route names and numeric counters are retained.  Request
URLs, headers, bodies, credentials and proxy addresses never enter the audit
store.
"""
from __future__ import annotations

import atexit
from datetime import datetime, timezone
from functools import wraps
import json
from pathlib import Path
from threading import RLock
import time
from typing import Any, Callable


ROUTE_LABELS = {
    "proxy": "代理",
    "direct": "直连",
    "external": "外部进程",
    "local": "本机控制",
}

FEATURE_CATALOG: tuple[dict[str, str], ...] = (
    {
        "key": "registration",
        "label": "新账号注册",
        "default_route": "dynamic",
        "tracking": "measured",
        "description": "OpenAI 认证、Sentinel、ChatGPT 与出口检测；按当前代理设置动态路由。",
    },
    {
        "key": "account_recovery",
        "label": "账号补全与恢复",
        "default_route": "dynamic",
        "tracking": "measured",
        "description": "副线程登录、补设密码/TOTP 与原账号恢复；按当前代理设置动态路由。",
    },
    {
        "key": "account_health",
        "label": "账号健康检查",
        "default_route": "dynamic",
        "tracking": "measured",
        "description": "AT 刷新、账号状态与套餐资格检查；按任务实际代理记录。",
    },
    {
        "key": "browser_egress_check",
        "label": "浏览器出口检测",
        "default_route": "dynamic",
        "tracking": "measured",
        "description": "浏览器启动前的公网出口 IP 检查；有代理时计入代理流量。",
    },
    {
        "key": "mail_pickup",
        "label": "邮箱取件与验证码",
        "default_route": "direct",
        "tracking": "measured",
        "description": "iCloud、Outlook 与域名邮箱 API，显式忽略系统代理。",
    },
    {
        "key": "mailbox_cdk_supply",
        "label": "邮箱 CDK 兑换",
        "default_route": "direct",
        "tracking": "measured",
        "description": "邮箱卡密核对、兑换与发货文件下载，固定直连。",
    },
    {
        "key": "chatgpt2api",
        "label": "chatgpt2api 上传/测试",
        "default_route": "direct",
        "tracking": "measured",
        "description": "账号上传及连接测试，显式忽略系统代理。",
    },
    {
        "key": "browser_page_traffic",
        "label": "浏览器页面流量",
        "default_route": "external",
        "tracking": "external",
        "description": "Camoufox、Obscura 或 FlareSolverr 页面流量发生在外部浏览器进程，本程序无法读取其准确字节数。",
    },
    {
        "key": "local_control",
        "label": "本机浏览器/CDP 控制",
        "default_route": "local",
        "tracking": "local",
        "description": "本机回环地址上的浏览器控制请求，不经过代理商出口。",
    },
    {
        "key": "other_network",
        "label": "其他已观测请求",
        "default_route": "direct",
        "tracking": "measured",
        "description": "未归入上述固定功能的请求，仅保留汇总计数。",
    },
)

_FEATURES = {item["key"]: item for item in FEATURE_CATALOG}
_ROUTES = frozenset(ROUTE_LABELS)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _counter() -> dict[str, Any]:
    return {
        "requests": 0,
        "measured_requests": 0,
        "failed_requests": 0,
        "upload_bytes": 0,
        "download_bytes": 0,
        "last_at": "",
    }


def _clean_nonnegative(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError, OverflowError):
        return 0


def _merge_counter(target: dict[str, Any], source: Any) -> None:
    if not isinstance(source, dict):
        return
    for key in (
        "requests", "measured_requests", "failed_requests",
        "upload_bytes", "download_bytes",
    ):
        target[key] += _clean_nonnegative(source.get(key))
    last_at = str(source.get("last_at") or "")
    if last_at > str(target.get("last_at") or ""):
        target["last_at"] = last_at


def _bucket_public(bucket: dict[str, Any]) -> dict[str, Any]:
    requests = _clean_nonnegative(bucket.get("requests"))
    measured = min(requests, _clean_nonnegative(bucket.get("measured_requests")))
    upload = _clean_nonnegative(bucket.get("upload_bytes"))
    download = _clean_nonnegative(bucket.get("download_bytes"))
    failed = min(requests, _clean_nonnegative(bucket.get("failed_requests")))
    return {
        "requests": requests,
        "measured_requests": measured,
        "unmeasured_requests": max(0, requests - measured),
        "failed_requests": failed,
        "failure_rate": round(failed / requests, 4) if requests else 0.0,
        "upload_bytes": upload,
        "download_bytes": download,
        "total_bytes": upload + download,
        "last_at": str(bucket.get("last_at") or ""),
    }


class NetworkAudit:
    """Thread-safe counters with bounded, privacy-safe JSON persistence."""

    def __init__(self, path: Path | str | None = None, *, persist_interval: float = 2.0):
        self._lock = RLock()
        self._path: Path | None = None
        self._persist_interval = max(0.0, float(persist_interval))
        self._last_persist = 0.0
        self._started_at = _utc_now()
        self._updated_at = ""
        self._data: dict[str, dict[str, dict[str, Any]]] = {}
        if path is not None:
            self.configure(path)

    @property
    def path(self) -> Path | None:
        with self._lock:
            return self._path

    def configure(self, path: Path | str) -> None:
        target = Path(path).resolve()
        with self._lock:
            if self._path == target:
                return
            self._path = target
            self._load_locked()

    def _load_locked(self) -> None:
        path = self._path
        if path is None or not path.is_file():
            return
        try:
            raw = json.loads(path.read_text(encoding="utf-8-sig"))
        except (OSError, ValueError):
            return
        if not isinstance(raw, dict):
            return
        started = str(raw.get("started_at") or "")
        updated = str(raw.get("updated_at") or "")
        if started:
            self._started_at = started
        if updated:
            self._updated_at = updated
        features = raw.get("features")
        if not isinstance(features, dict):
            return
        for feature, routes in features.items():
            name = feature if feature in _FEATURES else "other_network"
            if not isinstance(routes, dict):
                continue
            for route, source in routes.items():
                if route not in _ROUTES:
                    continue
                bucket = self._data.setdefault(name, {}).setdefault(route, _counter())
                _merge_counter(bucket, source)

    def record(
        self,
        feature: str,
        route: str,
        upload: int = 0,
        download: int = 0,
        *,
        failed: bool = False,
        measured: bool = True,
    ) -> None:
        name = str(feature or "").strip()
        if name not in _FEATURES:
            name = "other_network"
        route_name = str(route or "").strip().lower()
        if route_name not in _ROUTES:
            route_name = "direct"
        now = _utc_now()
        should_flush = False
        with self._lock:
            bucket = self._data.setdefault(name, {}).setdefault(route_name, _counter())
            bucket["requests"] += 1
            if failed:
                bucket["failed_requests"] += 1
            if measured:
                bucket["measured_requests"] += 1
                bucket["upload_bytes"] += _clean_nonnegative(upload)
                bucket["download_bytes"] += _clean_nonnegative(download)
            bucket["last_at"] = now
            self._updated_at = now
            should_flush = bool(
                self._path
                and time.monotonic() - self._last_persist >= self._persist_interval
            )
        if should_flush:
            self.flush()

    def _payload_locked(self) -> dict[str, Any]:
        return {
            "version": 1,
            "scope": "application_http_body",
            "started_at": self._started_at,
            "updated_at": self._updated_at,
            "features": self._data,
        }

    def flush(self) -> None:
        with self._lock:
            path = self._path
            if path is None:
                return
            payload = self._payload_locked()
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                temporary = path.with_suffix(path.suffix + ".tmp")
                temporary.write_text(
                    json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8",
                    newline="\n",
                )
                temporary.replace(path)
                self._last_persist = time.monotonic()
            except OSError:
                # Accounting must never make a network operation fail.
                return

    def reset(self) -> dict[str, Any]:
        with self._lock:
            self._data = {}
            self._started_at = _utc_now()
            self._updated_at = ""
            self._last_persist = 0.0
        self.flush()
        return self.snapshot()

    def snapshot(
        self,
        *,
        current_routes: dict[str, str] | None = None,
        settings: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        overrides = current_routes or {}
        with self._lock:
            started_at = self._started_at
            updated_at = self._updated_at
            source = {
                feature: {
                    route: dict(bucket)
                    for route, bucket in routes.items()
                }
                for feature, routes in self._data.items()
            }

        route_totals = {route: _counter() for route in _ROUTES}
        features: list[dict[str, Any]] = []
        for catalog in FEATURE_CATALOG:
            key = catalog["key"]
            routes = source.get(key, {})
            combined = _counter()
            route_breakdown: dict[str, dict[str, Any]] = {}
            for route in ROUTE_LABELS:
                bucket = routes.get(route, _counter())
                _merge_counter(combined, bucket)
                _merge_counter(route_totals[route], bucket)
                public = _bucket_public(bucket)
                if public["requests"] or public["total_bytes"]:
                    route_breakdown[route] = public
            public = _bucket_public(combined)
            current_route = str(overrides.get(key) or catalog["default_route"])
            if current_route not in _ROUTES:
                current_route = "direct"
            tracking = catalog["tracking"]
            if tracking == "external":
                measurement = "external_unmeasured"
            elif tracking == "local":
                measurement = "local_not_billed"
            elif not public["requests"]:
                measurement = "not_started"
            elif public["unmeasured_requests"]:
                measurement = "partial"
            else:
                measurement = "complete"
            anomalies: list[str] = []
            if public["requests"] >= 5 and public["failure_rate"] >= 0.2:
                anomalies.append("失败率偏高")
            if public["unmeasured_requests"]:
                anomalies.append("存在未计量请求")
            features.append({
                **catalog,
                **public,
                "current_route": current_route,
                "current_route_label": ROUTE_LABELS[current_route],
                "measurement": measurement,
                "route_breakdown": route_breakdown,
                "anomalies": anomalies,
            })

        totals = {route: _bucket_public(bucket) for route, bucket in route_totals.items()}
        all_routes = _counter()
        for bucket in route_totals.values():
            _merge_counter(all_routes, bucket)
        overall = _bucket_public(all_routes)
        proxy_ranked = sorted(
            (
                (item["label"], item.get("route_breakdown", {}).get("proxy", {}).get("total_bytes", 0))
                for item in features
            ),
            key=lambda item: item[1],
            reverse=True,
        )
        top_label, top_bytes = proxy_ranked[0] if proxy_ranked else ("", 0)
        warnings: list[str] = []
        proxy_total = totals["proxy"]
        if proxy_total["requests"] >= 5 and proxy_total["failure_rate"] >= 0.2:
            warnings.append("代理请求失败率偏高，重试可能正在额外消耗流量。")
        if proxy_total["unmeasured_requests"]:
            warnings.append("部分代理请求无法读取响应体大小，当前统计低于实际使用量。")
        if top_bytes:
            warnings.append(f"当前代理流量最高的功能是“{top_label}”。")

        return {
            "scope": "application_http_body",
            "started_at": started_at,
            "updated_at": updated_at,
            "measurement_note": (
                "统计应用层 HTTP 请求/响应正文；不含 HTTP 头、TLS、SOCKS/代理封装、"
                "连接握手及外部浏览器进程流量，因此不能直接等同代理商账单。"
            ),
            "totals": {**totals, "all": overall},
            "features": features,
            "top_proxy_feature": {
                "label": top_label,
                "total_bytes": top_bytes,
            } if top_bytes else None,
            "warnings": warnings,
        }


NETWORK_AUDIT = NetworkAudit()
atexit.register(NETWORK_AUDIT.flush)


def _resolved_route(route: str | Callable[[], str]) -> str:
    try:
        value = route() if callable(route) else route
    except Exception:
        value = "direct"
    value = str(value or "").strip().lower()
    return value if value in _ROUTES else "direct"


def _body_size(value: Any) -> int | None:
    if value is None:
        return 0
    if isinstance(value, str):
        return len(value.encode("utf-8"))
    if isinstance(value, (bytes, bytearray, memoryview)):
        return len(value)
    return None


def _response_body_size(response: Any) -> int | None:
    if response is None:
        return None
    content = getattr(response, "_content", None)
    if isinstance(content, (bytes, bytearray, memoryview)):
        return len(content)
    if getattr(response, "_content_consumed", False):
        try:
            return _body_size(response.content)
        except Exception:
            return None
    # Lightweight fixture/custom clients may expose content without requests'
    # private consumption flags.
    if not hasattr(response, "_content_consumed"):
        try:
            return _body_size(response.content)
        except Exception:
            return None
    return None


def instrument_network_session(
    session: Any,
    feature: str,
    route: str | Callable[[], str] = "direct",
) -> Any:
    """Instrument a requests/curl_cffi-like session exactly once."""
    marker = getattr(session, "_network_audit_instrumented", None)
    if marker:
        return session

    module_name = type(session).__module__
    if module_name.startswith("curl_cffi") and callable(getattr(session, "request", None)):
        original = session.request

        @wraps(original)
        def curl_request(method: Any, url: Any, *args: Any, **kwargs: Any) -> Any:
            response = None
            failed = False
            try:
                response = original(method, url, *args, **kwargs)
                return response
            except BaseException as error:
                response = getattr(error, "response", None)
                failed = True
                raise
            finally:
                upload = getattr(response, "upload_size", None)
                download = getattr(response, "download_size", None)
                measured = isinstance(upload, (int, float)) and isinstance(download, (int, float))
                status = _clean_nonnegative(getattr(response, "status_code", 0))
                NETWORK_AUDIT.record(
                    feature,
                    _resolved_route(route),
                    _clean_nonnegative(upload) if measured else 0,
                    _clean_nonnegative(download) if measured else 0,
                    failed=failed or status >= 400,
                    measured=measured,
                )

        session.request = curl_request
    elif callable(getattr(session, "send", None)):
        original = session.send

        @wraps(original)
        def send(prepared: Any, *args: Any, **kwargs: Any) -> Any:
            response = None
            failed = False
            upload = _body_size(getattr(prepared, "body", None))
            try:
                response = original(prepared, *args, **kwargs)
                return response
            except BaseException as error:
                response = getattr(error, "response", None)
                failed = True
                raise
            finally:
                download = _response_body_size(response)
                measured = upload is not None and download is not None
                status = _clean_nonnegative(getattr(response, "status_code", 0))
                NETWORK_AUDIT.record(
                    feature,
                    _resolved_route(route),
                    upload if measured else 0,
                    download if measured else 0,
                    failed=failed or status >= 400,
                    measured=measured,
                )

        session.send = send
    elif callable(getattr(session, "request", None)):
        # Compatibility for injected lightweight clients used by embedders.
        original = session.request

        @wraps(original)
        def request(method: Any, url: Any, *args: Any, **kwargs: Any) -> Any:
            response = None
            failed = False
            body = kwargs.get("data")
            if body is None and "json" in kwargs:
                try:
                    body = json.dumps(kwargs["json"], ensure_ascii=False)
                except (TypeError, ValueError):
                    body = object()
            upload = _body_size(body)
            try:
                response = original(method, url, *args, **kwargs)
                return response
            except BaseException as error:
                response = getattr(error, "response", None)
                failed = True
                raise
            finally:
                download = _response_body_size(response)
                measured = upload is not None and download is not None
                status = _clean_nonnegative(getattr(response, "status_code", 0))
                NETWORK_AUDIT.record(
                    feature,
                    _resolved_route(route),
                    upload if measured else 0,
                    download if measured else 0,
                    failed=failed or status >= 400,
                    measured=measured,
                )

        session.request = request
    else:
        return session

    try:
        session._network_audit_instrumented = (str(feature), str(route))
    except Exception:
        pass
    return session
