"""Local-only adapter for the saobao.lol platform contract.

The dashboard talks to this stable API on loopback. Provider HTTP/SSE details
live here so platform changes can be deployed without rebuilding the Rust core.
Secrets are accepted only in request bodies and are never logged.
"""

from __future__ import annotations

import json
import os
import ssl
import socket
import re
import threading
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener


MAX_INPUT_BYTES = 20 * 1024 * 1024
MAX_JSON_BYTES = 8 * 1024 * 1024
MAX_SSE_BYTES = 1024 * 1024
USER_AGENT = "RegistrationStudio-platform-adapter/1.0"
LIVE_TIMEOUT_SECONDS = 2
CONTRACT_VERSION = 1
_TASK_CACHE_LOCK = threading.Lock()
_TASK_CACHE: dict[str, list[str]] = {}
_TASK_CACHE_LIMIT = 1000


class AdapterError(RuntimeError):
    def __init__(self, code: str, http_status: int = 502) -> None:
        super().__init__(code)
        self.code = code
        self.http_status = http_status


def _origin(value: object) -> str:
    raw = str(value or "").strip()
    parsed = urlsplit(raw)
    loopback = parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "localhost", "::1"}
    if (
        (parsed.scheme != "https" and not loopback)
        or not parsed.hostname
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
        or parsed.path not in {"", "/"}
    ):
        raise AdapterError("platform_base_url_invalid", 400)
    return raw.rstrip("/") + "/"


def _cdk(value: object) -> str:
    raw = str(value or "").strip()
    if not raw or len(raw) > 1024 or any(character.isspace() or ord(character) < 32 for character in raw):
        raise AdapterError("platform_cdk_invalid", 400)
    return raw


def _path(value: object) -> str:
    raw = str(value or "")
    if not raw.startswith("/api/platform/") or "://" in raw or "\r" in raw or "\n" in raw:
        raise AdapterError("platform_path_invalid", 400)
    return raw


def _opener() -> object:
    return build_opener(ProxyHandler({}), HTTPSHandler(context=ssl.create_default_context()))


def _read_limited(response: object, limit: int) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = response.read(min(64 * 1024, limit + 1 - total))
        if not chunk:
            break
        chunks.append(chunk)
        total += len(chunk)
        if total > limit:
            raise AdapterError("platform_response_too_large")
    return b"".join(chunks)


def _first(mapping: object, *names: str) -> object:
    if not isinstance(mapping, dict):
        return None
    for name in names:
        if name in mapping and mapping[name] is not None:
            return mapping[name]
    return None


def _normalize_result(value: object) -> object:
    if not isinstance(value, dict):
        return value
    normalized = dict(value)
    aliases = {
        "eligibility_status": ("eligibility_status", "trial_eligibility_status", "offer_status"),
        "final_amount_cents": ("final_amount_cents", "amount_cents", "checkout_amount_cents", "total_amount_cents"),
        "payment_submit_error": ("payment_submit_error", "payment_error_code", "error_code", "error"),
        "payment_submit_status": ("payment_submit_status", "payment_status"),
        "payment_billing_status": ("payment_billing_status", "billing_status"),
        "payment_success": ("payment_success",),
        "payment_submit_final": ("payment_submit_final",),
        "payment_check_final": ("payment_check_final",),
        "payment_backend_plus_sync_final": ("payment_backend_plus_sync_final",),
        "entitlement_active": ("entitlement_active",),
        "has_active_subscription": ("has_active_subscription",),
    }
    for canonical, names in aliases.items():
        selected = _first(value, *names)
        if selected is not None:
            normalized[canonical] = selected
    return normalized


def _workflow_error_code(value: object) -> str:
    if not isinstance(value, dict):
        return ""
    direct = _machine_code(value)
    if direct:
        return direct
    stages = value.get("protocol_stages")
    if isinstance(stages, list):
        for stage in reversed(stages):
            code = _machine_code(stage)
            if code:
                return code
    return ""


def _normalize_config(value: object) -> object:
    if not isinstance(value, dict):
        return value
    profiles = value.get("provider_profiles")
    gopay = profiles.get("gopay") if isinstance(profiles, dict) else None
    if gopay is None and isinstance(profiles, list):
        gopay = next(
            (
                row
                for row in profiles
                if isinstance(row, dict)
                and str(_first(row, "id", "provider_id", "name") or "").lower() == "gopay"
            ),
            {},
        )
    if not isinstance(gopay, dict):
        gopay = {}
    versions = gopay.get("versions") or []
    version = _first(gopay, "manifest_version", "version", "provider_version")
    if version is None and isinstance(versions, list):
        candidates = [
            _first(row, "version")
            for row in versions
            if isinstance(row, dict) and row.get("implemented") is not False
        ]
        candidates = [candidate for candidate in candidates if isinstance(candidate, int)]
        version = max(candidates) if candidates else None
    manifests = value.get("provider_manifest_versions") or {}
    if version is None and isinstance(manifests, dict):
        version = manifests.get("gopay")
    direct = value.get("direct_submission") or {}
    limits = value.get("task_limits") or {}
    policies = value.get("checkout_payment_policies") or {}
    gopay_policy = (policies.get("gopay") or {}) if isinstance(policies, dict) else {}
    capabilities = gopay.get("capabilities") or {}
    return {
        "release_id": str(value.get("release_id") or value.get("config_version") or "")[:120],
        "provider_profiles": {
            "gopay": {
                "implemented": gopay.get("implemented") is not False,
                "manifest_version": version,
                "capabilities": {"checkout": capabilities.get("checkout") is not False},
            }
        },
        "direct_submission": {
            "min_concurrency": _first(direct, "min_concurrency") or 1,
            "max_concurrency": _first(direct, "max_concurrency") or _first(limits, "max_concurrency") or 100,
            "payment_auto_retry": bool(
                _first(direct, "automatic_payment_retry_supported", "payment_auto_retry")
                or _first(value, "automatic_payment_retry_supported", "payment_auto_retry")
            ),
        },
        "checkout_payment_policies": {
            "gopay": {"automatic": gopay_policy.get("automatic") is not False}
        },
    }


def _normalize_response(path: str, value: object) -> object:
    if path == "/api/platform/config":
        return _normalize_config(value)
    if not isinstance(value, dict):
        return value
    normalized = dict(value)
    if path.startswith("/api/platform/billing/ledger"):
        charges = value.get("charges") or value
        normalized["charges"] = {
            "remainingUses": _first(charges, "remainingUses", "remaining_uses", "remaining"),
            "reservedUses": _first(charges, "reservedUses", "reserved_uses", "reserved"),
        }
    elif "/tasks" in path and "/extraction-operations/" in path:
        page = value.get("page") or {}
        if not isinstance(page, dict):
            page = {}
        rows = _first(page, "rows", "tasks", "items")
        if not isinstance(rows, list):
            rows = _first(value, "tasks", "items", "rows") or []
        normalized["tasks"] = [
            {
                "task_id": _first(row, "task_id", "id"),
                "ordinal": _first(row, "ordinal"),
                "state": _first(row, "state", "status"),
                "error_code": _first(row, "error_code", "error", "code"),
            }
            for row in rows
            if isinstance(row, dict)
        ]
        has_more = _first(value, "has_more")
        if not isinstance(has_more, bool):
            has_more = _first(page, "has_more")
        normalized["has_more"] = has_more is True
        next_after = _first(value, "next_after", "next_cursor")
        if not isinstance(next_after, int):
            next_after = _first(page, "next_after", "next_cursor")
        normalized["next_after"] = next_after
    elif path.startswith("/api/platform/workflows/history"):
        report = value.get("report") or {}
        records = report.get("success_records") or [] if isinstance(report, dict) else []
        normalized["report"] = {
            **(report if isinstance(report, dict) else {}),
            "success_records": [
                {
                    **record,
                    "workflow_id": _first(record, "workflow_id", "task_id", "id"),
                    "result": _normalize_result(record.get("result") or record),
                }
                for record in records
                if isinstance(record, dict)
            ],
        }
    else:
        operation = value.get("operation") or {}
        operation_id = _first(operation, "operation_id", "id") or _first(value, "operation_id")
        if operation_id is not None:
            normalized["operation_id"] = operation_id
        error = _first(value, "error", "error_code", "code")
        if error is not None:
            normalized["error"] = error
    return normalized


def _machine_code(value: object) -> str:
    if not isinstance(value, dict):
        return ""
    nested = value.get("error")
    candidates = (value.get("code"), value.get("error_code"), nested.get("code") if isinstance(nested, dict) else nested)
    for candidate in candidates:
        if isinstance(candidate, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,80}", candidate):
            return candidate
    return ""


def _retry_after_seconds(headers: object) -> int | None:
    raw = headers.get("Retry-After") if headers is not None else None
    if not isinstance(raw, str) or len(raw) > 80:
        return None
    if raw.isdecimal():
        seconds = int(raw)
    else:
        try:
            target = parsedate_to_datetime(raw)
            if target.tzinfo is None:
                target = target.replace(tzinfo=timezone.utc)
            seconds = max(0, int((target - datetime.now(timezone.utc)).total_seconds()))
        except (TypeError, ValueError, OverflowError):
            return None
    return seconds if 0 <= seconds <= 7 * 24 * 60 * 60 else None


def _remember_task_ids(credential: str, value: object) -> None:
    if not isinstance(value, dict):
        return
    tasks = value.get("tasks")
    if not isinstance(tasks, list):
        return
    discovered = [
        str(task.get("task_id") or "").strip()
        for task in tasks
        if isinstance(task, dict) and task.get("task_id")
    ]
    if not discovered:
        return
    with _TASK_CACHE_LOCK:
        existing = _TASK_CACHE.setdefault(credential, [])
        known = set(existing)
        existing.extend(task_id for task_id in discovered if task_id not in known)
        if len(existing) > _TASK_CACHE_LIMIT:
            del existing[:-_TASK_CACHE_LIMIT]


def _targeted_bootstrap(base_url: str, credential: str, headers: dict[str, str]) -> object | None:
    with _TASK_CACHE_LOCK:
        task_ids = list(_TASK_CACHE.get(credential, ()))
    if not task_ids:
        return None
    workflows: list[dict[str, object]] = []
    for offset in range(0, len(task_ids), 100):
        data = json.dumps({"task_ids": task_ids[offset : offset + 100]}, separators=(",", ":")).encode()
        request = Request(
            urljoin(base_url, "api/platform/frontend/tasks"),
            data=data,
            method="POST",
            headers={**headers, "Content-Type": "application/json"},
        )
        try:
            response = _opener().open(request, timeout=45)
            status = int(response.status)
            raw = _read_limited(response, MAX_JSON_BYTES)
        except HTTPError as error:
            status = int(error.code)
            raw = _read_limited(error, MAX_JSON_BYTES)
        except (TimeoutError, socket.timeout, URLError, OSError):
            return None
        if status != 200:
            return None
        try:
            value = json.loads(raw) if raw else {}
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        container = value.get("workflows") if isinstance(value, dict) else None
        rows = container.get("workflows") if isinstance(container, dict) else None
        if not isinstance(rows, list):
            return None
        for row in rows:
            if not isinstance(row, dict):
                continue
            normalized_result = _normalize_result(row.get("result") or {})
            error_code = _workflow_error_code(row)
            normalized_row = {
                "workflow_id": _first(row, "workflow_id", "task_id", "id"),
                "state": _first(row, "state", "status"),
                "terminal": row.get("terminal"),
                "result": normalized_result,
            }
            if error_code:
                normalized_row["error_code"] = error_code
            workflows.append(normalized_row)
    return {
        "ok": True,
        "snapshot": {
            "has_more_tasks": False,
            "workflows": {
                "workflows": workflows,
                "total_count": len(workflows),
                "has_more": False,
            },
        },
    }


def upstream_json(payload: dict[str, object]) -> dict[str, object]:
    base_url = _origin(payload.get("base_url"))
    credential = _cdk(payload.get("cdk"))
    path = _path(payload.get("path"))
    method = str(payload.get("method") or "GET").upper()
    if method not in {"GET", "POST"}:
        raise AdapterError("platform_method_invalid", 400)
    body = payload.get("body")
    data = None if body is None else json.dumps(body, separators=(",", ":")).encode("utf-8")
    headers = {
        "Accept": "application/json",
        "Accept-Encoding": "identity",
        "User-Agent": USER_AGENT,
        "X-CDK": credential,
    }
    if data is not None:
        headers["Content-Type"] = "application/json"
    action_id = str(payload.get("action_id") or "").strip()
    if action_id:
        if len(action_id) > 200 or any(character.isspace() for character in action_id):
            raise AdapterError("platform_action_id_invalid", 400)
        headers["Idempotency-Key"] = action_id
        headers["X-Client-Action-ID"] = action_id
    checkout_task_cursor = str(payload.get("checkout_task_cursor") or "").strip()
    if checkout_task_cursor:
        if (
            method != "GET"
            or path != "/api/platform/frontend/bootstrap"
            or len(checkout_task_cursor) > 500
            or any(character.isspace() for character in checkout_task_cursor)
        ):
            raise AdapterError("platform_checkout_task_cursor_invalid", 400)
        headers["X-Checkout-Task-Cursor"] = checkout_task_cursor
    if method == "GET" and path == "/api/platform/frontend/bootstrap" and not checkout_task_cursor:
        targeted = _targeted_bootstrap(base_url, credential, headers)
        if targeted is not None:
            return {
                "ok": True,
                "contract_version": CONTRACT_VERSION,
                "status": 200,
                "value": targeted,
            }
    request = Request(urljoin(base_url, path.lstrip("/")), data=data, method=method, headers=headers)
    try:
        response = _opener().open(request, timeout=45)
        status = int(response.status)
        response_headers = response.headers
        raw = _read_limited(response, MAX_JSON_BYTES)
    except HTTPError as error:
        status = int(error.code)
        response_headers = error.headers
        raw = _read_limited(error, MAX_JSON_BYTES)
    except (TimeoutError, socket.timeout, URLError, OSError):
        raise AdapterError("platform_request_outcome_unknown") from None
    direct_rate_limit = (
        status == 429 and method == "POST" and path == "/api/platform/extraction-operations/direct"
    )
    if not raw:
        value: object = {}
    else:
        try:
            value = json.loads(raw)
        except (UnicodeDecodeError, json.JSONDecodeError):
            if direct_rate_limit:
                value = {}
            elif status == 403:
                raise AdapterError("platform_non_json_403") from None
            elif status == 429:
                raise AdapterError("platform_non_json_429") from None
            elif 500 <= status <= 599:
                raise AdapterError("platform_non_json_5xx") from None
            else:
                raise AdapterError("platform_non_json_response") from None
    normalized = _normalize_response(path, value)
    if method == "GET" and "/tasks" in path and "/extraction-operations/" in path:
        _remember_task_ids(credential, normalized)
    if direct_rate_limit:
        normalized = {}
        code = _machine_code(value)
        if code:
            normalized["error_code"] = code
        resets_at = value.get("resets_at") if isinstance(value, dict) else None
        if type(resets_at) is int and 0 < resets_at <= 253402300799:
            normalized["resets_at"] = resets_at
        if isinstance(value, dict) and (value.get("accepted") is True or _first(value, "operation_id", "operation")):
            normalized["accepted"] = True
        if code.upper() == "AT_DAILY_LIMIT_REACHED":
            for name in ("limited_ordinals", "rate_limited_ordinals"):
                ordinals = value.get(name)
                if isinstance(ordinals, list) and len(ordinals) <= 1000:
                    normalized[name] = [ordinal for ordinal in ordinals if type(ordinal) is int and 1 <= ordinal <= 1000]
    if status == 429 and isinstance(normalized, dict):
        retry_after = _retry_after_seconds(response_headers)
        if retry_after is not None:
            normalized["retry_after_seconds"] = retry_after
    return {
        "ok": True,
        "contract_version": CONTRACT_VERSION,
        "status": status,
        "value": normalized,
    }


def _apply_live_event(event: str, value: object, output: dict[str, object]) -> None:
    if not isinstance(value, dict):
        return
    if event == "quotes":
        for quote in value.get("quotes") or []:
            if isinstance(quote, dict) and str(quote.get("provider_id") or "").lower() == "gopay":
                output["gopay_cost_millis"] = quote.get("cost_millis")
                output["gopay_quote_available"] = quote.get("available")
                break
    elif event == "payment_availability" and str(value.get("provider_id") or "").lower() == "gopay":
        output["payment_pool_available"] = value.get("available")
        output["payment_accepting"] = value.get("accepting_payments")
        output["payment_cooldown_within_hour"] = value.get("cooldown_within_hour")
        output["payment_cooldown_next_hour"] = value.get("cooldown_next_hour")
        output["payment_succeeded"] = value.get("payments_succeeded")
        output["payment_observed_at"] = value.get("observed_at")
        output["payment_return_schedule"] = value.get("return_schedule")


def live_metrics(payload: dict[str, object]) -> dict[str, object]:
    base_url = _origin(payload.get("base_url"))
    credential = _cdk(payload.get("cdk"))
    request = Request(
        urljoin(base_url, "api/platform/frontend/live"),
        headers={
            "Accept": "text/event-stream",
            "Accept-Encoding": "identity",
            "User-Agent": USER_AGENT,
            "X-CDK": credential,
        },
    )
    try:
        response = _opener().open(request, timeout=LIVE_TIMEOUT_SECONDS)
    except HTTPError as error:
        raise AdapterError("platform_live_http_error", int(error.code)) from None
    except (TimeoutError, socket.timeout, URLError, OSError):
        raise AdapterError("platform_live_unavailable") from None
    output: dict[str, object] = {}
    event = ""
    data: list[bytes] = []
    consumed = 0
    try:
        while consumed <= MAX_SSE_BYTES:
            line = response.readline(MAX_SSE_BYTES + 1 - consumed)
            if not line:
                break
            consumed += len(line)
            if consumed > MAX_SSE_BYTES:
                raise AdapterError("platform_live_response_too_large")
            if line in {b"\n", b"\r\n"}:
                if data:
                    try:
                        value = json.loads(b"\n".join(data))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        value = None
                    _apply_live_event(event, value, output)
                    if {
                        "gopay_cost_millis",
                        "payment_pool_available",
                        "payment_accepting",
                    }.issubset(output):
                        break
                event = ""
                data = []
                continue
            if line.startswith(b"event:"):
                event = line.split(b":", 1)[1].strip().decode("ascii", "ignore")[:80]
            elif line.startswith(b"data:"):
                data.append(line.split(b":", 1)[1].lstrip())
    except (TimeoutError, socket.timeout, OSError):
        pass
    finally:
        response.close()
    if not output:
        raise AdapterError("platform_live_missing_gopay")
    return {"ok": True, "contract_version": CONTRACT_VERSION, "metrics": output}


class Handler(BaseHTTPRequestHandler):
    server_version = "RegistrationStudioPlatformAdapter/1.0"

    def log_message(self, _format: str, *_args: object) -> None:
        return

    def _json(self, status: int, value: object) -> None:
        body = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/health":
            self._json(200, {"ok": True, "adapter": "platformd", "version": CONTRACT_VERSION})
        else:
            self._json(404, {"ok": False, "error": "not_found"})

    def do_POST(self) -> None:  # noqa: N802
        try:
            length = int(self.headers.get("Content-Length") or "0")
            if length < 2 or length > MAX_INPUT_BYTES:
                raise AdapterError("adapter_request_size_invalid", 400)
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict):
                raise AdapterError("adapter_request_invalid", 400)
            if payload.get("contract_version", CONTRACT_VERSION) != CONTRACT_VERSION:
                raise AdapterError("adapter_contract_version_mismatch", 409)
            if self.path == "/v1/request":
                result = upstream_json(payload)
            elif self.path == "/v1/metrics":
                result = live_metrics(payload)
            else:
                raise AdapterError("not_found", 404)
            self._json(200, result)
        except AdapterError as error:
            self._json(error.http_status, {"ok": False, "error": error.code})
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
            self._json(400, {"ok": False, "error": "adapter_request_invalid"})
        except Exception:
            self._json(500, {"ok": False, "error": "adapter_internal_error"})


def main() -> None:
    host = os.environ.get("PLATFORM_ADAPTER_HOST", "127.0.0.1")
    port = int(os.environ.get("PLATFORM_ADAPTER_PORT", "15086"))
    if host not in {"127.0.0.1", "::1"}:
        raise SystemExit("platform adapter must bind to loopback")
    server = ThreadingHTTPServer((host, port), Handler)
    server.serve_forever(poll_interval=0.25)


if __name__ == "__main__":
    main()
