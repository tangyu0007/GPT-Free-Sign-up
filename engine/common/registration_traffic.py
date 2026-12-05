"""Count protocol HTTP transfers without recording URLs, bodies or credentials."""
from __future__ import annotations

from contextvars import ContextVar
from functools import wraps
import math
from threading import RLock
import time
from urllib.parse import urlsplit

try:
    from network_audit import NETWORK_AUDIT
except ImportError:  # Engine-only use outside the registration panel.
    NETWORK_AUDIT = None

TRAFFIC_SINK = ContextVar("registration_http_traffic_sink", default=None)

TRAFFIC_CATEGORIES = (
    "auth",
    "sentinel",
    "chatgpt",
    "egress",
    "openai_other",
    "other",
)


def _traffic_category(url: object) -> str:
    """Reduce a request target to a fixed, credential-free traffic bucket."""
    try:
        parsed = urlsplit(str(url))
        host = str(parsed.hostname or "").lower().rstrip(".")
        path = str(parsed.path or "/").lower()
    except Exception:
        return "other"
    if path.rstrip("/") == "/cdn-cgi/trace" and host in {
        "chatgpt.com",
        "www.cloudflare.com",
    }:
        return "egress"
    if host == "auth.openai.com":
        return "auth"
    if host == "sentinel.openai.com":
        return "sentinel"
    if host == "chatgpt.com" or host.endswith(".chatgpt.com"):
        return "chatgpt"
    if host == "openai.com" or host.endswith(".openai.com"):
        return "openai_other"
    return "other"


def _empty_bucket() -> dict[str, int]:
    return {
        "upload": 0,
        "download": 0,
        "requests": 0,
        "measured": 0,
        "failed": 0,
    }


def _bucket_snapshot(bucket: dict[str, int]) -> dict[str, int | None]:
    measured = max(0, int(bucket.get("measured") or 0))
    requests = max(0, int(bucket.get("requests") or 0))
    upload = max(0, int(bucket.get("upload") or 0))
    download = max(0, int(bucket.get("download") or 0))
    return {
        "upload_bytes": upload if measured else None,
        "download_bytes": download if measured else None,
        "total_bytes": upload + download if measured else None,
        "requests": requests,
        "measured_requests": measured,
        "unmeasured_requests": max(0, requests - measured),
        "failed_requests": max(0, int(bucket.get("failed") or 0)),
    }


class RegistrationMetrics:
    """One task's measured HTTP body transfers, retained across transport retries."""
    def __init__(self, feature: str = "registration"):
        self.started = time.monotonic()
        self.lock = RLock()
        self.feature = str(feature or "registration")
        self.upload = self.download = self.requests = self.measured = self.failed = 0
        self.breakdown: dict[str, dict[str, int]] = {}

    def __call__(self, category, upload, download, failed, measured):
        name = str(category or "other")
        if name not in TRAFFIC_CATEGORIES:
            name = "other"
        with self.lock:
            self.requests += 1
            if failed:
                self.failed += 1
            if measured:
                self.measured += 1
                self.upload += max(0, int(upload))
                self.download += max(0, int(download))
            bucket = self.breakdown.setdefault(name, _empty_bucket())
            bucket["requests"] += 1
            if failed:
                bucket["failed"] += 1
            if measured:
                bucket["measured"] += 1
                bucket["upload"] += max(0, int(upload))
                bucket["download"] += max(0, int(download))

    def snapshot(self):
        with self.lock:
            return {
                "elapsed_seconds": round(max(0.0, time.monotonic() - self.started), 3),
                "upload_bytes": self.upload if self.measured else None,
                "download_bytes": self.download if self.measured else None,
                "total_bytes": self.upload + self.download if self.measured else None,
                "requests": self.requests,
                "measured_requests": self.measured,
                "unmeasured_requests": self.requests - self.measured,
                "failed_requests": self.failed,
                "complete": bool(self.requests and self.measured == self.requests),
                "scope": "protocol_http_body",
                "breakdown": {
                    category: _bucket_snapshot(self.breakdown[category])
                    for category in TRAFFIC_CATEGORIES
                    if category in self.breakdown
                },
            }


def public_registration_metrics(value):
    """Expose counters only; historical accounts without metrics remain unknown."""
    if not isinstance(value, dict):
        return None
    result = {"scope": "protocol_http_body", "complete": value.get("complete") is True}
    for key in ("elapsed_seconds", "upload_bytes", "download_bytes", "total_bytes", "requests", "measured_requests", "unmeasured_requests", "failed_requests"):
        number = value.get(key)
        if isinstance(number, (int, float)) and not isinstance(number, bool) and math.isfinite(number) and number >= 0:
            result[key] = round(number, 3) if key == "elapsed_seconds" else int(number)
        else:
            result[key] = None
    source_breakdown = value.get("breakdown")
    if isinstance(source_breakdown, dict):
        public_breakdown: dict[str, dict[str, int | None]] = {}
        for category in TRAFFIC_CATEGORIES:
            bucket = source_breakdown.get(category)
            if not isinstance(bucket, dict):
                continue
            cleaned: dict[str, int | None] = {}
            for key in (
                "upload_bytes",
                "download_bytes",
                "total_bytes",
                "requests",
                "measured_requests",
                "unmeasured_requests",
                "failed_requests",
            ):
                number = bucket.get(key)
                cleaned[key] = (
                    int(number)
                    if isinstance(number, (int, float))
                    and not isinstance(number, bool)
                    and math.isfinite(number)
                    and number >= 0
                    else None
                )
            public_breakdown[category] = cleaned
        if public_breakdown:
            result["breakdown"] = public_breakdown
    return result


def instrument_proxy_session(session, proxy: str):
    if getattr(session, "_registration_traffic_instrumented", False):
        return session
    original = session.request
    @wraps(original)
    def request(method, url, *args, **kwargs):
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
            sink = TRAFFIC_SINK.get()
            try:
                upload = getattr(response, "upload_size", None)
                download = getattr(response, "download_size", None)
                measured = isinstance(upload, (int, float)) and isinstance(download, (int, float))
                status = int(getattr(response, "status_code", 0) or 0)
                failed = failed or status >= 400
                clean_upload = max(0, int(upload)) if measured else 0
                clean_download = max(0, int(download)) if measured else 0
                if callable(sink):
                    sink(_traffic_category(url), max(0, int(upload)) if measured else 0,
                         max(0, int(download)) if measured else 0, failed, measured)
                if NETWORK_AUDIT is not None:
                    NETWORK_AUDIT.record(
                        getattr(sink, "feature", "registration"),
                        "proxy" if str(proxy or "").strip() else "direct",
                        clean_upload,
                        clean_download,
                        failed=failed,
                        measured=measured,
                    )
            except Exception:
                pass
    session.request = request
    session._registration_traffic_instrumented = True
    return session
