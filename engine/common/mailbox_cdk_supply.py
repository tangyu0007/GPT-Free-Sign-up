"""Redeem user-supplied Yumihub cards and durably hand mailboxes to an importer."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock, RLock
from urllib.parse import urlsplit
import copy
import hashlib
import io
import ipaddress
import json
import os
import re
import tempfile
import uuid
import zipfile

import requests

from common.network_audit_adapter import instrument_network_session

SOURCE = "https://card-redeem.yumihub.online"
MAX_ARCHIVE = 24 * 1024 * 1024
MAX_UNPACKED = 64 * 1024 * 1024
EMAIL = re.compile(r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
URL = re.compile(r"https?://[^\s<>\"'\]\[)]+", re.I)


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class SupplyError(RuntimeError):
    def __init__(self, message, kind="pending", *, retry_after=0):
        super().__init__(message)
        self.kind = kind
        try:
            self.retry_after = max(0.0, float(retry_after or 0))
        except (TypeError, ValueError):
            self.retry_after = 0.0


def parse_codes(text):
    result = []
    seen = set()
    for line in str(text or "").replace("\ufeff", "").replace("\u200b", "").splitlines():
        code = line.strip().upper()
        if not code:
            continue
        if not re.fullmatch(r"[A-Z0-9_-]{6,128}", code):
            raise ValueError("CDK 格式不正确，请每行只填写一张卡密")
        if code not in seen:
            result.append(code)
            seen.add(code)
    return result


def _pickup_url(value):
    text = str(value or "").strip().rstrip("，。；,;")
    try:
        parsed = urlsplit(text)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username or parsed.password:
            return ""
        host = parsed.hostname.lower()
        if host == "localhost" or "." not in host or host.endswith((".local", ".localhost", ".internal")):
            return ""
        try:
            if not ipaddress.ip_address(host).is_global:
                return ""
        except ValueError:
            pass
        return text
    except ValueError:
        return ""


def parse_delivery(payload):
    """Read text/JSON/ZIP without extracting files or executing supplier content."""
    result = {}
    budget = [0, 0]

    def add(email, url):
        address = str(email or "").strip().lower()
        link = _pickup_url(url)
        if not EMAIL.fullmatch(address) or not link:
            return
        if address in result and result[address] != link:
            raise SupplyError("发货文件中同邮箱有多个取件地址，请先核对文件", "format")
        result[address] = link

    def read_json(value, depth=0):
        if depth > 12:
            return
        if isinstance(value, dict):
            email = value.get("email") or value.get("address") or value.get("mailbox")
            if isinstance(email, str):
                for key in ("pickup_url", "pickup_link", "mail_url", "code_url", "api_url", "url", "link", "api_key"):
                    if isinstance(value.get(key), str):
                        add(email, value[key])
            for child in value.values():
                if isinstance(child, (dict, list)):
                    read_json(child, depth + 1)
                elif isinstance(child, str) and "@" in child and "http" in child:
                    read_text(child)
        elif isinstance(value, list):
            for child in value:
                read_json(child, depth + 1)

    def read_text(text):
        for line in text.splitlines():
            # Only a line with one unambiguous mailbox is accepted.
            emails = set(EMAIL.findall(line))
            links = [link for value in URL.findall(line.replace("\\/", "/")) if (link := _pickup_url(value))]
            if len(emails) == 1 and len(set(links)) == 1:
                add(next(iter(emails)), links[0])

    def visit(data, depth=0):
        budget[0] += len(data)
        if budget[0] > MAX_UNPACKED or depth > 3:
            raise SupplyError("发货文件过大或嵌套过深，请手动核对", "format")
        if data.startswith(b"PK"):
            try:
                with zipfile.ZipFile(io.BytesIO(data)) as archive:
                    for info in archive.infolist():
                        if info.is_dir():
                            continue
                        budget[1] += 1
                        if budget[1] > 2000 or info.file_size > MAX_UNPACKED - budget[0] or info.flag_bits & 1:
                            raise SupplyError("发货压缩包无法安全读取，请手动核对", "format")
                        if Path(info.filename).suffix.lower() in {".txt", ".json", ".csv", ".zip"}:
                            visit(archive.read(info), depth + 1)
            except (zipfile.BadZipFile, RuntimeError, OSError):
                raise SupplyError("发货压缩包不完整，请查询原卡密的发货结果", "format") from None
            return
        text = None
        for encoding in ("utf-8-sig", "utf-16", "gb18030"):
            try:
                text = data.decode(encoding)
                break
            except UnicodeError:
                continue
        if text is None:
            return
        try:
            value = json.loads(text)
        except ValueError:
            read_text(text)
        else:
            read_json(value)

    if len(payload) > MAX_ARCHIVE:
        raise SupplyError("发货文件过大，请手动核对", "format")
    visit(payload)
    if not result:
        raise SupplyError("发货文件未识别到邮箱和取件链接，文件已保留，请先核对", "format")
    return [{"email": email, "api_key": link} for email, link in result.items()]


class YumihubClient:
    def __init__(self, session=None):
        self.session = session or requests.Session()
        self.session.trust_env = False
        # CDK redemption is deliberately direct.  Ignore both environment
        # proxy variables and any explicit proxies left on an injected session.
        self.session.proxies.clear()
        instrument_network_session(self.session, "mailbox_cdk_supply", "direct")

    def close(self):
        self.session.close()

    def _request(self, method, path, **kwargs):
        try:
            return self.session.request(method, SOURCE + path, timeout=(8, 90), allow_redirects=False, **kwargs)
        except requests.RequestException:
            raise SupplyError(
                "取号服务连接中断，原卡密和请求编号已保留，稍后会先核对发货结果",
                retry_after=10,
            ) from None

    @staticmethod
    def _retry_after(response, default):
        try:
            return max(1.0, min(300.0, float(response.headers.get("Retry-After") or default)))
        except (AttributeError, TypeError, ValueError):
            return float(default)

    def _json(self, response):
        try:
            value = response.json()
        except (ValueError, requests.RequestException):
            raise SupplyError("取号服务返回异常，请稍后核对原兑换结果") from None
        if not isinstance(value, dict):
            raise SupplyError("取号服务返回异常，请稍后核对原兑换结果")
        return value

    def _file(self, response):
        if not response.ok:
            raise SupplyError("发货文件暂时无法下载，稍后会继续核对原卡密")
        if len(response.content) > MAX_ARCHIVE or not response.content:
            raise SupplyError("发货文件为空或过大，请先核对原卡密的发货结果")
        return response.content

    def confirm_batch_archive(self, code, archive_count, *, stop_check=None):
        """Confirm one exhausted card belongs to a locally saved batch delivery."""
        if callable(stop_check) and stop_check():
            raise SupplyError("任务已停止，尚未核对批量发货", "stopped")
        response = self._request("POST", "/api/redeem-status-batch", json={"codes": [code]})
        if not response.ok:
            status_code = int(getattr(response, "status_code", 0) or 0)
            raise SupplyError(
                f"暂时无法核对原批量发货（HTTP {status_code or '异常'}）",
                "rate_limited" if status_code == 429 else "pending",
                retry_after=self._retry_after(response, 15 if status_code == 429 else 10),
            )
        rows = self._json(response).get("results")
        if not isinstance(rows, list):
            raise SupplyError("原批量发货状态不完整，请稍后重试")
        matches = [
            row for row in rows
            if isinstance(row, dict)
            and str(row.get("code") or "").strip().upper() == code
        ]
        if len(matches) != 1:
            raise SupplyError("原批量卡密状态暂时无法确认，请稍后重试")
        row = matches[0]
        if row.get("status") != "download_limit_reached":
            return 0
        try:
            delivered = int(row.get("archive_account_count") or 0)
            card_count = int(row.get("account_count") or 0)
        except (TypeError, ValueError):
            delivered = card_count = 0
        if (
            row.get("kind", "delivery") == "delivery"
            and row.get("archive_id")
            and row.get("redeemed_at")
            and delivered == archive_count
            and card_count > 0
        ):
            return card_count
        raise SupplyError(
            "卡密下载次数已用尽，但本地批量发货文件与取号站记录不一致，已留待人工核对",
            "manual_review",
        )

    def acquire(self, code, job_id, *, stop_check=None):
        def guard():
            if callable(stop_check) and stop_check():
                raise SupplyError("任务已停止，尚未提交新的兑换请求", "stopped")

        guard()
        settings = self._request("GET", "/api/public/redeem-settings")
        if not settings.ok:
            status_code = int(getattr(settings, "status_code", 0) or 0)
            raise SupplyError(
                f"暂时无法读取取号服务设置（HTTP {status_code or '异常'}），稍后自动重试",
                "rate_limited" if status_code == 429 else "pending",
                retry_after=self._retry_after(settings, 15 if status_code == 429 else 10),
            )
        if (self._json(settings).get("turnstile") or {}).get("required"):
            raise SupplyError("取号网站现要求人机验证，请到网站完成兑换后导入邮箱", "manual")
        guard()
        status = self._request("POST", "/api/redeem-status-batch", json={"codes": [code]})
        if not status.ok:
            status_code = int(getattr(status, "status_code", 0) or 0)
            raise SupplyError(
                f"暂时无法核对卡密状态（HTTP {status_code or '异常'}），本次未提交新的兑换",
                "rate_limited" if status_code == 429 else "pending",
                retry_after=self._retry_after(status, 15 if status_code == 429 else 10),
            )
        rows = self._json(status).get("results")
        if not isinstance(rows, list) or not rows:
            raise SupplyError("卡密状态不完整，请稍后核对原兑换结果")
        delivery = next((row for row in rows if isinstance(row, dict) and row.get("can_download") and row.get("kind", "delivery") == "delivery"), None)
        if delivery:
            body = {"code": code, "kind": "delivery"}
            if delivery.get("archive_ids"):
                body["archive_ids"] = delivery["archive_ids"]
            elif delivery.get("archive_id"):
                body["archive_id"] = delivery["archive_id"]
            guard()
            return self._file(self._request("POST", "/api/redeem-archive-download", json=body))
        statuses = {row.get("status") for row in rows if isinstance(row, dict)}
        if "invalid" in statuses:
            raise SupplyError("CDK 无效，已停止使用这张卡密", "invalid")
        if "download_limit_reached" in statuses:
            raise SupplyError(
                "卡密下载次数已用尽且没有可核对的本地发货文件，已留待人工核对",
                "manual_review",
            )
        if statuses != {"unused"}:
            raise SupplyError("原卡密的发货结果尚未就绪，请稍后再试；暂不使用下一张卡密")
        # This is the irreversible boundary.  A graceful stop arriving before
        # it prevents a new redemption; once the request is sent, its response
        # is still archived and imported so a consumed card cannot be lost.
        guard()
        response = self._request("POST", "/api/redeem-batch", json={"codes": [code], "turnstile_token": "", "job_id": job_id})
        if not response.ok or "json" in response.headers.get("Content-Type", "").lower():
            value = self._json(response)
            if value.get("request_replayed"):
                # The status request immediately above confirmed that the card
                # is still unused.  Reusing an old request id can therefore
                # never produce a delivery: rotate it instead of leaving this
                # card at the head of the pending queue forever.
                raise SupplyError(
                    "原请求编号已失效，卡密仍未使用，已生成新请求编号",
                    "replayed_unused",
                )
            if value.get("all_already_used"):
                raise SupplyError("原兑换已受理，稍后会先查询这张卡密的发货文件")
            if response.status_code == 429:
                raise SupplyError(
                    "取号服务繁忙或限流，请稍后继续原请求",
                    "rate_limited",
                    retry_after=self._retry_after(response, 15),
                )
            raise SupplyError("兑换结果尚未确认，请先核对原卡密；暂不使用下一张卡密")
        if int(response.headers.get("X-Redemption-Deferred-Count") or 0) > 0:
            raise SupplyError(
                "供应商暂时缺货，卡密已保留，稍后可重试",
                "deferred",
                retry_after=60,
            )
        return self._file(response)

    def acquire_many(self, codes, job_id, *, stop_check=None):
        """Redeem up to twenty new cards with one status call and one request."""
        normalized = list(dict.fromkeys(str(code or "").strip().upper() for code in codes if str(code or "").strip()))
        if not normalized:
            raise SupplyError("没有待用 CDK，请先保存卡密", "empty")
        if len(normalized) > 20:
            raise ValueError("单次最多批量提取 20 张 CDK")

        def guard():
            if callable(stop_check) and stop_check():
                raise SupplyError("任务已停止，尚未提交新的兑换请求", "stopped")

        guard()
        settings = self._request("GET", "/api/public/redeem-settings")
        if not settings.ok:
            status_code = int(getattr(settings, "status_code", 0) or 0)
            raise SupplyError(
                f"暂时无法读取取号服务设置（HTTP {status_code or '异常'}），稍后自动重试",
                "rate_limited" if status_code == 429 else "pending",
                retry_after=self._retry_after(settings, 60 if status_code == 429 else 10),
            )
        if (self._json(settings).get("turnstile") or {}).get("required"):
            raise SupplyError("取号网站现要求人机验证，请到网站完成兑换后导入邮箱", "manual")

        guard()
        status = self._request("POST", "/api/redeem-status-batch", json={"codes": normalized})
        if not status.ok:
            status_code = int(getattr(status, "status_code", 0) or 0)
            raise SupplyError(
                f"暂时无法批量核对卡密状态（HTTP {status_code or '异常'}），本次未提交新的兑换",
                "rate_limited" if status_code == 429 else "pending",
                retry_after=self._retry_after(status, 60 if status_code == 429 else 10),
            )
        rows = self._json(status).get("results")
        if not isinstance(rows, list):
            raise SupplyError("批量卡密状态不完整，请稍后核对原兑换结果")

        by_code = {code: [] for code in normalized}
        for row in rows:
            if not isinstance(row, dict):
                continue
            code = str(row.get("code") or "").strip().upper()
            if code in by_code:
                by_code[code].append(row)

        deliveries = {}
        invalid = []
        unused = []
        pending = []
        for code in normalized:
            matches = by_code.get(code) or []
            delivery = next((
                row for row in matches
                if row.get("can_download") and row.get("kind", "delivery") == "delivery"
            ), None)
            if delivery:
                body = {"code": code, "kind": "delivery"}
                if delivery.get("archive_ids"):
                    body["archive_ids"] = delivery["archive_ids"]
                elif delivery.get("archive_id"):
                    body["archive_id"] = delivery["archive_id"]
                guard()
                deliveries[code] = self._file(
                    self._request("POST", "/api/redeem-archive-download", json=body)
                )
                continue
            statuses = {row.get("status") for row in matches}
            if "invalid" in statuses:
                invalid.append(code)
            elif statuses == {"unused"}:
                unused.append(code)
            else:
                pending.append(code)

        redeemed_payload = None
        confirmed_all = False
        if unused:
            guard()
            response = self._request(
                "POST",
                "/api/redeem-batch",
                json={"codes": unused, "turnstile_token": "", "job_id": job_id},
            )
            if not response.ok or "json" in response.headers.get("Content-Type", "").lower():
                value = self._json(response)
                if value.get("all_already_used") or value.get("request_replayed"):
                    raise SupplyError("批量兑换已受理，稍后会先查询原卡密的发货文件")
                if response.status_code == 429:
                    raise SupplyError(
                        "取号服务繁忙或限流，请稍后继续原批量请求",
                        "rate_limited",
                        retry_after=self._retry_after(response, 60),
                    )
                raise SupplyError("批量兑换结果尚未确认，请先核对原卡密；暂不使用下一批卡密")
            redeemed_payload = self._file(response)
            deferred = int(response.headers.get("X-Redemption-Deferred-Count") or 0)
            failed = int(response.headers.get("X-Redemption-Failure-Count") or 0)
            already_used = int(response.headers.get("X-Redemption-Already-Used-Count") or 0)
            succeeded = int(response.headers.get("X-Redemption-Success-Count") or 0)
            confirmed_all = (
                succeeded == len(unused)
                and deferred == 0
                and failed == 0
                and already_used == 0
            )
        return {
            "deliveries": deliveries,
            "invalid": invalid,
            "pending": pending,
            "redeemed_codes": unused,
            "redeemed_payload": redeemed_payload,
            "confirmed_all": confirmed_all,
        }

    def after_sale(self, code, job_id, *, apply=False, stop_check=None):
        """Check or apply the supplier's one-day mailbox replacement service."""
        if callable(stop_check) and stop_check():
            raise SupplyError("任务已停止，尚未提交邮箱换新请求", "stopped")
        response = self._request(
            "POST",
            "/api/redeem-after-sale",
            json={"codes": [str(code or "").strip().upper()],
                  "apply": bool(apply), "job_id": str(job_id or "")},
        )
        if not response.ok:
            status_code = int(getattr(response, "status_code", 0) or 0)
            raise SupplyError(
                f"暂时无法核对 CDK 售后状态（HTTP {status_code or '异常'}）",
                "rate_limited" if status_code == 429 else "pending",
                retry_after=self._retry_after(response, 15 if status_code == 429 else 10),
            )
        value = self._json(response)
        rows = value.get("results")
        if not isinstance(rows, list) or not rows:
            raise SupplyError("CDK 售后状态不完整，请稍后重试")
        return value

    def replacement_archive(self, code):
        response = self._request(
            "POST",
            "/api/redeem-archive-download",
            json={"code": str(code or "").strip(), "kind": "replacement"},
        )
        return self._file(response)


class MailboxCDKSupply:
    def __init__(self, path, importer, *, client_factory=YumihubClient, log=None):
        self.path = Path(path)
        self.importer = importer
        self.client_factory = client_factory
        self.log = log or (lambda _: None)
        self.lock = RLock()
        self.run_lock = Lock()
        self.running = False
        self._snapshot_stamp = None
        self._snapshot_cache = None

    def _read(self):
        if not self.path.exists():
            return {"version": 1, "enabled": False, "cards": [], "message": "", "imported": 0}
        try:
            value = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(value, dict) or not isinstance(value.get("cards"), list):
                raise ValueError()
            return value
        except (OSError, ValueError):
            raise SupplyError("CDK 记录无法读取，请先检查服务器存储", "storage") from None

    def _write(self, value):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, temporary = tempfile.mkstemp(prefix="." + self.path.name, dir=str(self.path.parent))
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(value, stream, ensure_ascii=False, separators=(",", ":"))
                stream.flush()
                os.fsync(stream.fileno())
                os.chmod(temporary, 0o600)
            os.replace(temporary, self.path)
            self._snapshot_stamp = None
            self._snapshot_cache = None
        finally:
            Path(temporary).unlink(missing_ok=True)

    @contextmanager
    def _edit(self):
        from common.rust_cdk_bridge import exclusive_json_lock
        with self.lock, exclusive_json_lock(self.path):
            value = self._read()
            yield value
            self._write(value)

    def snapshot(self):
        with self.lock:
            try:
                metadata = self.path.stat()
                stamp = (int(metadata.st_mtime_ns), int(metadata.st_size))
            except OSError:
                stamp = None
            if stamp is not None and stamp == self._snapshot_stamp and self._snapshot_cache is not None:
                cached = dict(self._snapshot_cache)
                cached["running"] = self.running
                return cached
            value = self._read()
            cards = value["cards"]
            result = {"enabled": bool(value.get("enabled")), "running": self.running, "source": SOURCE,
                      "ready": sum(row.get("state") == "ready" for row in cards),
                      "pending": sum(row.get("state") in {"pending", "fetching", "downloaded"} for row in cards),
                      "review": sum(row.get("state") == "review" for row in cards),
                      "used": sum(row.get("state") == "complete" for row in cards),
                      "invalid": sum(row.get("state") == "invalid" for row in cards),
                      "replaced": sum(int(row.get("replaced") or 0) for row in cards),
                      "imported": int(value.get("imported") or 0), "message": str(value.get("message") or "")}
            try:
                metadata = self.path.stat()
                self._snapshot_stamp = (int(metadata.st_mtime_ns), int(metadata.st_size))
                self._snapshot_cache = dict(result)
            except OSError:
                self._snapshot_stamp = None
                self._snapshot_cache = None
            return result

    def can_refill(self):
        value = self.snapshot()
        return value["enabled"] and bool(value["ready"] or value["pending"])

    def configure(self, *, enabled, codes=""):
        parsed = parse_codes(codes)
        added = 0
        with self._edit() as value:
            value["enabled"] = bool(enabled)
            existing = {row["code"] for row in value["cards"]}
            for code in parsed:
                if code not in existing:
                    value["cards"].append({"id": hashlib.sha256(code.encode()).hexdigest()[:24], "code": code,
                        "state": "ready", "created_at": now(), "job_id": str(uuid.uuid4())})
                    existing.add(code)
                    added += 1
        return {**self.snapshot(), "added": added}

    def _patch(self, card_id, **fields):
        with self._edit() as value:
            row = next(item for item in value["cards"] if item["id"] == card_id)
            row.update(fields, updated_at=now())
            if "message" in fields:
                value["message"] = fields["message"]

    @staticmethod
    def _delivery_rows(card):
        rows = card.get("deliveries")
        if not isinstance(rows, list):
            return []
        return [
            {"email": str(row.get("email") or "").strip().lower(),
             "api_key": str(row.get("api_key") or "").strip()}
            for row in rows
            if isinstance(row, dict)
            and EMAIL.fullmatch(str(row.get("email") or "").strip().lower())
            and _pickup_url(row.get("api_key"))
        ]

    def _find_card_for_email(self, email):
        """Resolve both new records and old per-CDK archives without exposing codes."""
        target = str(email or "").strip().lower()
        if not EMAIL.fullmatch(target):
            return None
        with self.lock:
            value = self._read()
            cards = copy.deepcopy(value["cards"])
        discovered = {}
        match = None
        for card in cards:
            rows = self._delivery_rows(card)
            if not rows and card.get("state") == "complete":
                archive = self.path.parent / "mailbox_cdk_deliveries" / (str(card.get("id") or "") + ".bin")
                if archive.is_file():
                    try:
                        rows = parse_delivery(archive.read_bytes())
                    except (OSError, SupplyError):
                        rows = []
                    if rows:
                        discovered[str(card.get("id") or "")] = rows
                        card["deliveries"] = rows
            if any(row["email"] == target for row in rows):
                match = card
                break
        if discovered:
            with self._edit() as current:
                for row in current["cards"]:
                    rows = discovered.get(str(row.get("id") or ""))
                    if rows:
                        row["deliveries"] = rows
        return copy.deepcopy(match) if match else None

    @staticmethod
    def _after_sale_result(value, code):
        rows = value.get("results") if isinstance(value, dict) else None
        normalized = str(code or "").strip().upper()
        if not isinstance(rows, list):
            return {}
        return next((
            row for row in rows
            if isinstance(row, dict)
            and str(row.get("code") or "").strip().upper() == normalized
        ), next((row for row in rows if isinstance(row, dict)), {}))

    @staticmethod
    def _current_after_sale_rows(result):
        if not isinstance(result, dict):
            return []
        scan = result.get("scan") if isinstance(result.get("scan"), dict) else {}
        items = scan.get("items") if isinstance(scan.get("items"), list) else []
        replacements = {
            str(row.get("seq")): str(row.get("email") or "").strip().lower()
            for row in (result.get("replaced") or [])
            if isinstance(row, dict) and str(row.get("email") or "").strip()
        }
        rows = []
        for item in items:
            if not isinstance(item, dict) or str(item.get("state") or "") == "blocked":
                continue
            email = replacements.get(
                str(item.get("seq")),
                str(item.get("email") or "").strip().lower(),
            )
            pickup = _pickup_url(item.get("pickup_url"))
            if EMAIL.fullmatch(email) and pickup:
                rows.append({"email": email, "api_key": pickup})
        return rows

    def replace_unavailable(self, email, group_id="", *, stop_check=None):
        """Use the original CDK only when the supplier confirms a damaged slot."""
        if not self.run_lock.acquire(blocking=False):
            raise SupplyError("已有 CDK 取邮箱或换新请求正在处理，请稍候", "busy")
        self.running = True
        client = None
        card = None
        target = str(email or "").strip().lower()
        try:
            card = self._find_card_for_email(target)
            if not card:
                return {"ok": False, "kind": "untracked", "email": target,
                        "message": "该邮箱无法追溯到原 CDK，已跳过自动换新"}
            client = self.client_factory()
            job_id = (
                str(card.get("after_sale_job_id") or "")
                if str(card.get("after_sale_target") or "").strip().lower() == target
                else ""
            ) or str(uuid.uuid4())
            checked_value = client.after_sale(
                card["code"], job_id, apply=False, stop_check=stop_check,
            )
            checked = self._after_sale_result(checked_value, card["code"])
            scan = checked.get("scan") if isinstance(checked.get("scan"), dict) else {}
            items = scan.get("items") if isinstance(scan.get("items"), list) else []
            target_item = next((
                item for item in items
                if isinstance(item, dict)
                and str(item.get("email") or "").strip().lower() == target
            ), None)
            if not checked.get("ok") or not target_item:
                message = str(checked.get("error") or "取号站未找到该邮箱的售后记录")
                self._patch(card["id"], message=message)
                return {"ok": False, "kind": "not_found", "email": target, "message": message}
            if str(target_item.get("state") or "") != "replaceable":
                message = str(target_item.get("block_reason") or "取号站未判定该邮箱可换新")
                self._patch(card["id"], message=message)
                return {"ok": False, "kind": "not_replaceable", "email": target,
                        "state": str(target_item.get("state") or ""), "message": message}

            self._patch(
                card["id"],
                after_sale_job_id=job_id,
                after_sale_target=target,
                after_sale_state="applying",
                message="取号站已确认邮箱损坏，正在申请换新…",
            )
            applied_value = client.after_sale(
                card["code"], job_id, apply=True, stop_check=stop_check,
            )
            applied = self._after_sale_result(applied_value, card["code"])
            replaced_count = int(applied.get("replaced_count") or 0)
            rows = self._current_after_sale_rows(applied)
            if replaced_count and not rows:
                archive = applied_value.get("archive") if isinstance(applied_value, dict) else None
                archive_code = str(archive.get("code") or "") if isinstance(archive, dict) else ""
                if archive_code:
                    rows = parse_delivery(client.replacement_archive(archive_code))
            if replaced_count <= 0:
                message = "取号站检查完成，但本次没有可换新的邮箱"
                self._patch(card["id"], after_sale_state="checked", message=message)
                return {"ok": False, "kind": "not_replaced", "email": target,
                        "message": message}
            if not rows:
                raise SupplyError("邮箱已换新，但最新邮箱清单暂时无法读取，请稍后重试")
            target_group = str(card.get("group_id") or group_id)
            imported = self.importer(rows, target_group)
            added = int(imported.get("added") or 0)
            message = f"CDK 售后换新完成：更换 {replaced_count} 个，新增导入 {added} 个"
            with self._edit() as value:
                row = next(item for item in value["cards"] if item["id"] == card["id"])
                row.update(
                    deliveries=rows,
                    after_sale_job_id="",
                    after_sale_target="",
                    after_sale_state="complete",
                    replaced=int(row.get("replaced") or 0) + replaced_count,
                    updated_at=now(),
                )
                value.update(
                    message=message,
                    imported=int(value.get("imported") or 0) + added,
                )
            self.log("[CDK换新] " + message)
            return {"ok": True, "email": target, "replaced": replaced_count,
                    "added": added, "rows": rows, "message": message}
        except SupplyError as error:
            if card:
                self._patch(card["id"], after_sale_state="pending", message=str(error))
            self.log("[CDK换新] " + str(error))
            raise
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
            self.running = False
            self.run_lock.release()
    def _supply_rust(self, *, limit, stop_check=None):
        from common.rust_cdk_bridge import run_supply, RustCdkError
        if not self.run_lock.acquire(blocking=False):
            raise SupplyError("已有 CDK 领取请求正在处理，请稍候", "busy")
        self.running = True
        try:
            result = run_supply(self.path, limit, stop_check=stop_check)
            self.log("[CDK取邮箱] Rust 已完成卡密领取、发货保存与邮箱入库")
            return result
        except RustCdkError as error:
            kind = {
                "cdk_cancelled": "stopped", "cdk_stopped": "stopped",
                "cdk_supply_empty": "empty", "cdk_manual_required": "manual",
                "cdk_manual_review": "manual_review", "cdk_invalid": "invalid",
                "cdk_delivery_deferred": "deferred", "cdk_rate_limited": "rate_limited",
                "cdk_replayed_unused": "replayed_unused",
            }.get(error.code, "pending")
            raise SupplyError(str(error), kind, retry_after=error.retry_after) from None
        finally:
            self._snapshot_stamp = None
            self._snapshot_cache = None
            self.running = False
            self.run_lock.release()

    def supply_one(self, group_id, *, stop_check=None):
        from common.rust_cdk_bridge import configured_binary
        if configured_binary(self.path.resolve().parent.parent):
            return {**self._supply_rust(limit=1, stop_check=stop_check), "group_id": str(group_id or "")}
        if not self.run_lock.acquire(blocking=False):
            raise SupplyError("已有 CDK 取邮箱或售后请求正在处理，请稍候", "busy")
        self.running = True
        card = None
        client = None
        try:
            with self._edit() as value:
                card = next((row for row in value["cards"] if row.get("state") in {"pending", "fetching", "downloaded"}), None)
                card = card or next((row for row in value["cards"] if row.get("state") == "ready"), None)
                if card:
                    target_group = str(card.get("group_id") or group_id)
                    card.update(
                        state="fetching",
                        group_id=target_group,
                        message="正在核对卡密并提取邮箱…",
                        updated_at=now(),
                    )
                    card = copy.deepcopy(card)
            if not card:
                raise SupplyError("没有待用 CDK，请先保存卡密", "empty")
            if callable(stop_check) and stop_check():
                raise SupplyError("任务已停止，尚未兑换新的卡密", "stopped")
            target_group = str(card.get("group_id") or group_id)
            archive_path = self.path.parent / "mailbox_cdk_deliveries" / (card["id"] + ".bin")
            recovered_batch_count = 0
            if archive_path.is_file():
                payload = archive_path.read_bytes()
            else:
                client = self.client_factory()
                batch_job_id = str(card.get("batch_job_id") or "")
                if batch_job_id:
                    batch_name = "batch-" + hashlib.sha256(batch_job_id.encode()).hexdigest()[:24] + ".bin"
                    batch_archive = archive_path.parent / batch_name
                    if batch_archive.is_file():
                        batch_payload = batch_archive.read_bytes()
                        batch_rows = parse_delivery(batch_payload)
                        recovered_batch_count = client.confirm_batch_archive(
                            card["code"], len(batch_rows), stop_check=stop_check,
                        )
                        if recovered_batch_count:
                            payload = batch_payload
                if not recovered_batch_count:
                    payload = client.acquire(
                        card["code"],
                        card["job_id"],
                        stop_check=stop_check,
                    )
                    archive_path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
                    fd, temporary = tempfile.mkstemp(prefix=".delivery-", dir=str(archive_path.parent))
                    try:
                        with os.fdopen(fd, "wb") as stream:
                            stream.write(payload)
                            stream.flush()
                            os.fsync(stream.fileno())
                            os.chmod(temporary, 0o600)
                        os.replace(temporary, archive_path)
                    finally:
                        Path(temporary).unlink(missing_ok=True)
            mailboxes = parse_delivery(payload)
            progress = (
                "批量发货已核实，正在确认邮箱入库…"
                if recovered_batch_count
                else f"已取到 {len(mailboxes)} 个邮箱，正在导入…"
            )
            self._patch(card["id"], state="downloaded", message=progress)
            result = self.importer(mailboxes, target_group)
            added = int(result.get("added") or 0)
            message = (
                f"CDK 原批量发货已核实：本卡 {recovered_batch_count} 个邮箱，新增导入 {added} 个"
                if recovered_batch_count else
                f"CDK 取邮箱完成：取到 {len(mailboxes)} 个，新增 {added} 个，重复 {len(mailboxes) - added} 个"
            )
            with self._edit() as value:
                row = next(item for item in value["cards"] if item["id"] == card["id"])
                row.update(state="complete", updated_at=now(),
                           count=recovered_batch_count or len(mailboxes), added=added)
                # A shared batch archive has no per-card mailbox mapping. Do not
                # attribute every mailbox to this card's after-sale record.
                if not recovered_batch_count:
                    row["deliveries"] = mailboxes
                value.update(message=message, imported=int(value.get("imported") or 0) + added)
            self.log("[CDK取邮箱] " + message)
            return {"ok": True, "received": recovered_batch_count or len(mailboxes),
                    "added": added, "group_id": target_group}
        except SupplyError as error:
            if card:
                if error.kind == "replayed_unused":
                    replacement_job_id = str(uuid.uuid4())
                    message = "原请求编号已失效，卡密仍未使用，已重新排队"
                    self._patch(
                        card["id"],
                        state="ready",
                        job_id=replacement_job_id,
                        message=message,
                    )
                    self.log("[CDK取邮箱] " + message)
                    return {
                        "ok": True,
                        "received": 0,
                        "added": 0,
                        "requeued": True,
                        "group_id": str(card.get("group_id") or group_id),
                    }
                fields = {"state": "invalid" if error.kind == "invalid" else "review" if error.kind == "manual_review" else "ready" if error.kind in {"manual", "deferred", "stopped"} else "pending", "message": str(error)}
                if error.kind == "deferred":
                    fields["job_id"] = str(uuid.uuid4())
                self._patch(card["id"], **fields)
            self.log("[CDK取邮箱] " + str(error))
            raise
        except Exception:
            message = "取号或导入尚未完成，卡密及已下载文件已保留；重试会先恢复原请求"
            if card:
                self._patch(card["id"], state="pending", message=message)
            self.log("[CDK取邮箱] " + message)
            raise SupplyError(message) from None
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
            self.running = False
            self.run_lock.release()
    def supply_many(self, group_id, *, limit=20, stop_check=None):
        """Batch ready cards so a 100-slot window does not trigger 50 API checks."""
        from common.rust_cdk_bridge import configured_binary
        if configured_binary(self.path.resolve().parent.parent):
            return {**self._supply_rust(limit=max(1, min(20, int(limit or 20))), stop_check=stop_check), "group_id": str(group_id or "")}
        wanted = max(2, min(20, int(limit or 20)))
        if not self.run_lock.acquire(blocking=False):
            raise SupplyError("已有 CDK 取邮箱请求正在处理，请稍候", "busy")
        self.running = True
        selected = []
        client = None
        try:
            with self.lock:
                value = self._read()
                if any(row.get("state") in {"pending", "fetching", "downloaded"} for row in value["cards"]):
                    raise SupplyError("已有待确认 CDK，先核对原请求再提取新卡", "busy")
                selected = [
                    copy.deepcopy(row)
                    for row in value["cards"]
                    if row.get("state") == "ready"
                ][:wanted]
            if len(selected) < 2:
                raise SupplyError("可批量提取的待用 CDK 不足", "empty")
            if callable(stop_check) and stop_check():
                raise SupplyError("任务已停止，尚未兑换新的卡密", "stopped")

            target_group = str(group_id or "")
            batch_job_id = str(uuid.uuid4())
            selected_ids = {row["id"] for row in selected}
            with self._edit() as value:
                for row in value["cards"]:
                    if row.get("id") in selected_ids:
                        row.update(
                            state="fetching",
                            group_id=target_group,
                            batch_job_id=batch_job_id,
                            updated_at=now(),
                        )
                value["message"] = f"正在批量核对并提取 {len(selected)} 张卡密…"

            client = self.client_factory()
            outcome = client.acquire_many(
                [row["code"] for row in selected],
                batch_job_id,
                stop_check=stop_check,
            )
            code_to_card = {row["code"]: row for row in selected}
            completed_codes = set()
            invalid_codes = set(outcome.get("invalid") or [])
            pending_codes = set(outcome.get("pending") or [])
            received = 0
            added = 0

            def save_payload(path, payload):
                path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
                fd, temporary = tempfile.mkstemp(prefix=".delivery-", dir=str(path.parent))
                try:
                    with os.fdopen(fd, "wb") as stream:
                        stream.write(payload)
                        stream.flush()
                        os.fsync(stream.fileno())
                        os.chmod(temporary, 0o600)
                    os.replace(temporary, path)
                finally:
                    Path(temporary).unlink(missing_ok=True)

            for code, payload in (outcome.get("deliveries") or {}).items():
                card = code_to_card[code]
                archive = self.path.parent / "mailbox_cdk_deliveries" / (card["id"] + ".bin")
                save_payload(archive, payload)
                mailboxes = parse_delivery(payload)
                result = self.importer(mailboxes, target_group)
                received += len(mailboxes)
                added += int(result.get("added") or 0)
                completed_codes.add(code)

            redeemed_codes = set(outcome.get("redeemed_codes") or [])
            payload = outcome.get("redeemed_payload")
            if payload:
                batch_name = "batch-" + hashlib.sha256(batch_job_id.encode()).hexdigest()[:24] + ".bin"
                save_payload(self.path.parent / "mailbox_cdk_deliveries" / batch_name, payload)
                mailboxes = parse_delivery(payload)
                result = self.importer(mailboxes, target_group)
                received += len(mailboxes)
                added += int(result.get("added") or 0)
                if outcome.get("confirmed_all"):
                    completed_codes.update(redeemed_codes)
                else:
                    pending_codes.update(redeemed_codes)

            stamp = now()
            with self._edit() as value:
                for row in value["cards"]:
                    if row.get("id") not in selected_ids:
                        continue
                    code = row.get("code")
                    if code in completed_codes:
                        row.update(state="complete", updated_at=stamp, count=1)
                    elif code in invalid_codes:
                        row.update(state="invalid", updated_at=stamp)
                    else:
                        row.update(state="pending", updated_at=stamp)
                message = (
                    f"CDK 批量取邮箱完成：处理 {len(selected)} 张，"
                    f"取到 {received} 个，新增 {added} 个，"
                    f"待确认 {len(pending_codes)} 张，无效 {len(invalid_codes)} 张"
                )
                value.update(
                    message=message,
                    imported=int(value.get("imported") or 0) + added,
                )
            self.log("[CDK取邮箱] " + message)
            return {
                "ok": True,
                "cards": len(selected),
                "received": received,
                "added": added,
                "pending": len(pending_codes),
                "invalid": len(invalid_codes),
                "group_id": target_group,
            }
        except SupplyError as error:
            if selected:
                reset_state = "ready" if error.kind in {"manual", "deferred", "stopped", "rate_limited"} else "pending"
                selected_ids = {row["id"] for row in selected}
                with self._edit() as value:
                    for row in value["cards"]:
                        if row.get("id") in selected_ids and row.get("state") == "fetching":
                            row.update(state=reset_state, message=str(error), updated_at=now())
                    value["message"] = str(error)
            self.log("[CDK取邮箱] " + str(error))
            raise
        except Exception:
            message = "批量取号或导入尚未完成，卡密及发货文件已保留；重试会先核对原请求"
            if selected:
                selected_ids = {row["id"] for row in selected}
                with self._edit() as value:
                    for row in value["cards"]:
                        if row.get("id") in selected_ids and row.get("state") == "fetching":
                            row.update(state="pending", message=message, updated_at=now())
                    value["message"] = message
            self.log("[CDK取邮箱] " + message)
            raise SupplyError(message) from None
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass
            self.running = False
            self.run_lock.release()
