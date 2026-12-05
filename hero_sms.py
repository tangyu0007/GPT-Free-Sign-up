"""HeroSMS activation client used by the registration panel.

HeroSMS exposes the SMS-Activate compatible ``handler_api.php`` protocol.
Keep the secret and all provider traffic on the server; the browser only sees
redacted configuration and aggregate balance/inventory results.
"""
from __future__ import annotations

import random
import re
import json
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import requests


HERO_SMS_API_URL = "https://hero-sms.com/stubs/handler_api.php"
ANY_COUNTRY = "any"
DEFAULT_WAIT_SECONDS = 90
MIN_WAIT_SECONDS = 30
MIN_CANCEL_AGE_SECONDS = 120.0

COUNTRY_NAMES = {
    "0": "俄罗斯", "1": "乌克兰", "2": "哈萨克斯坦", "3": "中国",
    "4": "菲律宾", "6": "印度尼西亚", "7": "马来西亚", "10": "越南",
    "12": "美国（虚拟）", "14": "香港", "16": "英国", "22": "印度",
    "31": "南非", "36": "加拿大", "43": "德国", "52": "泰国",
    "55": "台湾", "56": "西班牙", "73": "巴西", "78": "法国",
    "86": "意大利", "95": "阿联酋", "117": "葡萄牙", "150": "智利",
    "174": "澳大利亚", "185": "美国（实体）", "187": "美国",
    "189": "韩国", "191": "日本",
}


@dataclass(frozen=True)
class HeroSmsActivation:
    activation_id: str
    phone_number: str
    country: str
    price: float = 0.0
    currency: str = "USD"


@dataclass(frozen=True)
class HeroSmsPrewarmLease:
    """One purchased activation together with its original age boundary."""

    activation: HeroSmsActivation
    rented_at_monotonic: float
    rented_at_epoch: float
    ready_at_monotonic: float
    ready_at_epoch: float


class HeroSmsError(RuntimeError):
    """Safe provider error that never contains the API key."""


def hero_sms_prewarm_delay_seconds(wait_timeout: int | float = 0) -> int:
    """Return ``120 - single-number wait`` seconds, never below zero.

    The number is assigned early enough that its configured code-wait window
    brings the total activation age to the provider's two-minute cancellation
    boundary.  Wait windows of 120 seconds or longer need no separate prewarm.
    """

    try:
        wait_seconds = int(float(wait_timeout or DEFAULT_WAIT_SECONDS))
    except (TypeError, ValueError):
        wait_seconds = DEFAULT_WAIT_SECONDS
    wait_seconds = max(MIN_WAIT_SECONDS, min(300, wait_seconds))
    return max(0, int(MIN_CANCEL_AGE_SECONDS) - wait_seconds)


def _activation_price(payload: Any) -> float:
    if not isinstance(payload, dict):
        return 0.0
    for key in ("activationCost", "activation_cost", "cost", "price"):
        try:
            value = float(payload.get(key) or 0)
        except (TypeError, ValueError):
            continue
        if value > 0:
            return value
    return 0.0


def _currency(value: Any) -> str:
    raw = str(value or "").strip().upper()
    return {"156": "CNY", "643": "RUB", "840": "USD", "978": "EUR"}.get(
        raw, raw or "USD",
    )


class HeroSmsClient:
    def __init__(
        self,
        config: dict[str, Any],
        *,
        request_get: Callable[..., Any] = requests.get,
    ) -> None:
        self.api_key = str(config.get("api_key") or "").strip()
        self.service = str(config.get("service") or "dr").strip()
        self.country = str(config.get("country") or "4").strip()
        try:
            self.max_price = max(0.0, float(config.get("max_price") or 0))
        except (TypeError, ValueError):
            self.max_price = 0.0
        self._request_get = request_get
        self.last_wait_diagnostic: dict[str, Any] = {}
        if not self.api_key:
            raise HeroSmsError("尚未填写 Hero-SMS API Key")
        if not self.service:
            raise HeroSmsError("Hero-SMS Service 代码不能为空")
        if self.country != ANY_COUNTRY and not self.country.isdigit():
            raise HeroSmsError("Hero-SMS 国家必须选择具体国家或不限")

    def _get(self, **params: Any) -> Any:
        safe_params = {**params, "api_key": self.api_key}
        try:
            response = self._request_get(
                HERO_SMS_API_URL,
                params=safe_params,
                timeout=(8, 20),
                headers={"Accept": "application/json,text/plain;q=0.9"},
            )
        except requests.RequestException as error:
            raise HeroSmsError(
                f"Hero-SMS 网络请求失败：{type(error).__name__}",
            ) from None
        status = int(getattr(response, "status_code", 0) or 0)
        if status < 200 or status >= 300:
            raise HeroSmsError(f"Hero-SMS HTTP {status or '未知'}")
        return response

    @staticmethod
    def _text(response: Any) -> str:
        return str(getattr(response, "text", "") or "").strip()

    def get_balance(self) -> float:
        text = self._text(self._get(action="getBalance"))
        if text.startswith("ACCESS_BALANCE:"):
            try:
                return float(text.split(":", 1)[1])
            except ValueError:
                pass
        if text in {"BAD_KEY", "NO_KEY"}:
            raise HeroSmsError("Hero-SMS API Key 无效")
        raise HeroSmsError(f"Hero-SMS 查询余额失败：{text[:120] or '空响应'}")

    def get_services(self) -> list[dict[str, str]]:
        """Return provider services while tolerating compatible API shapes."""
        response = self._get(action="getServicesList", lang="cn")
        try:
            payload = response.json()
        except (TypeError, ValueError):
            raise HeroSmsError("Hero-SMS 服务列表响应不是有效 JSON") from None

        if isinstance(payload, dict):
            source = payload.get("services") or payload.get("data") or payload.get("items")
            if source is None:
                source = payload
        else:
            source = payload
        rows: list[dict[str, str]] = []
        if isinstance(source, dict):
            for code, value in source.items():
                if code in {"status", "message", "error"}:
                    continue
                if isinstance(value, dict):
                    service_code = str(value.get("code") or value.get("id") or code).strip()
                    name = str(value.get("name") or value.get("label") or service_code).strip()
                else:
                    service_code = str(code).strip()
                    name = str(value or service_code).strip()
                if service_code:
                    rows.append({"code": service_code, "name": name or service_code})
        elif isinstance(source, list):
            for value in source:
                if not isinstance(value, dict):
                    continue
                service_code = str(value.get("code") or value.get("id") or value.get("service") or "").strip()
                name = str(value.get("name") or value.get("label") or service_code).strip()
                if service_code:
                    rows.append({"code": service_code, "name": name or service_code})
        deduplicated = {row["code"]: row for row in rows}
        return sorted(
            deduplicated.values(),
            key=lambda item: (item["name"].casefold(), item["code"].casefold()),
        )

    def get_countries(self) -> list[dict[str, Any]]:
        response = self._get(action="getPrices", service=self.service)
        try:
            payload = response.json()
        except (TypeError, ValueError):
            raise HeroSmsError("Hero-SMS 国家库存响应不是有效 JSON") from None
        rows: list[dict[str, Any]] = []
        if not isinstance(payload, dict):
            return rows
        for country, services in payload.items():
            if not isinstance(services, dict):
                continue
            offer = services.get(self.service)
            if not isinstance(offer, dict):
                continue
            try:
                price = float(offer.get("cost") or offer.get("price") or 0)
                count = int(
                    offer.get("count") or offer.get("qty")
                    or offer.get("available") or 0
                )
            except (TypeError, ValueError):
                continue
            rows.append({
                "id": str(country),
                "name": COUNTRY_NAMES.get(str(country), f"国家 {country}"),
                "price": price,
                "count": max(0, count),
            })
        return sorted(rows, key=lambda item: (item["price"], -item["count"], item["id"]))

    def _rent_number_from_country(self, country: str) -> HeroSmsActivation:
        params: dict[str, Any] = {
            "action": "getNumberV2",
            "service": self.service,
            "country": country,
        }
        if self.max_price > 0:
            params["maxPrice"] = self.max_price
        response = self._get(**params)
        try:
            payload = response.json()
        except (TypeError, ValueError):
            payload = None
        if isinstance(payload, dict) and payload.get("activationId"):
            activation_id = str(payload["activationId"])
            phone = str(payload.get("phoneNumber") or "").strip()
            prefix = str(payload.get("countryPhoneCode") or "").strip()
            if not phone:
                raise HeroSmsError("Hero-SMS 返回了空手机号")
            if not phone.startswith("+"):
                phone = "+" + (phone if not prefix or phone.startswith(prefix) else prefix + phone)
            return HeroSmsActivation(
                activation_id=activation_id,
                phone_number=phone,
                country=country,
                price=_activation_price(payload),
                currency=_currency(payload.get("currency")),
            )
        text = self._text(response)
        if text.startswith("ACCESS_NUMBER:"):
            try:
                _, activation_id, phone = text.split(":", 2)
            except ValueError:
                pass
            else:
                return HeroSmsActivation(
                    activation_id=activation_id,
                    phone_number="+" + phone.lstrip("+"),
                    country=country,
                )
        errors = {
            "NO_NUMBERS": "当前国家/服务暂时没有号码",
            "NO_BALANCE": "Hero-SMS 余额不足",
            "BAD_KEY": "Hero-SMS API Key 无效",
            "NO_KEY": "Hero-SMS API Key 缺失",
        }
        raise HeroSmsError(errors.get(text, f"Hero-SMS 租号失败：{text[:120] or '空响应'}"))

    def rent_number(self) -> HeroSmsActivation:
        if self.country != ANY_COUNTRY:
            return self._rent_number_from_country(self.country)

        candidates = [
            row for row in self.get_countries()
            if int(row.get("count") or 0) > 0
            and (self.max_price <= 0 or float(row.get("price") or 0) <= self.max_price)
        ]
        if not candidates:
            price_hint = f"且单价不高于 {self.max_price:g}" if self.max_price > 0 else ""
            raise HeroSmsError(f"当前服务没有{price_hint}的可用国家号码")
        last_error: HeroSmsError | None = None
        # Inventory can change between quote and purchase. Try the next
        # cheapest country on NO_NUMBERS, while keeping the provider burst low.
        for row in candidates[:10]:
            try:
                return self._rent_number_from_country(str(row["id"]))
            except HeroSmsError as error:
                last_error = error
                if "暂时没有号码" not in str(error):
                    raise
        raise last_error or HeroSmsError("当前服务暂时没有可用号码")

    def wait_code(
        self,
        activation_id: str,
        *,
        timeout: int = DEFAULT_WAIT_SECONDS,
        resend: Callable[[], None] | None = None,
        stop_check: Callable[[], bool] | None = None,
        progress: Callable[[dict[str, Any]], None] | None = None,
    ) -> str:
        # Code waiting and activation cancellation are deliberately separate.
        # The operator may switch numbers after 30 seconds; the old activation
        # is queued for refundable cancellation once it reaches two minutes.
        wait_seconds = max(MIN_WAIT_SECONDS, min(300, int(timeout)))
        started = time.monotonic()
        deadline = started + wait_seconds
        # A resend after only 20 seconds can invalidate a delayed first SMS.
        # Keep at least half of the configured window for the resent code.
        resend_at = started + max(10.0, min(60.0, wait_seconds * 0.5))
        resent = False
        poll_count = 0
        provider_errors = 0
        consecutive_errors = 0
        last_status = ""
        self.last_wait_diagnostic = {
            "activation_id": str(activation_id),
            "poll_count": 0,
            "provider_errors": 0,
            "resent": False,
            "last_status": "",
            "timed_out": False,
            "cancelled": False,
        }

        def emit(event: str, **fields: Any) -> None:
            remaining = max(0, int(deadline - time.monotonic() + 0.999))
            payload = {
                "event": event,
                "remaining_seconds": remaining,
                "poll_count": poll_count,
                "provider_errors": provider_errors,
                "resent": resent,
                "provider_status": last_status,
                **fields,
            }
            self.last_wait_diagnostic.update(payload)
            if callable(progress):
                try:
                    progress(dict(payload))
                except Exception:
                    pass

        def request_resend() -> None:
            nonlocal resent
            if resent or not callable(resend):
                return
            # SMS-Activate compatible providers use status=3 to announce that
            # another SMS is being requested.  Treat this as best-effort so a
            # transient provider error does not prevent the OpenAI resend.
            try:
                self.set_status(activation_id, 3)
            except Exception:
                pass
            try:
                resend()
            except Exception:
                pass
            resent = True
            emit("resent")

        while time.monotonic() < deadline:
            if callable(stop_check) and stop_check():
                emit("stopped")
                return ""
            try:
                text = self._text(
                    self._get(action="getStatus", id=str(activation_id))
                )
                consecutive_errors = 0
            except HeroSmsError as error:
                provider_errors += 1
                consecutive_errors += 1
                last_status = str(error)[:120]
                emit("provider_error")
                # Poll failures are not proof that the rented number failed.
                # Keep the activation alive and retry inside the same budget.
                delay = min(5.0, 1.5 + consecutive_errors)
                end = min(deadline, time.monotonic() + delay)
                while time.monotonic() < end:
                    if callable(stop_check) and stop_check():
                        emit("stopped")
                        return ""
                    time.sleep(min(0.25, end - time.monotonic()))
                continue
            poll_count += 1
            last_status = text[:120]
            emit("poll")
            if text.startswith("STATUS_OK:"):
                raw = text.split(":", 1)[1]
                match = re.search(r"(?<!\d)(\d{4,8})(?!\d)", raw)
                emit("code_received")
                return match.group(1) if match else raw.strip()
            if text in {"STATUS_CANCEL", "NO_ACTIVATION"}:
                self.last_wait_diagnostic["cancelled"] = True
                emit("cancelled")
                return ""
            if text in {"BAD_KEY", "NO_KEY"}:
                raise HeroSmsError("Hero-SMS API Key 无效")
            if text == "STATUS_WAIT_RESEND" or time.monotonic() >= resend_at:
                request_resend()
            delay = 2.5 + random.random()
            end = min(deadline, time.monotonic() + delay)
            while time.monotonic() < end:
                if callable(stop_check) and stop_check():
                    emit("stopped")
                    return ""
                time.sleep(min(0.25, end - time.monotonic()))
        # One final provider read closes the race where a code arrives exactly
        # as the visible countdown reaches zero.
        try:
            text = self._text(self._get(action="getStatus", id=str(activation_id)))
            poll_count += 1
            last_status = text[:120]
            if text.startswith("STATUS_OK:"):
                raw = text.split(":", 1)[1]
                match = re.search(r"(?<!\d)(\d{4,8})(?!\d)", raw)
                emit("code_received")
                return match.group(1) if match else raw.strip()
        except HeroSmsError as error:
            provider_errors += 1
            last_status = str(error)[:120]
        self.last_wait_diagnostic.update(
            poll_count=poll_count,
            provider_errors=provider_errors,
            resent=resent,
            last_status=last_status,
            timed_out=True,
        )
        emit("timeout")
        return ""

    def set_status(self, activation_id: str, status: int) -> str:
        return self._text(
            self._get(action="setStatus", id=str(activation_id), status=int(status)),
        )

    def finish(self, activation_id: str) -> str:
        return self.set_status(activation_id, 6)

    def cancel(self, activation_id: str) -> str:
        return self.set_status(activation_id, 8)

    def get_status(self, activation_id: str) -> str:
        return self._text(self._get(action="getStatus", id=str(activation_id)))

    def cancel_and_confirm(
        self,
        activation_id: str,
        *,
        rented_at: float | None = None,
        min_age_seconds: float = MIN_CANCEL_AGE_SECONDS,
        confirmation_timeout: float = 45.0,
        progress: Callable[[dict[str, Any]], None] | None = None,
    ) -> dict[str, Any]:
        """Cancel one unused activation and verify that HeroSMS accepted it.

        HeroSMS exposes cancellation only after two minutes.  The old caller
        issued one best-effort ``status=8`` request and swallowed every error;
        early send failures and manual stops could therefore leak paid
        activations.  This method waits for the refundable boundary, retries
        transient provider failures, and never reports success until either
        ``ACCESS_CANCEL`` or a cancelled/missing provider status is observed.
        """

        activation = str(activation_id or "").strip()
        if not activation:
            raise HeroSmsError("Hero-SMS 取消失败：激活编号为空")
        minimum_age = max(0.0, float(min_age_seconds or 0.0))
        purchased_at = (
            float(rented_at)
            if rented_at is not None
            else time.monotonic() - minimum_age
        )
        eligible_at = purchased_at + minimum_age
        cancel_attempts = 0
        provider_errors = 0
        last_response = ""

        def emit(event: str, **fields: Any) -> None:
            if not callable(progress):
                return
            payload = {
                "event": event,
                "cancel_attempts": cancel_attempts,
                "provider_errors": provider_errors,
                "provider_status": last_response,
                **fields,
            }
            try:
                progress(payload)
            except Exception:
                pass

        # Do not abandon an activation merely because the account task was
        # stopped.  Waiting here is intentional: cancelling before this
        # boundary is rejected and was the source of the missing refunds.
        while time.monotonic() < eligible_at:
            remaining = max(0, int(eligible_at - time.monotonic() + 0.999))
            emit("cancel_wait", remaining_seconds=remaining)
            time.sleep(min(1.0, max(0.05, eligible_at - time.monotonic())))

        deadline = time.monotonic() + max(5.0, float(confirmation_timeout or 0.0))
        while time.monotonic() < deadline:
            cancel_attempts += 1
            try:
                last_response = self.cancel(activation)[:120]
            except HeroSmsError as error:
                provider_errors += 1
                last_response = str(error)[:120]
            emit("cancel_request")
            if last_response in {"ACCESS_CANCEL", "STATUS_CANCEL", "NO_ACTIVATION"}:
                emit("cancelled", confirmed=True)
                return {
                    "cancelled": True,
                    "response": last_response,
                    "attempts": cancel_attempts,
                    "provider_errors": provider_errors,
                }

            # Some compatible providers acknowledge status changes with a
            # generic response.  Read the activation status to confirm the
            # cancellation instead of assuming the refund path completed.
            try:
                observed = self.get_status(activation)[:120]
                last_response = observed or last_response
            except HeroSmsError as error:
                provider_errors += 1
                observed = ""
                last_response = str(error)[:120]
            if observed in {"STATUS_CANCEL", "NO_ACTIVATION"}:
                emit("cancelled", confirmed=True)
                return {
                    "cancelled": True,
                    "response": observed,
                    "attempts": cancel_attempts,
                    "provider_errors": provider_errors,
                }
            if observed.startswith("STATUS_OK:"):
                emit("code_received", confirmed=False)
                raise HeroSmsError(
                    "Hero-SMS 取消前验证码已到达，平台已将激活视为成功"
                )

            emit("cancel_retry")
            time.sleep(min(3.0, max(0.05, deadline - time.monotonic())))

        raise HeroSmsError(
            "Hero-SMS 号码取消未确认"
            f"（请求={cancel_attempts}，接口异常={provider_errors}，"
            f"最后状态={last_response or '空响应'}）"
        )


class HeroSmsPrewarmPool:
    """A bounded, job-scoped pool of safely aged HeroSMS activations.

    The configured count is the initial buffer, not a license to purchase an
    unlimited batch.  Extra numbers are purchased only when more concurrent
    phone gates are waiting than the initial buffer can serve.  Every unclaimed
    activation is handed to the durable cancellation recycler on shutdown.
    """

    MAX_COUNT = 20
    MAX_PURCHASE_CONCURRENCY = 5

    def __init__(
        self,
        config: dict[str, Any],
        *,
        count: int,
        wait_timeout: int = DEFAULT_WAIT_SECONDS,
        stop_check: Callable[[], bool] | None = None,
        event: Callable[[dict[str, Any]], None] | None = None,
        client_factory: Callable[[dict[str, Any]], HeroSmsClient] | None = None,
    ) -> None:
        # Never retain runtime helper objects in the recycler configuration.
        self.config = {
            key: value
            for key, value in dict(config or {}).items()
            if not str(key).startswith("_")
        }
        self.target_count = max(1, min(self.MAX_COUNT, int(count or 1)))
        self.wait_timeout = max(
            MIN_WAIT_SECONDS,
            min(300, int(wait_timeout or DEFAULT_WAIT_SECONDS)),
        )
        self.prewarm_seconds = hero_sms_prewarm_delay_seconds(self.wait_timeout)
        self.stop_check = stop_check if callable(stop_check) else (lambda: False)
        self.event = event if callable(event) else None
        self.client_factory = client_factory or HeroSmsClient
        self._condition = threading.Condition(threading.RLock())
        self._purchase_slots = threading.Semaphore(self.MAX_PURCHASE_CONCURRENCY)
        self._leases: list[HeroSmsPrewarmLease] = []
        self._threads: set[threading.Thread] = set()
        self._pending = 0
        self._waiters = 0
        self._started = False
        self._closed = False
        self._purchased = 0
        self._assigned = 0
        self._recycle_queued = 0
        self._purchase_failures = 0
        self._last_error = ""

    @staticmethod
    def _phone_mask(phone_number: str) -> str:
        return re.sub(r"\d(?=\d{4})", "*", str(phone_number or ""))

    def _lease_fields(self, lease: HeroSmsPrewarmLease) -> dict[str, Any]:
        activation = lease.activation
        country = str(activation.country or "")
        return {
            "activation_id": str(activation.activation_id or ""),
            "phone_number": str(activation.phone_number or ""),
            "phone_mask": self._phone_mask(activation.phone_number),
            "country": country,
            "country_name": COUNTRY_NAMES.get(country, f"国家 {country}"),
            "price": float(activation.price or 0),
            "currency": str(activation.currency or "USD"),
            "service": str(self.config.get("service") or "dr"),
            "rented_at_epoch": lease.rented_at_epoch,
            "ready_at_epoch": lease.ready_at_epoch,
            "estimated_expires_at_epoch": lease.rented_at_epoch + 20 * 60,
            "prewarm_seconds": self.prewarm_seconds,
        }

    def _emit(self, event: str, **fields: Any) -> None:
        if not callable(self.event):
            return
        try:
            self.event({"event": event, **fields})
        except Exception:
            pass

    @staticmethod
    def _notify(
        callback: Callable[[dict[str, Any]], None] | None,
        payload: dict[str, Any],
    ) -> None:
        if not callable(callback):
            return
        try:
            callback(dict(payload))
        except Exception:
            pass

    def _schedule_locked(self, count: int) -> None:
        if self._closed:
            return
        for _ in range(max(0, int(count or 0))):
            self._pending += 1
            thread = threading.Thread(
                target=self._purchase_one,
                name="hero-sms-prewarm",
                daemon=True,
            )
            self._threads.add(thread)
            thread.start()

    def start(self) -> None:
        with self._condition:
            if self._started or self._closed:
                return
            self._started = True
            self._schedule_locked(self.target_count)
            self._condition.notify_all()
        self._emit(
            "prewarm_started",
            requested_count=self.target_count,
            prewarm_seconds=self.prewarm_seconds,
        )

    def _purchase_one(self) -> None:
        lease: HeroSmsPrewarmLease | None = None
        error_text = ""
        release_after_purchase = False
        try:
            with self._purchase_slots:
                with self._condition:
                    should_stop = self._closed or self.stop_check()
                if not should_stop:
                    activation = self.client_factory(self.config).rent_number()
                    rented_monotonic = time.monotonic()
                    rented_epoch = time.time()
                    lease = HeroSmsPrewarmLease(
                        activation=activation,
                        rented_at_monotonic=rented_monotonic,
                        rented_at_epoch=rented_epoch,
                        ready_at_monotonic=rented_monotonic + self.prewarm_seconds,
                        ready_at_epoch=rented_epoch + self.prewarm_seconds,
                    )
        except Exception as error:  # noqa: BLE001
            error_text = str(error)[:240]
        finally:
            with self._condition:
                self._pending = max(0, self._pending - 1)
                self._threads.discard(threading.current_thread())
                if error_text:
                    self._purchase_failures += 1
                    self._last_error = error_text
                elif lease is not None:
                    self._purchased += 1
                    release_after_purchase = self._closed or self.stop_check()
                    if not release_after_purchase:
                        self._leases.append(lease)
                        self._leases.sort(key=lambda item: item.ready_at_monotonic)
                self._condition.notify_all()

        if error_text:
            self._emit("prewarm_error", provider_status=error_text)
        elif lease is not None:
            if release_after_purchase:
                self._queue_unused(lease, "预热任务已停止")
            else:
                self._emit(
                    "prewarm_rented",
                    **self._lease_fields(lease),
                    display_status=f"预热中（{self.prewarm_seconds} 秒）",
                )

    def _queue_unused(self, lease: HeroSmsPrewarmLease, reason: str) -> None:
        fields = self._lease_fields(lease)
        eligible_at = max(
            time.time(),
            lease.rented_at_epoch + MIN_CANCEL_AGE_SECONDS,
        )
        try:
            queue_hero_sms_cancellation(
                lease.activation.activation_id,
                config=self.config,
                eligible_at=eligible_at,
                reason=str(reason or "未使用的预热号码")[:120],
            )
            with self._condition:
                self._recycle_queued += 1
            self._emit(
                "prewarm_recycle_queued",
                **fields,
                recycle_after_seconds=max(0, int(eligible_at - time.time() + 0.999)),
                provider_status="后台回收已排队",
                display_status="预热号码未使用，等待后台回收",
            )
        except Exception as error:  # noqa: BLE001
            self._emit(
                "prewarm_recycle_failed",
                **fields,
                provider_status=str(error)[:220],
                display_status="预热号码回收排队失败",
            )

    def acquire(
        self,
        *,
        stop_check: Callable[[], bool] | None = None,
        progress: Callable[[dict[str, Any]], None] | None = None,
    ) -> HeroSmsPrewarmLease:
        """Wait for one mature activation; purchase on demand if buffer is empty."""

        self.start()
        stopped = stop_check if callable(stop_check) else self.stop_check
        acquired = False
        lease: HeroSmsPrewarmLease | None = None
        with self._condition:
            self._waiters += 1
            supply = len(self._leases) + self._pending
            shortage = max(0, self._waiters - supply)
            self._schedule_locked(shortage)
            try:
                while True:
                    if self._closed:
                        raise HeroSmsError("Hero-SMS 预热池已关闭")
                    if stopped():
                        raise HeroSmsError("Hero-SMS 预热等待已停止")
                    now = time.monotonic()
                    if self._leases:
                        candidate = min(
                            self._leases,
                            key=lambda item: item.ready_at_monotonic,
                        )
                        remaining = max(0, int(candidate.ready_at_monotonic - now + 0.999))
                        if remaining <= 0:
                            self._leases.remove(candidate)
                            lease = candidate
                            acquired = True
                            self._waiters = max(0, self._waiters - 1)
                            self._assigned += 1
                            self._condition.notify_all()
                            break
                        payload = {
                            "event": "prewarm_wait",
                            **self._lease_fields(candidate),
                            "remaining_seconds": remaining,
                            "countdown_deadline_at": candidate.ready_at_epoch,
                            "display_status": f"等待预热号码成熟（剩余 {remaining} 秒）",
                        }
                        wait_for = min(1.0, max(0.05, candidate.ready_at_monotonic - now))
                    elif self._pending > 0:
                        payload = {
                            "event": "prewarm_wait",
                            "remaining_seconds": self.prewarm_seconds,
                            "display_status": "正在购买预热号码",
                        }
                        wait_for = 0.5
                    else:
                        raise HeroSmsError(
                            "Hero-SMS 预热号码购买失败："
                            + (self._last_error or "平台未返回可用号码")
                        )
                    self._notify(progress, payload)
                    self._condition.wait(wait_for)
            finally:
                if not acquired:
                    self._waiters = max(0, self._waiters - 1)

        assert lease is not None
        payload = {
            "event": "prewarm_assigned",
            **self._lease_fields(lease),
            "display_status": "预热完成，已分配给账号",
        }
        self._emit(**payload)
        self._notify(progress, payload)
        return lease

    def snapshot(self) -> dict[str, Any]:
        with self._condition:
            now = time.monotonic()
            return {
                "enabled": True,
                "target_count": self.target_count,
                "prewarm_seconds": self.prewarm_seconds,
                "purchased": self._purchased,
                "ready": sum(item.ready_at_monotonic <= now for item in self._leases),
                "warming": sum(item.ready_at_monotonic > now for item in self._leases),
                "pending_purchase": self._pending,
                "assigned": self._assigned,
                "recycle_queued": self._recycle_queued,
                "purchase_failures": self._purchase_failures,
                "last_error": self._last_error,
                "closed": self._closed,
            }

    def close(self, wait_timeout: float = 25.0) -> dict[str, Any]:
        """Stop new purchases and recycle every activation never assigned."""

        with self._condition:
            if not self._closed:
                self._closed = True
                unused = list(self._leases)
                self._leases.clear()
            else:
                unused = []
            threads = list(self._threads)
            self._condition.notify_all()
        for lease in unused:
            self._queue_unused(lease, "接码任务结束，预热号码未使用")
        deadline = time.monotonic() + max(0.0, float(wait_timeout or 0))
        current = threading.current_thread()
        for thread in threads:
            if thread is current:
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            thread.join(remaining)
        result = self.snapshot()
        self._emit("prewarm_closed", **result)
        return result


def public_hero_sms_config(config: dict[str, Any]) -> dict[str, Any]:
    api_key = str(config.get("api_key") or "").strip()
    return {
        "enabled": bool(config.get("enabled")),
        "provider": "HeroSMS",
        "api_key_saved": bool(api_key),
        "api_key_masked": ("••••" + api_key[-4:]) if api_key else "",
        "base_url": HERO_SMS_API_URL,
        "service": str(config.get("service") or "dr"),
        "country": str(config.get("country") or "4"),
        "max_price": float(config.get("max_price") or 0),
        "max_attempts": int(config.get("max_attempts") or 3),
        "timeout": int(config.get("timeout") or DEFAULT_WAIT_SECONDS),
        "prewarm_enabled": bool(config.get("prewarm_enabled")),
        "prewarm_count": max(1, min(20, int(config.get("prewarm_count") or 1))),
        "prewarm_seconds": hero_sms_prewarm_delay_seconds(config.get("timeout") or 0),
    }


class HeroSmsCancellationRecycler:
    """One low-memory worker that cancels expired unused activations.

    Code acquisition never waits for this worker.  Jobs are persisted without
    API keys so a panel restart can resume cancellation with the currently
    saved HeroSMS configuration.
    """

    def __init__(self, store_path: Path | None = None) -> None:
        self.store_path = Path(
            store_path
            or Path(__file__).resolve().parent / "data" / "hero_sms_pending_cancellations.json"
        )
        self.lock = threading.RLock()
        self.wake = threading.Event()
        self.halt = threading.Event()
        self.thread: threading.Thread | None = None
        self.config_loader: Callable[[], dict[str, Any]] | None = None
        self.runtime_configs: dict[str, dict[str, Any]] = {}
        self.jobs: dict[str, dict[str, Any]] = self._load()
        self.completed = 0
        self.failed = 0
        self.last_error = ""

    def _load(self) -> dict[str, dict[str, Any]]:
        try:
            raw = json.loads(self.store_path.read_text(encoding="utf-8-sig"))
        except (FileNotFoundError, OSError, ValueError):
            return {}
        source = raw.get("items") if isinstance(raw, dict) else raw
        if not isinstance(source, list):
            return {}
        result: dict[str, dict[str, Any]] = {}
        for item in source:
            if not isinstance(item, dict):
                continue
            activation_id = str(item.get("activation_id") or "").strip()
            if not activation_id:
                continue
            try:
                eligible_at = float(item.get("eligible_at") or time.time())
                next_attempt_at = float(item.get("next_attempt_at") or eligible_at)
                attempts = max(0, int(item.get("attempts") or 0))
                created_at = float(item.get("created_at") or time.time())
            except (TypeError, ValueError):
                continue
            result[activation_id] = {
                "activation_id": activation_id,
                "eligible_at": eligible_at,
                "next_attempt_at": next_attempt_at,
                "attempts": attempts,
                "created_at": created_at,
                "reason": str(item.get("reason") or "")[:120],
                "last_error": str(item.get("last_error") or "")[:240],
            }
        return result

    def _persist_locked(self) -> None:
        self.store_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.store_path.with_name(
            f".{self.store_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        payload = {
            "items": sorted(
                self.jobs.values(),
                key=lambda item: (float(item.get("next_attempt_at") or 0), item["activation_id"]),
            )
        }
        try:
            temporary.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
                encoding="utf-8",
                newline="\n",
            )
            try:
                os.chmod(temporary, 0o600)
            except OSError:
                pass
            os.replace(temporary, self.store_path)
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass

    def configure(self, loader: Callable[[], dict[str, Any]] | None) -> None:
        with self.lock:
            self.config_loader = loader if callable(loader) else None

    def start(self) -> None:
        with self.lock:
            if self.thread is not None and self.thread.is_alive():
                return
            self.halt.clear()
            self.thread = threading.Thread(
                target=self._loop,
                name="hero-sms-cancellation-recycler",
                daemon=True,
            )
            thread = self.thread
        thread.start()

    def request_stop(self) -> None:
        self.halt.set()
        self.wake.set()

    def stop(self, timeout: float = 5.0) -> None:
        self.request_stop()
        thread = self.thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(max(0.0, float(timeout)))

    def schedule(
        self,
        activation_id: str,
        *,
        config: dict[str, Any] | None = None,
        eligible_at: float,
        reason: str = "",
    ) -> dict[str, Any]:
        activation = str(activation_id or "").strip()
        if not activation:
            raise HeroSmsError("Hero-SMS 回收排队失败：激活编号为空")
        current = time.time()
        eligible = max(current, float(eligible_at or current))
        with self.lock:
            existing = self.jobs.get(activation)
            if existing is None:
                existing = {
                    "activation_id": activation,
                    "eligible_at": eligible,
                    "next_attempt_at": eligible,
                    "attempts": 0,
                    "created_at": current,
                    "reason": str(reason or "")[:120],
                    "last_error": "",
                }
                self.jobs[activation] = existing
            else:
                existing["eligible_at"] = min(float(existing["eligible_at"]), eligible)
                existing["next_attempt_at"] = min(
                    float(existing["next_attempt_at"]), eligible,
                )
            if isinstance(config, dict) and str(config.get("api_key") or "").strip():
                self.runtime_configs[activation] = dict(config)
            self._persist_locked()
            result = dict(existing)
        self.start()
        self.wake.set()
        return result

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "pending": len(self.jobs),
                "completed": self.completed,
                "failed": self.failed,
                "last_error": self.last_error,
                "worker_running": bool(self.thread and self.thread.is_alive()),
            }

    def _config_for(self, activation_id: str) -> dict[str, Any]:
        with self.lock:
            runtime = dict(self.runtime_configs.get(activation_id) or {})
            loader = self.config_loader
        if str(runtime.get("api_key") or "").strip():
            return runtime
        if callable(loader):
            loaded = loader()
            return dict(loaded) if isinstance(loaded, dict) else {}
        return {}

    def _loop(self) -> None:
        while not self.halt.is_set():
            with self.lock:
                job = min(
                    self.jobs.values(),
                    key=lambda item: float(item.get("next_attempt_at") or 0),
                    default=None,
                )
                job = dict(job) if job else None
            if job is None:
                self.wake.wait(30.0)
                self.wake.clear()
                continue
            delay = float(job.get("next_attempt_at") or 0) - time.time()
            if delay > 0:
                self.wake.wait(min(30.0, delay))
                self.wake.clear()
                continue

            activation = str(job["activation_id"])
            error_text = ""
            terminal = False
            try:
                config = self._config_for(activation)
                if not str(config.get("api_key") or "").strip():
                    raise HeroSmsError("Hero-SMS API Key 暂不可用")
                result = HeroSmsClient(config).cancel_and_confirm(
                    activation,
                    min_age_seconds=0,
                    confirmation_timeout=30,
                )
                if not bool(result.get("cancelled")):
                    raise HeroSmsError("Hero-SMS 未确认号码已取消")
            except Exception as error:  # noqa: BLE001
                error_text = str(error)[:240]
                terminal = (
                    "验证码已到达" in error_text
                    or time.time() - float(job.get("created_at") or time.time()) >= 40 * 60
                )
            with self.lock:
                current = self.jobs.get(activation)
                if current is None:
                    continue
                if not error_text:
                    self.jobs.pop(activation, None)
                    self.runtime_configs.pop(activation, None)
                    self.completed += 1
                    self.last_error = ""
                elif terminal:
                    self.jobs.pop(activation, None)
                    self.runtime_configs.pop(activation, None)
                    self.failed += 1
                    self.last_error = error_text
                else:
                    attempts = int(current.get("attempts") or 0) + 1
                    current.update(
                        attempts=attempts,
                        last_error=error_text,
                        next_attempt_at=time.time() + min(300.0, 10.0 * (2 ** min(5, attempts - 1))),
                    )
                    self.last_error = error_text
                self._persist_locked()


HERO_SMS_CANCELLATION_RECYCLER = HeroSmsCancellationRecycler()


def queue_hero_sms_cancellation(
    activation_id: str,
    *,
    config: dict[str, Any],
    eligible_at: float,
    reason: str = "",
) -> dict[str, Any]:
    return HERO_SMS_CANCELLATION_RECYCLER.schedule(
        activation_id,
        config=config,
        eligible_at=eligible_at,
        reason=reason,
    )


def start_hero_sms_cancellation_recycler(
    config_loader: Callable[[], dict[str, Any]] | None = None,
) -> None:
    HERO_SMS_CANCELLATION_RECYCLER.configure(config_loader)
    HERO_SMS_CANCELLATION_RECYCLER.start()


def stop_hero_sms_cancellation_recycler(timeout: float = 5.0) -> None:
    HERO_SMS_CANCELLATION_RECYCLER.stop(timeout)
