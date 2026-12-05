"""Offer detection concurrency, retry and failure diagnostics."""
from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]

from common.trial_eligibility_jobs import (  # noqa: E402
    OFFER_CHECK_DEFAULT_CONCURRENCY,
    TrialEligibilityJobs,
    _failure_category,
    _failure_message,
)
from common.account_health import InvalidAccessTokenError  # noqa: E402
from common.trial_eligibility import (  # noqa: E402
    _request_context,
    check_trial_eligibility,
    normalize_codex_usage,
)


class TrialEligibilityJobTests(unittest.TestCase):
    def test_expired_at_skips_offer_network_request(self):
        with patch("common.trial_eligibility._session") as session:
            with self.assertRaisesRegex(InvalidAccessTokenError, "AT 已到期"):
                check_trial_eligibility({"access_token": "x.eyJleHAiOjF9.x"})
        session.assert_not_called()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "accounts.json"

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def wait(manager: TrialEligibilityJobs, timeout: float = 2.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            job = manager.active()
            if job and job["status"] in {"completed", "stopped"}:
                return job
            time.sleep(0.01)
        raise AssertionError("offer job did not finish")

    def test_default_concurrency_is_two_hundred(self):
        self.assertEqual(OFFER_CHECK_DEFAULT_CONCURRENCY, 200)

    def test_finished_jobs_are_pruned_and_large_item_lists_are_truncated(self):
        manager = TrialEligibilityJobs(path=self.path, max_records=1)
        records = [
            {"email": f"offer-{index}@example.invalid", "access_token": "fixture-at"}
            for index in range(510)
        ]
        result = {
            "eligibility_status": "ineligible",
            "label": "无优惠",
            "promo_campaign_id": "",
            "has_promotion": False,
        }
        with patch(
            "common.trial_eligibility_jobs.check_trial_eligibility",
            return_value=result,
        ), patch(
            "common.trial_eligibility_jobs.update_account_record_fields",
        ) as writer, patch(
            "common.trial_eligibility_jobs.release_process_memory",
        ) as release:
            for _ in range(2):
                started = manager.start(records, concurrency=200)
                self.assertEqual(started["items_total"], 510)
                self.assertEqual(len(started["items"]), 500)
                job = self.wait(manager, timeout=5)
                self.assertEqual(job["status"], "completed")
                self.assertEqual(job["concurrency"], 200)
        self.assertEqual(len(manager.jobs), 1)
        self.assertEqual(len(manager.active()["items"]), 500)
        self.assertEqual(release.call_count, 2)
        self.assertEqual(writer.call_count, 42)
        self.assertTrue(
            all(len(call.args[0]) <= 25 for call in writer.call_args_list),
        )

    def test_transport_failure_rotates_once_and_reports_recovery(self):
        manager = TrialEligibilityJobs(path=self.path)
        record = {
            "email": "offer@example.invalid",
            "access_token": "fixture-at",
            "proxy": "socks5h://user-Lsid-12345678:pass@gateway.invalid:9595",
        }
        result = {
            "eligibility_status": "eligible",
            "label": "零元优惠",
            "promo_campaign_id": "plus-1-month-free",
            "has_promotion": True,
        }
        with (
            patch(
                "common.trial_eligibility_jobs.check_trial_eligibility",
                side_effect=[
                    RuntimeError("curl: (97) cannot complete SOCKS5 connection"),
                    result,
                ],
            ) as check,
            patch(
                "common.trial_eligibility_jobs.rotate_proxy_node",
                return_value="socks5h://rotated@gateway.invalid:9595",
            ),
            patch("common.trial_eligibility_jobs.update_account_record_fields"),
        ):
            manager.start([record], concurrency=1)
            job = self.wait(manager)
        self.assertEqual(job["eligible"], 1)
        self.assertEqual(job["failed"], 0)
        self.assertEqual(job["retried"], 1)
        self.assertEqual(job["retry_recovered"], 1)
        self.assertEqual(job["failure_reasons"], {})
        self.assertEqual(check.call_count, 2)
        self.assertEqual(
            [item.kwargs["timeout"] for item in check.call_args_list],
            [10.0, 10.0],
        )

    def test_invalid_at_renews_with_saved_password_totp_before_offer_check(self):
        manager = TrialEligibilityJobs(path=self.path)
        record = {
            "email": "renew-offer@example.invalid",
            "access_token": "expired-at",
            "password": "saved-password",
            "totp_secret": "SAVEDTOTP",
        }
        result = {
            "eligibility_status": "eligible",
            "label": "零元优惠",
            "promo_campaign_id": "plus-1-month-free",
            "has_promotion": True,
        }
        saved = []
        with (
            patch(
                "common.trial_eligibility_jobs.check_trial_eligibility",
                side_effect=[InvalidAccessTokenError("token_invalidated"), result],
            ),
            patch(
                "common.trial_eligibility_jobs.account_renewal_attempts",
                return_value=[(
                    "密码+2FA重新登录",
                    lambda: {
                        **record,
                        "access_token": "fresh-at",
                        "fingerprint_country": "PH",
                        "protocol_device_pixel_ratio": "1.25",
                    },
                )],
            ),
            patch(
                "common.trial_eligibility_jobs.update_account_record_fields",
                side_effect=lambda updates, **_kwargs: saved.append(updates),
            ),
        ):
            manager.start([record], concurrency=1)
            job = self.wait(manager)
        self.assertEqual(job["eligible"], 1)
        fields = next(iter(saved[0].values()))
        self.assertEqual(fields["access_token"], "fresh-at")
        self.assertEqual(fields["fingerprint_country"], "PH")
        self.assertEqual(fields["protocol_device_pixel_ratio"], "1.25")

    def test_missing_at_is_renewable_and_key_only_job_loads_credentials(self):
        with self.assertRaises(InvalidAccessTokenError):
            _request_context({"email": "renew@example.invalid"}, "")
        manager = TrialEligibilityJobs(path=self.path)
        key = "email:renew@example.invalid"
        record = {
            "email": "renew@example.invalid",
            "password": "fixture-password",
            "totp_secret": "FIXTURETOTP",
        }
        saved = []

        def query(current, **_kwargs):
            if not current.get("access_token"):
                raise InvalidAccessTokenError("missing access_token")
            return {
                "eligibility_status": "eligible", "label": "零元优惠",
                "promo_campaign_id": "plus-1-month-free",
                "has_promotion": True,
            }

        with patch(
            "common.trial_eligibility_jobs.load_account_records_by_keys",
            return_value={key: record},
        ) as loader, patch(
            "common.trial_eligibility_jobs.check_trial_eligibility",
            side_effect=query,
        ), patch(
            "common.trial_eligibility_jobs.account_renewal_attempts",
            return_value=[("密码+2FA重新登录", lambda: {
                **record, "access_token": "fresh-at",
            })],
        ), patch(
            "common.trial_eligibility_jobs.update_account_record_fields",
            side_effect=lambda updates, **_kwargs: saved.append(updates),
        ):
            manager.start([{"key": key, "email": record["email"]}], concurrency=1)
            job = self.wait(manager)
        loader.assert_called_once()
        self.assertEqual(job["eligible"], 1)
        self.assertEqual(saved[0][key]["access_token"], "fresh-at")

    def test_final_failures_are_grouped_by_reason(self):
        manager = TrialEligibilityJobs(path=self.path)
        records = [
            {"email": f"offer-{index}@example.invalid", "access_token": "fixture-at"}
            for index in range(3)
        ]
        with patch(
            "common.trial_eligibility_jobs.check_trial_eligibility",
            side_effect=[
                RuntimeError("curl: (28) Operation timed out"),
                RuntimeError("token_invalidated: accounts/check HTTP 401"),
                RuntimeError("account_check_http_429"),
            ],
        ):
            manager.start(records, concurrency=1)
            job = self.wait(manager)
        self.assertEqual(job["failed"], 3)
        self.assertEqual(job["failure_reasons"], {
            "timeout": 1,
            "invalid_at": 1,
            "rate_limited": 1,
        })
        self.assertEqual(len(job["failure_details"]), 3)
        self.assertEqual(job["failure_details"][0]["message"], "请求超过 10 秒未返回")

    def test_known_failure_categories_are_stable(self):
        self.assertEqual(_failure_category("curl: (97) SOCKS5 connection"), "proxy_connection")
        self.assertEqual(_failure_category("curl: (28) timed out"), "timeout")
        self.assertEqual(_failure_category("account_check_http_503"), "upstream_error")
        self.assertEqual(_failure_message("unexpected fixture", "other"), "unexpected fixture")

    def test_unrelated_go_promotion_is_authoritatively_no_plus_offer(self):
        response = Mock(status_code=200)
        response.json.return_value = {
            "accounts": {
                "default": {
                    "account": {"plan_type": "free", "is_deactivated": False},
                    "entitlement": {"has_active_subscription": False},
                    "eligible_promo_campaigns": {
                        "go": {"state": "eligible", "id": "go-1-month-free"},
                    },
                },
            },
        }
        session = Mock()
        session.get.return_value = response
        identity = {"impersonate": "chrome", "locale": "en-US"}
        with patch("common.trial_eligibility._session", return_value=session), \
                patch("common.trial_eligibility._request_identity", return_value=identity), \
                patch("common.trial_eligibility._identity_headers", return_value={}):
            result = check_trial_eligibility({"access_token": "fixture-at", "plan_type": "free"})
        self.assertEqual(result["eligibility_status"], "ineligible")
        self.assertEqual(result["reason"], "coupon_not_eligible")
        self.assertEqual(result["zero_state"], "not_eligible")
        self.assertEqual(result["half_price_state"], "not_eligible")
        self.assertEqual(session.get.call_count, 1)

    def test_offer_probe_reuses_one_session_for_subscription_and_coupons(self):
        account_response = Mock(status_code=200)
        account_response.json.return_value = {
            "accounts": {
                "default": {
                    "account": {"plan_type": "free", "is_deactivated": False},
                    "entitlement": {"has_active_subscription": False},
                    "eligible_promo_campaigns": {},
                },
            },
        }
        subscription_response = Mock(status_code=404)
        coupon_response = Mock(status_code=200)
        coupon_response.json.return_value = {"state": "not_eligible"}
        session = Mock()

        def get(url, **_kwargs):
            if "/accounts/check/" in url:
                return account_response
            if "/subscriptions" in url:
                return subscription_response
            return coupon_response

        session.get.side_effect = get
        identity = {"impersonate": "chrome", "locale": "en-US", "user_agent": "fixture"}
        with (
            patch("common.trial_eligibility._session", return_value=session) as factory,
            patch("common.trial_eligibility._request_identity", return_value=identity),
            patch("common.trial_eligibility._identity_headers", return_value={}),
        ):
            result = check_trial_eligibility({
                "access_token": "fixture-at",
                "session": {"account": {"id": "acct-fixture"}},
            })

        self.assertEqual(result["eligibility_status"], "ineligible")
        self.assertEqual(session.get.call_count, 6)
        self.assertEqual(factory.call_count, 1)
        session.close.assert_called_once()

    def test_zero_price_coupon_skips_half_price_probes(self):
        response = Mock(status_code=200)
        response.json.return_value = {
            "accounts": {"default": {
                "account": {"plan_type": "free", "is_deactivated": False},
                "entitlement": {"has_active_subscription": False},
                "eligible_promo_campaigns": {},
            }},
        }
        session = Mock()
        session.get.return_value = response
        with (
            patch("common.trial_eligibility._session", return_value=session),
            patch("common.trial_eligibility._request_identity", return_value={
                "impersonate": "firefox147", "locale": "en-US", "timezone_offset_min": "0",
            }),
            patch("common.trial_eligibility._identity_headers", return_value={}),
            patch("common.trial_eligibility._subscription_state", return_value={}),
            patch("common.trial_eligibility._coupon_state", return_value="eligible") as coupon,
        ):
            result = check_trial_eligibility({"access_token": "fixture-at"})
        self.assertEqual(result["eligibility_status"], "eligible")
        self.assertEqual(result["half_price_state"], "not_eligible")
        coupon.assert_called_once()
        self.assertEqual(coupon.call_args.args[2], "plus-1-month-free")

    def test_codex_usage_normalizes_5h_and_7d_remaining_and_reset_times(self):
        snapshot = normalize_codex_usage(
            {
                "rate_limit": {
                    "primary_window": {
                        "limit_window_seconds": 18_000,
                        "used_percent": 25,
                        "reset_after_seconds": 3_600,
                    },
                    "secondary_window": {
                        "limit_window_seconds": 604_800,
                        "remaining_percent": 60,
                        "reset_at": 1_800_086_400,
                    },
                },
            },
            checked_at="2027-01-15T08:00:00Z",
            now_epoch=1_800_000_000,
        )
        self.assertEqual(snapshot["codex_5h_remaining_percent"], 75)
        self.assertEqual(snapshot["codex_7d_remaining_percent"], 60)
        self.assertEqual(snapshot["codex_5h_reset_at"], "2027-01-15T09:00:00Z")
        self.assertEqual(snapshot["codex_7d_reset_at"], "2027-01-16T08:00:00Z")
        self.assertEqual(snapshot["codex_usage_checked_at"], "2027-01-15T08:00:00Z")

    def test_subscription_endpoint_overrides_stale_free_account_label(self):
        response = Mock(status_code=200)
        response.json.return_value = {
            "accounts": {
                "default": {
                    "account": {"plan_type": "free", "is_deactivated": False},
                    "entitlement": {"has_active_subscription": False},
                    "eligible_promo_campaigns": {},
                },
            },
        }
        session = Mock()
        session.get.return_value = response
        identity = {"impersonate": "chrome", "locale": "en-US"}
        with (
            patch("common.trial_eligibility._session", return_value=session),
            patch("common.trial_eligibility._request_identity", return_value=identity),
            patch("common.trial_eligibility._identity_headers", return_value={}),
            patch(
                "common.trial_eligibility._subscription_state",
                return_value={
                    "plan_type": "plus",
                    "has_active_subscription": True,
                    "active_until": "2026-12-23T00:00:00Z",
                    "source": "backend-api/subscriptions",
                },
            ),
        ):
            result = check_trial_eligibility(
                {"access_token": "fixture-at", "plan_type": "free"},
            )
        self.assertEqual(result["plan_type"], "plus")
        self.assertTrue(result["has_active_subscription"])
        self.assertEqual(result["status"], "plus_active")
        self.assertEqual(result["subscription_source"], "backend-api/subscriptions")

    def test_plan_only_paid_result_skips_subscription_and_coupon_round_trips(self):
        response = Mock(status_code=200)
        response.json.return_value = {
            "accounts": {
                "default": {
                    "account": {"plan_type": "plus", "is_deactivated": False},
                    "entitlement": {"has_active_subscription": True},
                    "eligible_promo_campaigns": {},
                },
            },
        }
        session = Mock()
        session.get.return_value = response
        identity = {"impersonate": "chrome", "locale": "en-US"}
        with (
            patch("common.trial_eligibility._session", return_value=session),
            patch("common.trial_eligibility._request_identity", return_value=identity),
            patch("common.trial_eligibility._identity_headers", return_value={}),
            patch("common.trial_eligibility._subscription_state") as subscription,
            patch("common.trial_eligibility._coupon_state") as coupon,
        ):
            result = check_trial_eligibility(
                {"access_token": "fixture-at", "plan_type": "free"},
                probe_coupons=False,
            )
        self.assertEqual(result["plan_type"], "plus")
        self.assertTrue(result["has_active_subscription"])
        subscription.assert_not_called()
        coupon.assert_not_called()
        self.assertEqual(session.get.call_count, 2)
        self.assertTrue(
            any("/backend-api/wham/usage" in call.args[0] for call in session.get.call_args_list),
        )

    def test_plan_fallback_to_plus_still_reads_usage(self):
        account_response = Mock(status_code=200)
        account_response.json.return_value = {
            "accounts": {"default": {
                "account": {"plan_type": "free", "is_deactivated": False},
                "entitlement": {"has_active_subscription": False},
                "eligible_promo_campaigns": {},
            }},
        }
        usage_response = Mock(status_code=200)
        usage_response.json.return_value = {
            "rate_limit": {"primary_window": {
                "limit_window_seconds": 18_000,
                "remaining_percent": 75,
            }},
        }
        session = Mock()
        session.get.side_effect = lambda url, **_kwargs: (
            usage_response if "/wham/usage" in url else account_response
        )
        with (
            patch("common.trial_eligibility._session", return_value=session),
            patch("common.trial_eligibility._request_identity", return_value={
                "impersonate": "firefox147", "locale": "en-US", "timezone_offset_min": "0",
            }),
            patch("common.trial_eligibility._identity_headers", return_value={}),
            patch("common.trial_eligibility._subscription_state", return_value={
                "plan_type": "plus", "has_active_subscription": True,
                "source": "backend-api/subscriptions",
            }),
        ):
            result = check_trial_eligibility(
                {"access_token": "fixture-at", "plan_type": "free"},
                probe_coupons=False,
            )
        self.assertEqual(result["plan_type"], "plus")
        self.assertEqual(result["codex_5h_remaining_percent"], 75)
        self.assertEqual(session.get.call_count, 2)


if __name__ == "__main__":
    unittest.main()
