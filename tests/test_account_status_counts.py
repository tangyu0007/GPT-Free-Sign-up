"""Health button counts share the search scope and status normalization."""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import app


def account(email, health, group="default", account_id="", days_old=4, **fields):
    return {"email": email, "health_status": health, "group_id": group,
            "account_id": account_id, "registration_state": "complete",
            "registered_at": (datetime.now(timezone.utc) - timedelta(days=days_old)).isoformat(),
            **fields}


class AccountStatusCountsTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            account("alpha-one@icloud.com", "alive"),
            account("alpha-two@icloud.com", "alive"),
            account("alpha-three@icloud.com", "limited", "other"),
            account("alpha-four@icloud.com", "registration_incomplete"),
            account("beta-five@icloud.com", "invalid", "other"),
            account("beta-six@icloud.com", "reauth_required", ""),
            account("beta-seven@icloud.com", "error", ""),
            account("beta-eight@icloud.com", "unknown"),
            account("beta-nine@icloud.com", ""),
            account("beta-ten@icloud.com", "legacy_unrecognized", account_id="scoped-id"),
        ]
        engine = {"GROUPS_FILE": "fixture-groups.json", "ACCOUNTS_FILE": "fixture-accounts.sqlite3",
                  "list_groups": lambda *_: [{"id": "default", "name": "默认分组"}, {"id": "other", "name": "其他分组"}],
                  "load_account_public_views": lambda *_: self.rows}
        patcher = patch.object(app, "engine_or_none", return_value=engine)
        patcher.start()
        self.addCleanup(patcher.stop)

    def request(self, **params):
        return json.loads(app.api_accounts(page=params.pop("page", 1), page_size=params.pop("page_size", 25), **params).body)

    def test_all_buttons_count_the_complete_collection_before_status_and_pagination(self):
        response = self.request(status="alive", page_size=1)
        expected = {"all": 10, "alive": 2, "limited": 1, "invalid": 1,
                    "reauth_required": 1, "registration_incomplete": 1, "error": 1, "unknown": 3}
        self.assertEqual(response["health_counts"], expected)
        self.assertEqual(response["total"], 2)
        self.assertEqual(len(response["items"]), 1)
        next_page = self.request(status="alive", page=2, page_size=1)
        self.assertEqual(next_page["health_counts"], expected)
        self.assertNotEqual(response["items"][0]["email"], next_page["items"][0]["email"])

    def test_every_button_returns_exactly_its_count_and_the_same_facets(self):
        baseline = self.request()["health_counts"]
        for status, count in baseline.items():
            with self.subTest(status=status):
                response = self.request(status="" if status == "all" else status)
                self.assertEqual(response["total"], count)
                self.assertEqual(response["health_counts"], baseline)
                if status != "all":
                    self.assertTrue(all(row["health_status"] == status for row in response["items"]))

    def test_search_scopes_all_counts_without_being_limited_to_the_active_status(self):
        response = self.request(q="ALPHA", status="limited")
        self.assertEqual(response["health_counts"]["all"], 4)
        self.assertEqual(response["health_counts"]["alive"], 2)
        self.assertEqual(response["health_counts"]["limited"], 1)
        self.assertEqual(response["health_counts"]["registration_incomplete"], 1)
        self.assertEqual(response["health_counts"]["unknown"], 0)
        self.assertEqual([row["email"] for row in response["items"]], ["alpha-three@icloud.com"])
        by_id = self.request(q="scoped-id", status="unknown")
        self.assertEqual(by_id["health_counts"]["all"], 1)
        self.assertEqual(by_id["health_counts"]["unknown"], 1)

    def test_empty_and_unrecognized_health_values_share_the_unknown_button(self):
        before = copy.deepcopy(self.rows)
        self.rows.append(account("normalized@icloud.com", " ALIVE "))
        response = self.request(status=" UNKNOWN ")
        self.assertEqual(response["total"], 3)
        self.assertEqual(response["health_counts"]["alive"], 3)
        self.assertTrue(all(row["health_status"] == "unknown" for row in response["items"]))
        self.assertEqual(self.rows[:len(before)], before)

    def test_legacy_group_parameter_is_applied_before_counts_and_status(self):
        response = self.request(group="other", status="invalid")
        self.assertEqual(response["health_counts"]["all"], 2)
        self.assertEqual(response["health_counts"]["limited"], 1)
        self.assertEqual(response["health_counts"]["invalid"], 1)
        self.assertEqual(response["total"], 1)
        self.assertEqual(response["items"][0]["group"], "其他分组")
        ungrouped = self.request(group="ungrouped")
        self.assertEqual(ungrouped["health_counts"]["all"], 2)
        self.assertEqual({row["health_status"] for row in ungrouped["items"]}, {"reauth_required", "error"})

    def test_empty_search_results_keep_every_count_key_with_zero(self):
        response = self.request(q="does-not-exist")
        self.assertEqual(response["items"], [])
        self.assertEqual(response["total"], 0)
        self.assertEqual(len(response["health_counts"]), 8)
        self.assertTrue(all(value == 0 for value in response["health_counts"].values()))
        self.assertEqual(response["registration_counts"], {
            "complete": 0, "pending": 0, "recycled": 0,
            "automatic_pending": 0, "manual_blocked": 0,
        })
        self.assertEqual(response["offer_counts"], {
            "all": 0, "eligible": 0, "discount": 0, "ineligible": 0, "pending": 0,
        })

    def test_registered_over_three_days_is_a_clickable_combining_filter(self):
        self.rows[1]["registered_at"] = (
            datetime.now(timezone.utc) - timedelta(days=1)
        ).isoformat()
        response = self.request(registered_age="older_than_3d")
        self.assertEqual(response["age_counts"]["older_than_3d"], 9)
        self.assertEqual(response["total"], 9)
        self.assertNotIn("alpha-two@icloud.com", {row["email"] for row in response["items"]})
        combined = self.request(registered_age="older_than_3d", status="alive")
        self.assertEqual(combined["total"], 1)
        self.assertEqual(combined["items"][0]["email"], "alpha-one@icloud.com")

    def test_offer_filter_works_in_compatibility_engine_and_combines(self):
        self.rows[0].update(
            has_access_token=True,
            trial_eligibility_status="eligible",
            trial_eligibility_label="零元优惠",
        )
        self.rows[1].update(has_access_token=True)
        eligible = self.request(offer_status="eligible")
        self.assertEqual(eligible["total"], 1)
        self.assertEqual(eligible["items"][0]["email"], "alpha-one@icloud.com")
        expected_counts = {
            "all": 10, "eligible": 1, "discount": 0, "ineligible": 0, "pending": 9,
        }
        self.assertEqual(eligible["offer_counts"], expected_counts)
        pending_alive = self.request(offer_status="pending", status="alive")
        self.assertEqual(pending_alive["total"], 1)
        self.assertEqual(pending_alive["items"][0]["email"], "alpha-two@icloud.com")
        pending = self.request(offer_status="pending")
        self.assertEqual(pending["total"], 9)
        self.assertEqual(pending["offer_counts"], expected_counts)
        self.assertTrue(all(row["trial_eligibility_status"] == "pending" for row in pending["items"]))
        self.assertTrue(all(row["trial_eligibility_label"] == "待检测" for row in pending["items"]))

    def test_registration_completion_counts_are_independent_of_health_and_pagination(self):
        self.rows[0]["health_status"] = "unknown"
        self.rows[1]["registration_state"] = "security_pending"
        self.rows[3]["registration_state"] = "registration_incomplete"
        for status in ["", "alive", "unknown", "registration_incomplete"]:
            with self.subTest(status=status):
                response = self.request(status=status, page_size=1)
                self.assertEqual(response["registration_counts"], {
                    "complete": 8, "pending": 2, "recycled": 0,
                    "automatic_pending": 2, "manual_blocked": 0,
                })
        response = self.request(q="alpha")
        self.assertEqual(response["registration_counts"], {
            "complete": 2, "pending": 2, "recycled": 0,
            "automatic_pending": 2, "manual_blocked": 0,
        })

    def test_all_unfinished_accounts_are_owned_by_the_secondary_worker(self):
        self.rows[0].update(
            registration_state="registration_incomplete",
            security_completion_error="registration_identity_verification_required",
        )
        self.rows[1]["registration_state"] = "security_pending"
        response = self.request()
        self.assertEqual(response["registration_counts"], {
            "complete": 8, "pending": 2, "recycled": 0,
            "automatic_pending": 2, "manual_blocked": 0,
        })

    def test_registration_summary_filters_are_clickable_facets_and_combine_with_health(self):
        self.rows[0].update(
            registration_state="registration_incomplete",
            security_completion_error="registration_identity_verification_required",
        )
        self.rows[1].update(registration_state="security_pending", health_status="alive")
        baseline = self.request()["registration_counts"]

        pending = self.request(registration_status="pending")
        self.assertEqual(pending["registration_counts"], baseline)
        self.assertEqual(pending["total"], 2)
        self.assertEqual({row["email"] for row in pending["items"]}, {
            "alpha-one@icloud.com", "alpha-two@icloud.com",
        })

        intersection = self.request(
            q="alpha",
            status="alive",
            registration_status="pending",
        )
        self.assertEqual(intersection["total"], 2)
        self.assertEqual(intersection["registration_counts"], self.request(q="alpha")["registration_counts"])

    def test_recycled_accounts_are_not_left_in_the_secondary_queue(self):
        self.rows[0].update(
            registration_state="security_pending",
            recovery_disposition="recycled",
            secondary_recovery_attempts=3,
        )
        response = self.request()
        self.assertEqual(response["registration_counts"]["pending"], 0)
        self.assertEqual(response["registration_counts"]["recycled"], 0)
        self.assertEqual(response["health_counts"]["all"], 9)
        self.assertEqual(response["total"], 9)
        self.assertNotIn("alpha-one@icloud.com", {row["email"] for row in response["items"]})
        recycled = self.request(registration_status="recycled")
        self.assertEqual(recycled["total"], 0)
        self.assertEqual(recycled["items"], [])


if __name__ == "__main__":
    unittest.main()
