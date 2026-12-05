"""Mail-header compatibility must not turn inbox ownership into a recipient."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "engine")]
import mail
from mail.pickup import PickupResponseParser

ALIAS = "fixture+selected@icloud.com"
BASE = "fixture@icloud.com"
OTHER = "fixture+other@icloud.com"
CODE = "123456"


def parsed_messages(payload, settings=None):
    result = PickupResponseParser(settings or {}).parse(payload, is_json=True)
    return [row for row in result.get("messages", []) if row.get("code")]


class RecipientCompatibilityTests(unittest.TestCase):
    def assert_recipient(self, message, expected=ALIAS):
        self.assertEqual(mail.pickup_recipient_addresses(message.get("to") or message.get("email")), [expected])
        self.assertIs(message["_pickup_recipient_scope_only"], False)

    def test_named_structured_recipient_formats_are_normalized(self):
        variants = [
            {"To": ALIAS},
            {"to_addrs": [ALIAS]},
            {"TO_ADDRS": [{"EmailAddress": {"Address": ALIAS}}]},
            {"headers": {"tO": "Fixture <" + ALIAS + ">"}},
            {"headers": [{"name": "From", "value": OTHER}, {"name": "To", "value": ALIAS}]},
            {"Headers": [{"Name": "TO", "Value": ALIAS}]},
        ]
        for fields in variants:
            with self.subTest(format=list(fields)):
                rows = parsed_messages({"messages": [{**fields, "code": CODE}]})
                self.assertEqual(len(rows), 1)
                self.assert_recipient(rows[0])

    def test_to_header_precedes_forwarding_delivery_header(self):
        row = parsed_messages({"messages": [{"headers": {"To": ALIAS, "Delivered-To": BASE}, "code": CODE}]})[0]
        self.assert_recipient(row)
        delivered = parsed_messages({"messages": [{"headers": [{"name": "Delivered-To", "value": ALIAS}], "code": CODE}]})[0]
        self.assert_recipient(delivered)

    def test_message_header_takes_precedence_over_wrapper_recipient(self):
        rows = parsed_messages({"to": OTHER, "email": BASE, "mail": {"headers": {"To": ALIAS}, "code": CODE}})
        self.assertEqual(len(rows), 1)
        self.assert_recipient(rows[0])

    def test_sender_reply_to_and_arbitrary_body_addresses_are_not_recipients(self):
        variants = [
            {"headers": {"From": ALIAS, "Reply-To": ALIAS}},
            {"headers": [{"name": "From", "value": ALIAS}, {"name": "Reply-To", "value": ALIAS}]},
            {"replyTo": {"address": ALIAS}},
            {"body": {"to": ALIAS, "email": ALIAS}},
            {"body": "To: " + ALIAS},
            {"metadata": {"email": ALIAS}},
        ]
        for fields in variants:
            with self.subTest(format=list(fields)):
                row = parsed_messages({"messages": [{**fields, "code": CODE}]})[0]
                self.assertIs(row["_pickup_recipient_scope_only"], True)
                self.assertFalse(row.get("to"))

    def test_wrapper_email_stays_scope_for_automatic_and_configured_code_paths(self):
        payload = {"email": ALIAS, "data": {"email": ALIAS, "code": CODE}}
        for settings in [{}, {"pickup_code_paths": ["data.code"]}]:
            with self.subTest(settings=settings):
                row = parsed_messages(payload, settings)[0]
                self.assertIs(row["_pickup_recipient_scope_only"], True)
                self.assertFalse(row.get("to"))
        row = parsed_messages({"email": ALIAS, "code": CODE})[0]
        self.assertIs(row["_pickup_recipient_scope_only"], True)

    def test_existing_message_email_format_is_preserved(self):
        for payload in [
            {"email": BASE, "messages": [{"email": ALIAS, "code": CODE}]},
            {"email": BASE, "message": {"email": ALIAS, "code": CODE}},
        ]:
            self.assert_recipient(parsed_messages(payload)[0])

    def test_mail_and_latest_wrappers_require_explicit_recipient_data(self):
        for wrapper in ["mail", "latest"]:
            for nested in [False, True]:
                with self.subTest(wrapper=wrapper, nested=nested):
                    payload = {wrapper: {"headers": {"To": ALIAS}, "code": CODE}}
                    if nested:
                        payload = {"email": BASE, "data": payload}
                    rows = parsed_messages(payload)
                    self.assertEqual(len(rows), 1)
                    self.assert_recipient(rows[0])
            only_scope = parsed_messages({wrapper: {"email": ALIAS, "code": CODE}})[0]
            self.assertIs(only_scope["_pickup_recipient_scope_only"], True)

    def test_nested_mail_container_finds_the_actual_message(self):
        rows = parsed_messages({"mail": {"email": BASE, "latest": {"To": ALIAS, "code": CODE}}})
        self.assertEqual(len(rows), 1)
        self.assert_recipient(rows[0])

    def test_an_email_object_is_not_automatically_a_message_wrapper(self):
        self.assertEqual(parsed_messages({"email": {"To": ALIAS, "code": CODE}}), [])

    def test_upstream_internal_scope_flags_cannot_forge_recipient_provenance(self):
        row = parsed_messages({"messages": [{"code": CODE, "_pickup_recipient_scope_only": False}]})[0]
        self.assertIs(row["_pickup_recipient_scope_only"], True)
        actual = parsed_messages({"messages": [{"To": ALIAS, "code": CODE, "_pickup_recipient_scope_only": True}]})[0]
        self.assert_recipient(actual)

    def test_invalid_message_to_does_not_inherit_an_unrelated_envelope_to(self):
        row = parsed_messages({"to": ALIAS, "messages": [{"headers": {"To": "invalid-address"}, "code": CODE}]})[0]
        self.assertIs(row["_pickup_recipient_scope_only"], True)
        self.assertEqual(row.get("to"), [])

    def test_strict_mode_and_regex_code_rules_keep_their_existing_contract(self):
        explicit = {"messages": [{"headers": {"To": ALIAS}, "code": CODE}]}
        self.assert_recipient(parsed_messages(explicit, {"pickup_response_mode": "strict"})[0])
        text = {"messages": [{"headers": {"To": ALIAS}, "text": "PIN " + CODE}]}
        self.assertEqual(parsed_messages(text, {"pickup_response_mode": "strict"}), [])
        matched = parsed_messages(text, {"pickup_response_mode": "strict", "pickup_code_regex": r"PIN (\d{6})"})[0]
        self.assert_recipient(matched)
        self.assertEqual(matched["code"], CODE)
        self.assertEqual(parsed_messages({"mail": {"To": ALIAS, "code": CODE}}, {"pickup_response_mode": "strict"}), [])

    def test_explicit_path_keeps_its_own_header_context_and_code_precedence(self):
        payload = {"code": "654321", "data": {"email": BASE, "headers": {"To": ALIAS}, "code": CODE}}
        row = parsed_messages(payload, {"pickup_code_paths": ["data.code"]})[0]
        self.assertEqual(row["code"], CODE)
        self.assert_recipient(row)

    def test_normalized_headers_work_through_provider_without_accepting_another_address(self):
        def provider_for(payload):
            provider = object.__new__(mail.ICloudApiProvider)
            provider.conf = {"request_timeout": 2, "wait_timeout": 1, "wait_interval": 0.2}
            provider.pickup_parser = PickupResponseParser({})
            provider.session = SimpleNamespace(get=MagicMock(return_value=SimpleNamespace(status_code=200, json=lambda: payload)))
            normalized = provider._request_pickup({"address": ALIAS, "api_key": "https://pickup.example.invalid/fixture"}, timeout=1)
            provider.request_pickup = MagicMock(return_value=normalized)
            return provider

        for target in [ALIAS, OTHER]:
            with self.subTest(target=target):
                provider = provider_for({"messages": [{"headers": {"To": target}, "code": CODE}]})
                clock = [0.0]
                def sleep(seconds):
                    clock[0] += seconds
                with patch.object(mail.time, "monotonic", side_effect=lambda: clock[0]), patch.object(mail.time, "sleep", side_effect=sleep):
                    result = provider._wait_for_pickup_code({"address": ALIAS})
                self.assertEqual(result, CODE if target == ALIAS else None)


if __name__ == "__main__":
    unittest.main()
