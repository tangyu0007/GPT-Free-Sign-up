"""Delayed recipient metadata and automatic-result reconciliation regressions."""
import base64
import asyncio
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock,patch

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT),str(ROOT/'engine')]
import app
import mail
from common import account_store
from register import protocol

ALIAS='fixture+alias@icloud.com'


class DelayedRecipientTests(unittest.TestCase):
    def provider(self):
        provider=object.__new__(mail.ICloudApiProvider)
        provider.conf={'wait_timeout':7,'wait_interval':0.2}
        provider.pickup_parser=SimpleNamespace(regex='',paths=[])
        return provider

    def poll(self,provider,stop=None,mailbox=None):
        clock=[0.0]
        def sleep(seconds):clock[0]+=seconds
        with patch.object(mail.time,'monotonic',side_effect=lambda:clock[0]),patch.object(mail.time,'sleep',side_effect=sleep):
            return provider._wait_for_pickup_code(mailbox or {'address':ALIAS},stop_check=(lambda:stop(clock[0])) if stop else None)

    def test_supplier_outage_is_not_reported_as_mailbox_code_timeout(self):
        provider=self.provider()
        provider.request_pickup=MagicMock(side_effect=mail.ICloudApiError('取件服务请求失败，请稍后重试'))
        mailbox={'address':ALIAS,'provider':'icloud_api'}
        with patch.object(mail.logger,'warning'):
            self.assertIsNone(self.poll(provider,mailbox=mailbox))
        self.assertGreater(mailbox['_pickup_request_errors'],0)
        self.assertEqual(mailbox.get('_pickup_successful_polls',0),0)
        self.assertIn('pickup_service_unavailable',protocol._otp_wait_timeout_message(mailbox,'补密码'))

        provider.request_pickup=MagicMock(return_value={'messages':[]})
        mailbox={'address':ALIAS,'provider':'icloud_api'}
        with patch.object(mail.logger,'warning'):
            self.assertIsNone(self.poll(provider,mailbox=mailbox))
        self.assertGreater(mailbox['_pickup_successful_polls'],0)
        self.assertIn('等待补密码验证码超时',protocol._otp_wait_timeout_message(mailbox,'补密码'))

    def test_supplier_outage_keeps_mailbox_without_counting_code_timeout(self):
        with patch.object(mail, '_set_state') as save, patch.object(
            mail, 'pickup_health_record_code_timeout'
        ) as count_timeout:
            mail.mark_mailbox_result(
                {'address': ALIAS, 'provider': 'icloud_api'},
                success=False, error='pickup_service_unavailable: supplier did not answer',
            )
        save.assert_called_once_with(
            ALIAS, 'pickup_pending',
            'pickup_service_unavailable: 取件服务无响应；未确认邮箱失效或验证码超时'
        )
        count_timeout.assert_not_called()

    def test_unresponsive_pickup_source_is_excluded_before_signup(self):
        read_timeouts = []
        class Response:
            status_code = 200
            def __enter__(self): return self
            def __exit__(self, *_args): return False
            def iter_content(self, **_kwargs): return iter([b'{}'])

        class Session:
            def get(self, url, **kwargs):
                read_timeouts.append(kwargs['timeout'][1])
                if 'down.example' in url:
                    raise mail.requests.ReadTimeout('fixture timeout')
                return Response()
            def close(self): pass

        config = {'providers': [{'type': 'icloud_api', 'enable': True,
            'mailboxes': '\n'.join([
                'one@icloud.com----https://down.example/api/mailbox/one',
                'two@icloud.com----https://down.example/api/mailbox/two',
                'three@icloud.com----https://up.example/share/three/code',
            ])}]}
        with patch.object(mail, '_http_session', side_effect=lambda: Session()):
            mail._PICKUP_SOURCE_HEALTH.clear()
            selected, blocked = mail.available_emails_with_responsive_pickup(
                config, ['one@icloud.com', 'two@icloud.com', 'three@icloud.com']
            )
        self.assertEqual(selected, ['three@icloud.com'])
        self.assertEqual(blocked, 2)
        self.assertTrue(all(value >= 35 for value in read_timeouts))

    def test_http_200_upstream_outage_does_not_pass_preflight(self):
        class Response:
            status_code = 200
            def __init__(self, payload): self.payload = json.dumps(payload).encode()
            def __enter__(self): return self
            def __exit__(self, *_args): return False
            def iter_content(self, **_kwargs): return iter([self.payload])
        class Session:
            def get(self, url, **_kwargs):
                return Response(
                    {'delivery_status': 'waiting', 'wait_reason': 'upstream_retry',
                     'upstream_error_code': 'UPSTREAM_UNREACHABLE'}
                    if 'outage.example' in url else
                    {'delivery_status': 'waiting', 'messages': []}
                )
            def close(self): pass
        config = {'providers': [{'type': 'icloud_api', 'enable': True,
            'mailboxes': '\n'.join([
                'bad@icloud.com----https://outage.example/share/bad',
                'good@icloud.com----https://normal.example/share/good',
            ])}]}
        with patch.object(mail, '_http_session', side_effect=lambda: Session()):
            mail._PICKUP_SOURCE_HEALTH.clear()
            try:
                self.assertEqual(
                    mail.available_emails_with_responsive_pickup(
                        config, ['bad@icloud.com', 'good@icloud.com']
                    ),
                    (['good@icloud.com'], 1),
                )
            finally:
                mail._PICKUP_SOURCE_HEALTH.clear()

    def test_private_pickup_waiting_response_refreshes_after_three_seconds(self):
        from mail.pickup import PickupResponseParser

        class Response:
            status_code = 200
            def __init__(self, payload): self.payload = payload
            def json(self): return self.payload

        provider = self.provider()
        provider.conf.update(request_timeout=30, wait_timeout=12, wait_interval=2)
        provider.pickup_parser = PickupResponseParser({})
        provider.session = SimpleNamespace(get=MagicMock(side_effect=[
            Response({'delivery_status': 'waiting', 'wait_reason': 'upstream_retry',
                      'retryable': True, 'upstream_error_code': 'UPSTREAM_UNREACHABLE',
                      'messages': []}),
            Response({'messages': [{'to': ALIAS, 'code': '123456'}]}),
        ]))
        mailbox = {'address': ALIAS, 'api_key': 'https://pickup.example.invalid/private-fixture'}
        diagnostics = []
        token = mail.PICKUP_DIAGNOSTIC_SINK.set(diagnostics.append)
        clock = [0.0]
        pauses = []
        def sleep(seconds):
            pauses.append(seconds)
            clock[0] += seconds
        try:
            with patch.object(mail.time, 'monotonic', side_effect=lambda: clock[0]), patch.object(
                mail.time, 'sleep', side_effect=sleep
            ):
                result = provider._wait_for_pickup_code(mailbox)
        finally:
            mail.PICKUP_DIAGNOSTIC_SINK.reset(token)
        self.assertEqual(result, '123456')
        self.assertEqual(provider.session.get.call_count, 2)
        self.assertGreaterEqual(sum(pauses), 3)
        self.assertLessEqual(provider.session.get.call_args_list[0].kwargs['timeout'][1], 12)
        self.assertTrue(any('错误代码=UPSTREAM_UNREACHABLE' in line for line in diagnostics))
        self.assertFalse(any('private-fixture' in line or '123456' in line for line in diagnostics))

    def test_private_pickup_request_allows_thirty_second_server_poll(self):
        from mail.pickup import PickupResponseParser

        provider = self.provider()
        provider.conf['request_timeout'] = 30
        provider.pickup_parser = PickupResponseParser({})
        provider.session = SimpleNamespace(get=MagicMock(return_value=SimpleNamespace(
            status_code=200,
            json=lambda: {'delivery_status': 'waiting', 'messages': []},
        )))
        mailbox = {'address': ALIAS, 'api_key': 'https://pickup.example.invalid/private-fixture'}
        result = provider._request_pickup(mailbox, timeout=45)
        self.assertEqual(result['messages'], [])
        self.assertGreaterEqual(provider.session.get.call_args.kwargs['timeout'][1], 35)

    def test_private_pickup_http_error_code_is_safe_and_distinguishes_410(self):
        provider = self.provider()
        provider.conf['request_timeout'] = 30
        provider.pickup_parser.mode = 'compatible'
        provider.session = SimpleNamespace(get=MagicMock(return_value=SimpleNamespace(
            status_code=410,
            json=lambda: {'error': 'replace', 'message': 'https://private.example/secret'},
        )))
        with self.assertRaises(mail.ICloudApiError) as error:
            provider._request_pickup({'address': ALIAS, 'api_key': 'https://pickup.example.invalid/secret'})
        self.assertIn('HTTP 410', str(error.exception))
        self.assertIn('错误代码=replace', str(error.exception))
        self.assertNotIn('secret', str(error.exception))
        self.assertEqual(mail._pickup_public_error_code({'upstream_error_code': 'private_token_123'}), '')

    def test_private_pickup_read_timeout_has_local_error_code(self):
        provider = self.provider()
        provider.conf['request_timeout'] = 30
        provider.pickup_parser.mode = 'compatible'
        provider.session = SimpleNamespace(get=MagicMock(side_effect=mail.requests.ReadTimeout(
            'https://pickup.example.invalid/private-secret'
        )))
        with self.assertRaises(mail.ICloudApiError) as error:
            provider._request_pickup({'address': ALIAS, 'api_key': 'https://pickup.example.invalid/private-secret'}, timeout=45)
        self.assertIn('错误代码=PICKUP_READ_TIMEOUT', str(error.exception))
        self.assertNotIn('private-secret', str(error.exception))

    def test_only_upstream_waiting_responses_do_not_count_as_bad_mailbox(self):
        provider = self.provider()
        provider.conf['wait_interval'] = 3
        mailbox = {'address': ALIAS, 'api_key': 'https://pickup.example.invalid/private-fixture',
                   'provider': 'icloud_api'}
        def waiting(target, *, timeout):
            target['_pickup_error_code'] = 'UPSTREAM_UNREACHABLE'
            target['_pickup_wait_error'] = '取件服务上游暂时不可用（错误代码=UPSTREAM_UNREACHABLE）'
            return {'messages': []}
        provider.request_pickup = MagicMock(side_effect=waiting)
        with patch.object(mail.logger, 'warning'):
            self.assertIsNone(self.poll(provider, mailbox=mailbox))
        reason = protocol._otp_wait_timeout_message(mailbox, '注册')
        self.assertIn('pickup_service_unavailable', reason)
        self.assertIn('错误代码=UPSTREAM_UNREACHABLE', reason)
        with patch.object(mail, '_set_state') as save, patch.object(
            mail, 'pickup_health_record_code_timeout'
        ) as count_timeout:
            mail.mark_mailbox_result(mailbox, success=False, error=reason)
        save.assert_called_once()
        self.assertEqual(save.call_args.args[1], 'pickup_pending')
        count_timeout.assert_not_called()

    def test_upstream_error_persists_across_resend_phase_network_timeouts(self):
        provider = self.provider()
        provider.conf['wait_interval'] = 3
        mailbox = {'address': ALIAS, 'api_key': 'https://pickup.example.invalid/private-fixture',
                   'provider': 'icloud_api'}
        def upstream_wait(target, *, timeout):
            target['_pickup_error_code'] = 'UPSTREAM_UNREACHABLE'
            return {'messages': []}
        provider.request_pickup = MagicMock(side_effect=upstream_wait)
        with patch.object(mail.logger, 'warning'):
            self.assertIsNone(self.poll(provider, mailbox=mailbox))
        provider.request_pickup = MagicMock(side_effect=mail.ICloudApiError(
            '取件服务读取超时（错误代码=PICKUP_READ_TIMEOUT）'
        ))
        with patch.object(mail.logger, 'warning'):
            self.assertIsNone(self.poll(provider, mailbox=mailbox))
        self.assertIn('pickup_service_unavailable', mailbox['_last_code_wait_error'])
        self.assertIn('错误代码=UPSTREAM_UNREACHABLE', mailbox['_last_code_wait_error'])

    def test_clean_empty_poll_then_supplier_timeout_does_not_count_as_bad_mailbox(self):
        provider=self.provider()
        provider.conf['wait_interval']=3
        mailbox={'address':ALIAS, 'api_key':'https://pickup.example.invalid/private-fixture',
                 'provider':'icloud_api'}
        calls=[0]
        def unstable(_target, *, timeout):
            calls[0]+=1
            if calls[0]==1:
                return {'messages': []}
            raise mail.ICloudApiError('取件服务读取超时（错误代码=PICKUP_READ_TIMEOUT）')
        provider.request_pickup=MagicMock(side_effect=unstable)
        with patch.object(mail.logger,'warning'):
            self.assertIsNone(self.poll(provider,mailbox=mailbox))
        self.assertGreater(mailbox['_pickup_successful_polls'],0)
        self.assertGreater(mailbox['_pickup_request_errors'],0)
        self.assertIn('pickup_service_unavailable',mailbox['_last_code_wait_error'])
        self.assertIn('pickup_service_unavailable',protocol._otp_wait_timeout_message(mailbox,'补密码'))

    def test_upstream_failure_then_clean_empty_poll_stays_supplier_failure(self):
        provider=self.provider()
        provider.conf['wait_interval']=3
        mailbox={'address':ALIAS, 'api_key':'https://pickup.example.invalid/private-fixture',
                 'provider':'icloud_api'}
        def upstream(target, *, timeout):
            target['_pickup_error_code']='UPSTREAM_UNREACHABLE'
            return {'messages': []}
        provider.request_pickup=MagicMock(side_effect=upstream)
        with patch.object(mail.logger,'warning'):
            self.assertIsNone(self.poll(provider,mailbox=mailbox))
        self.assertTrue(mailbox['_pickup_transaction_infra_seen'])
        def clean(target, *, timeout):
            target['_pickup_error_code']=''
            return {'messages': []}
        provider.request_pickup=MagicMock(side_effect=clean)
        with patch.object(mail.logger,'warning'):
            self.assertIsNone(self.poll(provider,mailbox=mailbox))
        self.assertIn('pickup_service_unavailable',protocol._otp_wait_timeout_message(mailbox,'补密码'))

    def test_live_pickup_outage_blocks_later_batches_despite_healthy_preflight(self):
        source = 'https://supplier-outage.example/api/mailbox/'
        other = 'https://other-supplier.example/api/mailbox/'
        config = {'providers': [{'type': 'icloud_api', 'enable': True,
            'mailboxes': '\n'.join([
                f'one@icloud.com----{source}one',
                f'two@icloud.com----{source}two',
                f'three@icloud.com----{source}three',
                f'four@icloud.com----{other}four',
            ])}]}

        class Response:
            status_code = 200
            def __enter__(self): return self
            def __exit__(self, *_args): return False
            def iter_content(self, **_kwargs): return iter([b'{}'])

        class Session:
            def get(self, _url, **_kwargs): return Response()
            def close(self): pass

        provider = self.provider()
        provider.conf['request_timeout'] = 1
        provider.pickup_parser.mode = 'compatible'
        provider.session = SimpleNamespace(get=MagicMock(
            side_effect=mail.requests.ReadTimeout('fixture timeout')
        ))
        emails = ['one@icloud.com', 'two@icloud.com', 'three@icloud.com', 'four@icloud.com']
        with patch.object(mail, '_http_session', side_effect=lambda: Session()):
            mail._PICKUP_SOURCE_HEALTH.clear()
            mail._PICKUP_SOURCE_FAILURES.clear()
            try:
                self.assertEqual(
                    mail.available_emails_with_responsive_pickup(config, emails),
                    (emails, 0),
                )
                for number, email in enumerate(emails[:3], start=1):
                    with self.assertRaises(mail.ICloudApiError):
                        provider._request_pickup({
                            'address': email, 'api_key': f'{source}{number}',
                        })
                # A late successful read must not instantly reopen an outage.
                mail._record_pickup_source_result(f'{source}one', success=True)
                selected, blocked = mail.available_emails_with_responsive_pickup(config, emails)
                self.assertEqual(selected, ['four@icloud.com'])
                self.assertEqual(blocked, 3)
            finally:
                mail._PICKUP_SOURCE_HEALTH.clear()
                mail._PICKUP_SOURCE_FAILURES.clear()

    def test_http_200_with_upstream_failure_closes_pickup_source(self):
        from mail.pickup import PickupResponseParser

        source = 'https://supplier-outage.example/api/mailbox/'
        provider = self.provider()
        provider.conf['request_timeout'] = 30
        provider.pickup_parser = PickupResponseParser({})
        provider.session = SimpleNamespace(get=MagicMock(return_value=SimpleNamespace(
            status_code=200,
            json=lambda: {
                'delivery_status': 'waiting', 'wait_reason': 'upstream_retry',
                'upstream_error_code': 'UPSTREAM_UNREACHABLE', 'messages': [],
            },
        )))
        mail._PICKUP_SOURCE_HEALTH.clear()
        mail._PICKUP_SOURCE_FAILURES.clear()
        try:
            for index in range(3):
                result = provider._request_pickup({
                    'address': f'fixture{index}@icloud.com',
                    'api_key': f'{source}{index}',
                })
                self.assertEqual(result['messages'], [])
            source_key = mail._pickup_source(source + '0')
            self.assertFalse(mail._PICKUP_SOURCE_HEALTH[source_key][1])
            self.assertEqual(len(mail._PICKUP_SOURCE_FAILURES[source_key][1]), 3)
        finally:
            mail._PICKUP_SOURCE_HEALTH.clear()
            mail._PICKUP_SOURCE_FAILURES.clear()

    def test_interleaved_success_does_not_erase_distinct_pickup_failures(self):
        source = 'https://intermittent-supplier.example/api/mailbox/'
        emails = ['one@icloud.com', 'two@icloud.com', 'three@icloud.com']
        config = {'providers': [{'type': 'icloud_api', 'enable': True,
            'mailboxes': '\n'.join(
                f'{email}----{source}{index}'
                for index, email in enumerate(emails, start=1)
            )}]}
        mail._PICKUP_SOURCE_HEALTH.clear()
        mail._PICKUP_SOURCE_FAILURES.clear()
        try:
            for index in range(1, 4):
                mail._record_pickup_source_result(
                    f'{source}{index}', transient_error=True,
                )
                mail._record_pickup_source_result(
                    f'{source}{index}', success=True,
                )
            self.assertEqual(
                mail.available_emails_with_responsive_pickup(config, emails),
                ([], 3),
            )
        finally:
            mail._PICKUP_SOURCE_HEALTH.clear()
            mail._PICKUP_SOURCE_FAILURES.clear()

    def test_expired_pickup_link_does_not_count_as_a_healthy_source(self):
        class Response:
            def __init__(self, status): self.status_code = status
            def __enter__(self): return self
            def __exit__(self, *_args): return False
            def iter_content(self, **_kwargs): return iter([b'{}'])

        class Session:
            def get(self, url, **_kwargs):
                return Response(404 if 'expired.example' in url else 200)
            def close(self): pass

        config = {'providers': [{'type': 'icloud_api', 'enable': True,
            'mailboxes': '\n'.join([
                'old@icloud.com----https://expired.example/share/old/code',
                'good@icloud.com----https://up.example/share/good/code',
            ])}]}
        with patch.object(mail, '_http_session', side_effect=lambda: Session()):
            mail._PICKUP_SOURCE_HEALTH.clear()
            selected, blocked = mail.available_emails_with_responsive_pickup(
                config, ['old@icloud.com', 'good@icloud.com']
            )
        self.assertEqual(selected, ['good@icloud.com'])
        self.assertEqual(blocked, 1)

    def test_registration_stops_before_dispatch_if_every_pickup_source_is_down(self):
        with patch.object(mail, 'release_stale_in_use'), patch.object(
            mail, 'count_pool_capacity', return_value={
                'available': 2, 'emails': ['one@icloud.com', 'two@icloud.com']
            }
        ), patch.object(
            mail, 'available_emails_with_responsive_pickup', return_value=([], 2)
        ), patch.object(protocol, 'allocate_mailbox') as allocate:
            with self.assertRaisesRegex(RuntimeError, 'pickup_service_unavailable'):
                asyncio.run(protocol.run_protocol_register(
                    {'mail': {'providers': []}, 'registration': {}},
                    total=2, concurrency=2,
                ))
        allocate.assert_not_called()

    def test_code_without_recipient_waits_for_the_complete_message(self):
        provider=self.provider()
        provider.request_pickup=MagicMock(side_effect=[
            {'messages':[{'code':'111111','to':[ALIAS],'_recipient_scope_only':True}]},
            {'messages':[{'code':'222222','to':[ALIAS]}]},
        ])
        self.assertEqual(self.poll(provider),'222222')
        self.assertEqual(provider.request_pickup.call_count,2)

    def test_ambiguous_recipient_is_never_accepted_even_at_timeout(self):
        provider=self.provider()
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'_recipient_scope_only':True}]})
        with self.assertRaisesRegex(mail.PickupRecipientMetadataError,'recipient_metadata_required'):
            self.poll(provider)
        self.assertGreater(provider.request_pickup.call_count,1)

    def test_new_registration_accepts_stable_scope_code_only_inside_exclusive_transaction(self):
        provider=self.provider()
        received=datetime.now(timezone.utc)
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'received_at':received.isoformat(),'_recipient_scope_only':True}]})
        mailbox={'address':ALIAS,'api_key':'https://pickup.example.invalid/exclusive-fixture','_allow_serialized_scope_code':True}
        mailbox['_code_not_before']=received-timedelta(seconds=1)
        with mail.mailbox_code_transaction(mailbox):
            self.assertEqual(self.poll(provider,mailbox=mailbox),'111111')
        self.assertEqual(provider.request_pickup.call_count,2)

    def test_historical_scope_code_without_timestamp_never_qualifies_for_fallback(self):
        provider=self.provider()
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'_recipient_scope_only':True}]})
        mailbox={'address':ALIAS,'api_key':'https://pickup.example.invalid/no-timestamp-fixture','_allow_serialized_scope_code':True}
        mail.mark_mailbox_code_boundary(mailbox,grace_seconds=0)
        with mail.mailbox_code_transaction(mailbox):
            with self.assertRaisesRegex(mail.PickupRecipientMetadataError,'recipient_metadata_required'):
                self.poll(provider,mailbox=mailbox)
        self.assertGreater(provider.request_pickup.call_count,2)
        self.assertEqual(mailbox['_seen_otp_codes'],[])

    def test_scope_code_before_the_current_boundary_is_ignored(self):
        provider=self.provider()
        received=datetime.now(timezone.utc)-timedelta(minutes=1)
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'received_at':received.isoformat(),'_recipient_scope_only':True}]})
        mailbox={'address':ALIAS,'api_key':'https://pickup.example.invalid/old-timestamp-fixture','_allow_serialized_scope_code':True}
        mail.mark_mailbox_code_boundary(mailbox,grace_seconds=0)
        with mail.mailbox_code_transaction(mailbox):
            self.assertIsNone(self.poll(provider,mailbox=mailbox))
        self.assertGreater(provider.request_pickup.call_count,2)
        self.assertEqual(mailbox['_seen_otp_codes'],[])

    def test_second_otp_transaction_does_not_accept_the_previous_transactions_code(self):
        provider=self.provider()
        received=datetime.now(timezone.utc)-timedelta(seconds=10)
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'received_at':received.isoformat(),'_recipient_scope_only':True}]})
        mailbox={'address':ALIAS,'api_key':'https://pickup.example.invalid/second-transaction-fixture','_allow_serialized_scope_code':True,
                 '_code_not_before':received-timedelta(seconds=1)}
        with mail.mailbox_code_transaction(mailbox):
            self.assertEqual(self.poll(provider,mailbox=mailbox),'111111')
            self.assertEqual(mailbox['_seen_otp_codes'],['111111'])
            mail.mark_mailbox_code_boundary(mailbox,grace_seconds=0,reset_seen_codes=True)
            self.assertEqual(mailbox['_seen_otp_codes'],[])
            self.assertIsNone(self.poll(provider,mailbox=mailbox))
        self.assertEqual(mailbox['_seen_otp_codes'],[])

    def test_opt_in_flag_without_exclusive_transaction_remains_strict(self):
        provider=self.provider()
        received=datetime.now(timezone.utc)
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'received_at':received.isoformat(),'_recipient_scope_only':True}]})
        mailbox={'address':ALIAS,'api_key':'https://pickup.example.invalid/no-lease','_allow_serialized_scope_code':True}
        mailbox['_code_not_before']=received-timedelta(seconds=1)
        with self.assertRaisesRegex(mail.PickupRecipientMetadataError,'recipient_metadata_required'):
            self.poll(provider,mailbox=mailbox)

    def test_timestamp_without_a_marked_transaction_boundary_remains_strict(self):
        provider=self.provider()
        received=datetime.now(timezone.utc)
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'received_at':received.isoformat(),'_recipient_scope_only':True}]})
        mailbox={'address':ALIAS,'api_key':'https://pickup.example.invalid/no-boundary','_allow_serialized_scope_code':True}
        with mail.mailbox_code_transaction(mailbox):
            with self.assertRaisesRegex(mail.PickupRecipientMetadataError,'recipient_metadata_required'):
                self.poll(provider,mailbox=mailbox)

    def test_other_addresses_codes_are_ignored_while_waiting(self):
        provider=self.provider()
        provider.request_pickup=MagicMock(side_effect=[
            {'messages':[{'code':'111111','to':['other@icloud.com']}]},
            {'messages':[{'code':'222222','to':[ALIAS]}]},
        ])
        self.assertEqual(self.poll(provider),'222222')

    def test_pause_or_cancel_exits_without_using_an_ambiguous_code(self):
        provider=self.provider()
        provider.request_pickup=MagicMock(return_value={'messages':[{'code':'111111','to':[ALIAS],'_recipient_scope_only':True}]})
        self.assertIsNone(self.poll(provider,stop=lambda now:now>=0.2))


class RegistrationOutcomeTests(unittest.TestCase):
    def setUp(self):
        self.directory=tempfile.TemporaryDirectory();self.addCleanup(self.directory.cleanup)
        self.path=Path(self.directory.name)
        self.job=app.JobState()
        self.job.started_at='fixture-batch'
        self.job.total=2
        for patcher in [patch.object(app,'JOB',self.job),patch.object(app,'DATA_DIR',self.path)]:
            patcher.start();self.addCleanup(patcher.stop)

    def pending(self):
        app.build_task_event()(1,'failed',email=ALIAS,error='post_registration_security_pending: fixture transient metadata')

    def test_handoff_is_pending_and_does_not_increment_failed_count(self):
        self.pending()
        snapshot=self.job.snapshot()
        self.assertEqual(snapshot['pending'],1)
        self.assertEqual(snapshot['failed'],0)
        self.assertEqual(snapshot['done'],0)
        self.assertEqual(self.job.tasks[1]['finished_at'],'')

    def test_identity_blocked_task_is_marked_deleted_without_reopening_it(self):
        app.build_task_event()(
            1, 'failed', email=ALIAS,
            error='registration_identity_verification_required: fixture',
            step='官方要求身份验证，立即删除邮箱与未完成账号',
        )
        app._mark_identity_verification_deleted_task(ALIAS)
        self.assertEqual(self.job.tasks[1]['status'], 'failed')
        self.assertIn('已永久删除', self.job.tasks[1]['step'])
        self.assertEqual(self.job.snapshot()['failed'], 1)
        self.assertNotIn(1, self.job.active_task_indices)

    def test_job_snapshot_estimates_successful_registrations_per_hour(self):
        job = app.JobState()
        job.started_at = "2026-11-20T00:00:00Z"
        job.finished_at = "2026-11-20T00:30:00Z"
        job.success = 25
        self.assertEqual(job.snapshot()["estimated_per_hour"], 50)

        job.success = 0
        self.assertIsNone(job.snapshot()["estimated_per_hour"])
        job.success = 25
        job.params = {"operation": "recovery"}
        self.assertIsNone(job.snapshot()["estimated_per_hour"])

    def test_task_and_public_account_keep_only_safe_network_exit_fields(self):
        exit_info={'ok':True,'ip':'203.0.113.17','country':'PH','country_name':'菲律宾','private':'must-not-leak'}
        app.build_task_event()(1,'running',network_exit=exit_info)
        self.assertEqual(self.job.tasks[1]['network_exit']['ip'],'203.0.113.17')
        self.assertNotIn('private',self.job.tasks[1]['network_exit'])
        public=account_store.account_public_view({'email':ALIAS,'network_exit':exit_info})
        self.assertEqual(public['network_exit'],{'ok':True,'ip':'203.0.113.17','country':'PH','country_name':'菲律宾'})
        self.assertEqual(account_store.account_public_view({'email':ALIAS,'network_exit':{'ok':True,'ip':'not-an-ip'}})['network_exit'],{})

    def test_automatic_success_updates_the_original_batch_and_clears_the_error(self):
        self.pending()
        app.build_task_event()(2,'failed',email='other@icloud.com',error='existing_account_mfa_credentials_missing')
        records=[{'email':ALIAS,'registration_state':'complete','has_access_token':True,'has_password':True,'has_totp':True}]
        engine={'ACCOUNTS_FILE':self.path/'fixture.json','load_account_public_views':lambda *args:records}
        app.reconcile_task_outcomes(engine)
        self.assertEqual(self.job.snapshot()['success'],1)
        self.assertEqual(self.job.snapshot()['failed'],1)
        self.assertEqual(self.job.snapshot()['pending'],0)
        self.assertEqual(self.job.tasks[1]['error'],'')
        self.assertEqual(self.job.tasks[1]['status'],'success')

    def test_a_session_without_confirmed_security_fields_stays_pending(self):
        self.pending()
        engine={'ACCOUNTS_FILE':self.path/'fixture.json','load_account_public_views':lambda *args:[{'email':ALIAS,'registration_state':'security_pending','has_access_token':True}]}
        app.reconcile_task_outcomes(engine)
        self.assertEqual(self.job.snapshot()['success'],0)
        self.assertEqual(self.job.snapshot()['pending'],1)

    def test_recycled_account_repairs_a_stale_pending_card_after_restart(self):
        self.pending()
        engine={
            'ACCOUNTS_FILE':self.path/'fixture.json',
            'load_account_public_views':lambda *args:[{
                'email':ALIAS,
                'registration_state':'security_pending',
                'registration_identity_required':True,
                'recovery_disposition':'recycled',
                'recovery_error':'registration_identity_verification_required',
            }],
        }
        app.reconcile_task_outcomes(engine)
        self.assertEqual(self.job.snapshot()['pending'],0)
        self.assertEqual(self.job.snapshot()['failed'],1)
        self.assertEqual(self.job.tasks[1]['status'],'failed')
        self.assertIn('官方身份验证未通过',self.job.tasks[1]['step'])

    def test_background_recycle_persists_the_corrected_terminal_card(self):
        self.pending()
        with patch.object(app,'save_last_job') as save:
            app.sync_foreground_recovery_outcome(ALIAS,'recycled')
        self.assertEqual(self.job.snapshot()['pending'],0)
        self.assertEqual(self.job.snapshot()['failed'],1)
        save.assert_called_once_with()

    def test_saved_session_repairs_legacy_false_negative_validation_card(self):
        app.build_task_event()(
            1,
            'failed',
            email=ALIAS,
            error='protocol_registration_incomplete: 缺少 账号密码, TOTP 密钥',
        )
        engine={
            'ACCOUNTS_FILE':self.path/'fixture.json',
            'load_account_public_views':lambda *args:[{
                'email':ALIAS,
                'registration_state':'security_pending',
                'has_access_token':True,
            }],
        }
        app.reconcile_task_outcomes(engine)
        self.assertEqual(self.job.snapshot()['failed'],0)
        self.assertEqual(self.job.snapshot()['pending'],1)
        self.assertEqual(self.job.tasks[1]['error'],'')

    def test_last_finished_batch_survives_a_service_restart(self):
        self.pending()
        app.save_last_job()
        self.job.tasks={};self.job.started_at=None
        app.restore_last_job()
        self.assertEqual(self.job.started_at,'fixture-batch')
        self.assertEqual(self.job.tasks[1]['status'],'pending')
        self.assertEqual(self.job.snapshot()['pending'],1)

    def test_a_valid_token_for_another_email_is_rejected(self):
        payload={'client_id':protocol.chatgpt_oauth_client_id,'email':'other@icloud.com','https://api.openai.com/auth':{'chatgpt_account_id':'fixture-id'}}
        token='e30.'+base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip('=')+'.fixture'
        with self.assertRaisesRegex(RuntimeError,'邮箱与目标邮箱不一致'):
            protocol._validate_protocol_account_result({'email':ALIAS,'access_token':token,'session_token':'fixture-session','account_id':'fixture-id'},require_security_fields=False)

    def test_available_filter_excludes_quarantined_disabled_and_blocked_slots(self):
        rows=[{'email':'ok@icloud.com','state':'available','enabled':True},
              {'email':'quarantine@icloud.com','state':'available','pickup_quarantined':True},
              {'email':'disabled@icloud.com','state':'available','enabled':False},
              {'email':'blocked@icloud.com','state':'used','registration_blocked':True}]
        with patch.object(app,'_icloud_mailbox_rows',return_value=rows):
            available=json.loads(app.api_icloud_mailbox_list(state='available',page=1,page_size=10).body)
            blocked=json.loads(app.api_icloud_mailbox_list(state='verification_required',page=1,page_size=10).body)
        self.assertEqual([row['email'] for row in available['items']],['ok@icloud.com'])
        self.assertEqual([row['email'] for row in blocked['items']],['blocked@icloud.com'])


if __name__=='__main__':unittest.main()
