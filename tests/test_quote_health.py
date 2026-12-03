import copy
import json
import unittest
from unittest.mock import patch

from quote_health import InvalidQuoteObservations, annotate_invalid, invalid_evidence
from trading_engine import valid_group_quote


class QuoteHealthTests(unittest.TestCase):
    now=100000
    limits=dict(max_quote_age_ms=3000,max_clock_skew_ms=2000)

    def quote(self,a=100000,b=100000):
        return dict(key='private-account|server|symbol',valid=False,
            binance=dict(bid=100,ask=100.1,observed_ms=a,time_ms=a),
            mt5=dict(bid=99,ask=99.1,observed_ms=b,time_ms=b))

    def evidence(self,q=None,at=None,limits=None):
        q=self.quote() if q is None else q
        return invalid_evidence(q,q.get('key'),limits or self.limits,self.now if at is None else at)

    def test_age_and_local_skew_match_existing_trade_boundaries(self):
        for a,b,issues in [(97000,97000,()),(96999,100000,('A_STALE','LOCAL_SKEW')),
            (100000,96999,('B_STALE','LOCAL_SKEW')),(98000,100000,()),
            (97999,100000,('LOCAL_SKEW',)),(101000,101000,()),
            (101001,100000,('A_FUTURE',)),(100000,101001,('B_FUTURE',))]:
            with self.subTest(a=a,b=b):
                q=self.quote(a,b);e=self.evidence(q)
                self.assertEqual(valid_group_quote(q,q['key'],self.limits,self.now),not issues)
                self.assertEqual(e['issues'],issues or ('UNKNOWN',))
                self.assertEqual(e['a_age_ms'],self.now-a)
                self.assertEqual(e['b_age_ms'],self.now-b)

    def test_fresh_local_times_ignore_two_hour_raw_server_offset(self):
        q=self.quote();q['mt5']['time_ms']+=7200000;q['mt5']['source_time_ms']=q['mt5']['time_ms']
        self.assertTrue(valid_group_quote(q,q['key'],self.limits,self.now))
        self.assertEqual(self.evidence(q)['local_skew_ms'],0)
        self.assertNotIn('B_FUTURE',self.evidence(q)['issues'])

    def test_absent_prices_times_and_wrong_pair_have_specific_causes(self):
        q=self.quote();q['binance']={};q['mt5'].update(bid=101,ask=100)
        e=invalid_evidence(q,'other',self.limits,self.now)
        self.assertEqual(e['issues'],('KEY_MISMATCH','A_INVALID_PRICES','A_MISSING_TIME','B_INVALID_PRICES'))
        self.assertNotIn('local_skew_ms',e)
        self.assertIn('MISSING_QUOTE',invalid_evidence(None,'other',self.limits,self.now)['issues'])

    def test_quote_evidence_is_finite_and_never_copies_private_fields(self):
        q=self.quote(96000,99000);q.update(api_key='SECRET',error='SECRET',
            binance_transport='WebSocket 盘口',mt5_transport='EA Socket 推送')
        q['binance'].update(bid=float('nan'),account='SECRET',token='SECRET')
        q['mt5'].update(ask=float('inf'),server='SECRET')
        e=self.evidence(q)
        self.assertNotIn('a_bid',e);self.assertNotIn('b_ask',e)
        self.assertEqual(e['a_transport'],'ws_push');self.assertEqual(e['b_transport'],'ea_push')
        observations=InvalidQuoteObservations();observations.observe(q['key'],e)
        rendered=json.dumps(observations.snapshot(),allow_nan=False)
        self.assertNotIn('SECRET',rendered);self.assertNotIn('private-account',rendered)
        self.assertNotIn('server',rendered);self.assertNotIn(q['key'],rendered)

    def test_valid_quote_does_no_diagnostic_work_or_mutation(self):
        for valid in (True,None):
            q=self.quote();q['valid']=valid;before=copy.deepcopy(q)
            with patch('quote_health.invalid_evidence') as build,patch('quote_health.PROCESS_QUOTE_HEALTH') as observations:
                annotate_invalid(q,q['key'],self.limits,self.now)
                build.assert_not_called();observations.observe.assert_not_called()
            self.assertEqual(q,before)

    def test_invalid_annotation_preserves_prices_validity_and_uses_supplied_time(self):
        q=self.quote(96000,100000);before=copy.deepcopy(q)
        with patch('quote_health.PROCESS_QUOTE_HEALTH') as observations:
            annotate_invalid(q,q['key'],self.limits,self.now)
            observations.observe.assert_called_once_with(q['key'],q['quote_health'])
        evidence=q.pop('quote_health');self.assertEqual(q,before)
        self.assertEqual(evidence['checked_ms'],self.now)
        self.assertEqual(evidence['issues'],('A_STALE','LOCAL_SKEW'))

    def test_episode_grouping_splits_at_30_seconds_and_on_changed_cause_or_limits(self):
        observations=InvalidQuoteObservations();e=self.evidence(self.quote(96000,100000))
        observations.observe('first',e)
        observations.observe('first',dict(e,checked_ms=self.now+29999,a_age_ms=5000))
        first=observations.snapshot()['episodes'][0]
        self.assertEqual(first['samples'],2);self.assertEqual(first['first']['a_age_ms'],4000)
        self.assertEqual(first['latest']['a_age_ms'],5000)
        for changed in [dict(e,checked_ms=self.now+30000),
            dict(e,checked_ms=self.now+30001,issues=('B_STALE',)),
            dict(e,checked_ms=self.now+30002,issues=('B_STALE',),max_quote_age_ms=4000),
            dict(e,checked_ms=self.now+30003,issues=('B_STALE',),max_quote_age_ms=4000,a_transport='rest_poll')]:
            observations.observe('first',changed)
        result=observations.snapshot()
        self.assertEqual(result['total_samples'],6);self.assertEqual(result['total_episodes'],5)
        self.assertTrue(all(x['pair']=='P1' for x in result['episodes']))
        # A caller cannot mutate the stored scalar evidence after collection or export.
        e['a_age_ms']=999;first['first']['a_age_ms']=888
        self.assertEqual(observations.snapshot()['episodes'][0]['first']['a_age_ms'],4000)

    def test_capacity_pair_isolation_and_reset(self):
        observations=InvalidQuoteObservations();observations.reset('live')
        e=self.evidence(self.quote(96000,100000))
        for i in range(300):observations.observe('private-'+str(i),dict(e,checked_ms=self.now+i))
        result=observations.snapshot()
        self.assertEqual(len(result['episodes']),256);self.assertEqual(len(observations.latest),256)
        self.assertEqual(result['total_samples'],300);self.assertEqual(result['total_episodes'],300)
        self.assertEqual(result['episodes'][0]['first_ms'],self.now+44)
        self.assertEqual(result['episodes'][-1]['pair'],'P256')
        observations.observe('private-299',dict(e,checked_ms=self.now+301))
        self.assertEqual(observations.snapshot()['episodes'][-1]['samples'],2)
        self.assertNotIn('private-',json.dumps(result))
        observations.reset('paper');result=observations.snapshot()
        self.assertEqual(result['mode'],'paper');self.assertEqual(result['episodes'],[])
        self.assertEqual(result['total_samples'],0);self.assertEqual(result['total_episodes'],0)

    def test_recovery_closes_gap_and_preserves_nested_evidence_without_cross_gap_merging(self):
        observations=InvalidQuoteObservations();e=self.evidence(self.quote(96000,100000))
        e['exchange_stream']=dict(state='streaming',since_last_book_ms=4000,book_messages=12)
        observations.observe('first',e)
        recovery=dict(checked_ms=self.now+500,a_transport='rest_poll',exchange_stream=dict(book_messages=12))
        observations.recover('first',recovery)
        e['exchange_stream']['book_messages']=999;recovery['exchange_stream']['book_messages']=999
        result=observations.snapshot();first=result['episodes'][0]
        self.assertEqual(first['first']['exchange_stream']['book_messages'],12)
        self.assertEqual(first['recovered_ms'],self.now+500)
        self.assertEqual(first['recovery']['exchange_stream']['book_messages'],12)
        first['latest']['exchange_stream']['book_messages']=888
        self.assertEqual(observations.snapshot()['episodes'][0]['latest']['exchange_stream']['book_messages'],12)
        observations.observe('first',dict(e,checked_ms=self.now+1000))
        self.assertEqual(observations.snapshot()['total_episodes'],2)
        self.assertNotIn('recovered_ms',observations.snapshot()['episodes'][1])


if __name__=='__main__':unittest.main()
