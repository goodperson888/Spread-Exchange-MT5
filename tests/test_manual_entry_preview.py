import copy
import unittest
from manual_entry_preview import preview
from trading_config import pair_key
from test_trading_engine import config,quote
from test_pair_combinations import native_config


class ManualPreviewTests(unittest.TestCase):
    def setUp(self):
        self.c=config();self.c['pair']=dict(type='exchange_mt5',exchange='lighter')
        self.c['costs'].update(usdt_usd=1,binance_taker_percent=0,mt5_commission_per_lot_side=0)
        self.c['strategy'].update(max_slippage_usd=.5,liquidity_max_usage_percent=80,
            take_contraction_usd=1,entry_spread_usd=100,entry_lower_usd=-100,require_net_profit=False)
        self.p=dict(lots=.01,qty=1,contract=100)
        self.q=quote(self.c,bid=100,ask=100.1,mt_bid=119.9,mt_ask=120)
        self.now=self.q['time_ms']
        self.book=dict(received_ms=self.now,bids=[(100,.5),(99.8,2)],asks=[(100.1,.5),(100.3,2)])

    def result(self,**kwargs):return preview(self.c,self.p,self.q,self.book,self.now,available=True,**kwargs)

    def test_live_preview_shares_one_book_and_skips_contended_or_unrelated_updates(self):
        from threading import Lock
        from types import SimpleNamespace
        from unittest.mock import Mock
        from server import TradingRuntime
        key=pair_key(self.c)
        group=dict(id='g',key=key,status='open',parameters=self.c['strategy'],costs=self.c['costs'],
                   valuation=dict(remaining=dict(binance=1,mt5=1)))
        self.book['received_ms']-=100
        provider=Mock(return_value=self.book)
        engine=SimpleNamespace(state={},active=lambda:[group,dict(group,id='other',key='unrelated')],
            depth_provider=provider,entry_confirmations=Mock())
        rt=SimpleNamespace(lock=Lock(),connected=True,config=self.c,plan=self.p,pool=None,engine=engine,reconciled=True)
        with rt.lock:self.assertIsNone(TradingRuntime.live_detail(rt,self.q))
        self.assertIsNone(TradingRuntime.live_detail(rt,dict(self.q,key='other')))
        result=TradingRuntime.live_detail(rt,self.q)
        self.assertEqual(list(result['closes']),['g']);provider.assert_called_once_with()
        self.assertAlmostEqual(result['closes']['g']['impact_usd'],.1)
        self.assertEqual(result['preview']['valid_until_ms'],self.book['received_ms']+self.c['strategy']['max_quote_age_ms'])
        rt.reconciled=False
        result=TradingRuntime.live_detail(rt,self.q)
        self.assertFalse(result['preview']['quote_valid']);self.assertFalse(result['closes']);provider.assert_called_once_with()

    def test_signed_negative_spreads_sweep_correct_sides_and_show_reserved_capacity(self):
        old=copy.deepcopy((self.q,self.book));r=self.result();a,b=r['rows']
        self.assertAlmostEqual(a['quote_spread'],-20)
        self.assertAlmostEqual(a['estimated_spread'],-20.1)
        self.assertAlmostEqual(b['quote_spread'],-19.8)
        self.assertAlmostEqual(b['estimated_spread'],-19.7)
        self.assertAlmostEqual(a['allowed_qty'],2);self.assertEqual(a['required_qty'],1)
        self.assertEqual(a['depth']['levels'],2);self.assertEqual(a['state'],'ready')
        self.assertLess(a['worst_spread'],a['estimated_spread']);self.assertGreater(b['worst_spread'],b['estimated_spread'])
        self.assertEqual((self.q,self.book),old)

    def test_instant_round_trip_sweeps_both_sides_once_and_requires_matching_book(self):
        self.c['costs'].update(mt5_commission_per_lot_side=4,mt5_rebate_percent=25)
        for row in self.result()['rows']:
            r=row['round_trip']
            self.assertAlmostEqual(r['top'],.2);self.assertAlmostEqual(r['impact'],.2)
            self.assertAlmostEqual(r['fees'],.08);self.assertAlmostEqual(r['rebate'],.02)
            self.assertAlmostEqual(r['loss'],.46)
        self.book['asks']=[(100.2,2)]
        self.assertTrue(all('round_trip' not in row for row in self.result()['rows']))
        self.book['asks']=[(100.1,.1)]
        self.assertTrue(all('round_trip' not in row for row in self.result()['rows']))

    def test_depth_failure_has_no_invented_average_or_capacity(self):
        self.book['bids']=[(100,.1)]
        a=self.result()['rows'][0]
        self.assertEqual(a['state'],'blocked');self.assertEqual(a['depth']['code'],'LIQUIDITY_DEPTH')
        self.assertAlmostEqual(a['allowed_qty'],.08);self.assertNotIn('estimated_spread',a)

    def test_no_quote_estimates_when_stale_misaligned_or_disconnected(self):
        for available,skew in ((False,0),(True,4000),(True,2100)):
            q=copy.deepcopy(self.q);q['binance']['time_ms']-=skew
            r=preview(self.c,self.p,q,self.book,self.now,available=available)
            self.assertFalse(r['quote_valid']);self.assertTrue(all(x['state']=='unavailable' for x in r['rows']))
            self.assertTrue(all('quote_spread' not in x for x in r['rows']))

    def test_native_and_other_exchange_do_not_claim_available_depth(self):
        for c in (native_config(),config()):
            q=quote(c);r=preview(c,self.p,q,None,q['time_ms'],available=True)
            self.assertTrue(r['quote_valid']);self.assertEqual(r['rows'][0]['state'],'quote_only')
            self.assertNotIn('depth',r['rows'][0]);self.assertNotIn('allowed_qty',r['rows'][0])

    def test_late_confirmation_warning_is_scoped_to_same_pair_and_recent_order(self):
        key=pair_key(self.c)
        groups=[dict(id='g',key=key,opened_ms=self.now-10000),dict(id='other',key='another',opened_ms=self.now-100)]
        orders=[dict(group='g',leg='binance',action='open',dispatch_ms=self.now-9000,
            result=dict(status='done',qty=1,reconcile_time_ms=self.now-3000)),
            dict(group='other',leg='binance',action='open',dispatch_ms=self.now-100,
            result=dict(status='done',qty=1,response_received_ms=self.now))]
        r=self.result(groups=groups,orders=orders)
        self.assertTrue(r['window_risk']);self.assertEqual(r['last_confirmation_ms'],6000)
        self.assertEqual(self.c['strategy']['max_unhedged_ms'],1500)

    def test_completion_total_window_warning_and_actual_parallel_route(self):
        self.c['strategy'].update(entry_completion_enabled=True,entry_recovery_ms=5000,entry_completion_slippage_usd=.5)
        groups=[dict(id='g',key=pair_key(self.c),opened_ms=self.now-10000)]
        orders=[dict(group='g',leg='binance',action='open',dispatch_ms=self.now-9000,
            result=dict(status='done',qty=1,reconcile_time_ms=self.now-3000))]
        r=self.result(groups=groups,orders=orders)
        self.assertEqual(r['entry_total_window_ms'],6500);self.assertEqual(r['dispatch'],'serial')
        self.assertFalse(r['window_risk']);self.assertTrue(r['entry_completion_enabled'])
        self.c['execution']['entry_dispatch']='parallel'
        r=self.result(groups=groups,orders=orders)
        self.assertTrue(r['window_risk']);self.assertEqual(r['entry_total_window_ms'],1500)
        self.assertFalse(r['entry_completion_enabled']);self.assertEqual(r['dispatch'],'parallel')
