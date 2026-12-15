import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import index_hedge
import entry_economics
import pair_profiles
from execution_diagnostics import build_report
from native_pair import NativePairPump
from pair_instruments import equal_lot_plan
from trading_brokers import PaperBroker
from trading_config import validate, pair_key
from trading_engine import Engine, stamp
from trading_store import Store
from test_pair_combinations import native_config, specs
from test_trading_engine import quote


class IndexTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        self.store=Store(Path(tmp.name)/'index.db');self.addCleanup(self.store.close)
        self.c=c=native_config()
        c['symbol']=c['pair']['short_symbol']='US30.cash'
        c['mt5']['symbol']='US500m'
        self.s=c['strategy']
        self.s.update(index_enabled=True,index_factor=7,mt5_lots=.01,entry_completion_enabled=True,
                      direction_mode='auto',entry_lower_usd=-5,take_contraction_usd=100)
        validate(c)
        self.spec=specs()
        self.spec['mt5']['contract_size_oz']=100
        self.p=equal_lot_plan(c,self.spec)
        self.e=Engine(self.store,PaperBroker());self.e.start(c)
        self.monitor=index_hedge.Monitor()

    def tick(self,a=710,b=100):
        q=quote(self.c,a,a+.1,b-.1,b)
        q.update(entry=a-7*b,exit=a+.1-7*(b-.1))
        q['index_stats']=self.monitor.observe(self.c,q)
        self.e.tick(self.c,self.p,q)
        return q

    def test_exact_ratio_and_keys(self):
        self.assertEqual(self.p['leg_lots'],{'binance':.01,'mt5':.07})
        self.assertEqual(equal_lot_plan(self.c,specs())['leg_lots']['mt5'],.7)
        key=pair_key(self.c);self.s['index_factor']=6.5
        self.assertNotEqual(pair_key(self.c),key)
        with self.assertRaisesRegex(ValueError,'步长'):equal_lot_plan(self.c,self.spec)

    def test_no_inheritance_or_false_positive(self):
        for name in ('XAUUSD','EURUSD','US300','PAXGUSDT'):self.assertIsNone(index_hedge.family(name))
        for name in ('x.US30m','SPX500','DJ30','Nas100-ECN'):self.assertTrue(index_hedge.family(name))
        gold=pair_profiles.activate(self.c,pair_profiles.capture(native_config()))
        self.assertNotIn('index_enabled',gold['strategy'])
        gold['strategy']['index_enabled']=True
        with self.assertRaisesRegex(ValueError,'指数'):validate(gold)

    def test_pump_and_fee_preview(self):
        terminal=Mock();now=stamp()
        terminal.call.return_value={'US30.cash':dict(bid=710,ask=710.1,time_ms=now),'US500m':dict(bid=99.9,ask=100,time_ms=now)}
        runtime=SimpleNamespace(config=self.c,push_bridge=None,mt5_freshness=Mock())
        runtime.mt5_freshness.observe.side_effect=lambda x,*args,**kw:x
        pump=NativePairPump(runtime,terminal);self.addCleanup(pump.close)
        q=pump.refresh(publish=False)
        self.assertAlmostEqual(q['entry'],10);self.assertAlmostEqual(q['exit'],10.8)
        self.assertAlmostEqual(q['index_stats']['mid'],10.4)
        cost=entry_economics.estimate(self.c,self.p,q,fresh=True)
        self.assertEqual(cost['usd_per_spread'],1)
        self.assertAlmostEqual(cost['rows'][0]['immediate_round_trip_loss'],1.53)

    def test_open_close_both_legs_and_diagnostics(self):
        self.s['take_contraction_usd']=2
        self.tick();g=self.e.active()[0]
        self.assertEqual(g['status'],'open');self.assertAlmostEqual(g['entry'],10)
        self.tick(705);self.assertEqual(g['status'],'closed')
        self.assertAlmostEqual(g['valuation']['gross'],4.2)
        self.assertAlmostEqual(g['valuation']['net'],3.47,places=4)
        self.assertEqual([o['requested'] for o in self.e.state['orders']],[.01,.07,.07,.01])
        self.assertTrue(all(o['slippage_mode']=='normal' for o in self.e.state['orders']))
        row=build_report(self.e.state,[])['groups'][0]
        self.assertAlmostEqual(row['index_open']['friction'],.8)
        self.assertEqual(row['index_close']['position'],0)

    def test_reverse_b_first(self):
        self.c['execution']['entry_leg']='mt5'
        self.tick(690);g=self.e.active()[0]
        self.assertEqual(g['direction'],'reverse');self.assertEqual(g['status'],'open')
        self.assertAlmostEqual(g['entry'],9.2)
        self.e.request_close();self.tick(695)
        self.assertAlmostEqual(g['valuation']['gross'],4.2)
        self.assertAlmostEqual(g['index_close']['mid'],-4.6)
        self.assertEqual([o['requested'] for o in self.e.state['orders']],[.07,.01,.07,.01])

    def test_partial_b_close_retries_only_remainder(self):
        self.tick();self.e.request_close();original=self.e.broker.submit
        def partial(o):
            r=original(o)
            if o['leg']=='mt5':r['qty']=.05
            return r
        self.e.broker.submit=partial;self.tick()
        self.e.broker.submit=original;self.tick()
        self.assertFalse(self.e.active())
        self.assertEqual(len(self.e.state['orders']),5)
        self.assertAlmostEqual(self.e.state['orders'][-1]['requested'],.02)

    def test_trailing_peak_survives_restart(self):
        self.s.update(index_trail_start=3,index_trail_gap=1)
        self.tick();self.tick(704)
        self.e=Engine(self.store,PaperBroker());self.e.state['recovery']=False
        self.tick(706)
        g=self.e.state['groups'][0]
        self.assertEqual(g['status'],'closed');self.assertEqual(g['reason'],'指数组合移动止盈')
        self.assertAlmostEqual(g['index_risk']['floor'],3.47,places=4)

    def test_daily_stop_persists_and_blocks_manual_in_full_manual_mode(self):
        self.s.update(index_daily_limit=2,index_daily_action='close')
        self.tick();self.s['control_mode']='manual';q=self.tick(712)
        self.assertFalse(self.e.active());self.assertFalse(self.e.state['enabled'])
        self.e=Engine(self.store,PaperBroker());self.e.state['last_open_ms']=0
        receipt=self.e.manual_open(self.c,self.p,q,'forward','0123456789abcdef',stamp())
        self.assertEqual(receipt['state'],'blocked');self.assertIn('亏损',receipt['message'])
        self.assertFalse(index_hedge.risk(self.e,self.c,pair_key(self.c),stamp()+86400000)['stopped'])

    def test_calendar_and_motion(self):
        self.s.update(index_zone='America/New_York',index_start='23:00',index_end='02:00')
        def at(month):return datetime(2026,month,12,6,30,tzinfo=timezone.utc).timestamp()*1000
        self.assertTrue(index_hedge.in_session(self.s,index_hedge.local(self.s,at(1))))
        self.assertFalse(index_hedge.in_session(self.s,index_hedge.local(self.s,at(7))))
        q=quote(self.c);q.update(time_ms=at(1),entry=0,exit=1)
        self.assertIsNone(self.monitor.observe(self.c,q)['position'])
        q.update(time_ms=at(1)+300000,entry=2,exit=3)
        q['binance']['time_ms']+=300000
        stats=self.monitor.observe(self.c,q)
        self.assertEqual(stats['momentum_5'],2);self.assertEqual(stats['position'],100)
        self.assertNotIn('strength_15',stats)
