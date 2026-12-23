import json
import math
import tempfile
import unittest
from pathlib import Path

from test_trading_engine import config,quote,Engine,PaperBroker,Store,validate,pair_key
import spread_study as study
from trading_engine import stamp


class StudyTests(unittest.TestCase):
    def test_scenario_distinguishes_usdt_from_index_and_futures_from_spot(self):
        def pick(a,b,**extra):return study.recommend(dict(type='mt5_mt5',short_symbol=a,long_symbol=b,**extra))
        self.assertEqual(study.recommend({'short_symbol':'XAUUSDT'}),'exchange')
        self.assertEqual(pick('US30.cash','US500.i'),'index')
        self.assertEqual(pick('XAUUSD.s','GCZ26'),'basis')
        self.assertEqual(pick('GC','XAUUSD'),'basis')
        self.assertEqual(pick('XAUUSD','GOLD.s',endpoints={'mt5':{}}),'venues')
        self.assertEqual(pick('EURUSD','GBPUSD'),'general')

    def test_causal_negative_boundaries_exclude_current_quote_and_require_coverage(self):
        rule=dict(study.defaults('general'),minutes=30)
        data={i:(-30+i/10,-29+i/10) for i in range(31)}
        data[30]=(99,100)
        model=study.fit(data,30,rule)
        self.assertAlmostEqual(model['forward']['bound'],-27.245)
        self.assertAlmostEqual(model['reverse']['bound'],-28.855)
        self.assertFalse(study.fit(data,24,rule)['ready'])
        self.assertFalse(study.fit(data,34,rule)['ready'])
        for method in ('quantile','touch','trend','ema','z'):
            samples={i:(math.sin(i/2),1+math.sin(i/2)) for i in range(100)}
            model=study.fit(samples,100,dict(rule,method=method,upper=80,lower=20))
            self.assertTrue(model['ready'],method)
            self.assertAlmostEqual(model['reverse']['center']-model['forward']['center'],1)

    def test_reference_uses_completed_bars_and_stops_before_local_tail(self):
        minute=study.MINUTE
        bars=[dict(time_ms=i*minute,spread=-i) for i in range(0,81,5)]
        spec=dict(id='test',rule=dict(study.defaults('general'),minutes=60))
        preview=study.close_reference(bars,5*minute,82*minute,spec)
        self.assertEqual((preview['count'],preview['start'],preview['end']),(12,20*minute,80*minute))
        self.assertAlmostEqual(preview['center'],-47.5)
        tail=study.close_reference(bars[:-3],5*minute,82*minute,spec)
        self.assertEqual(tail['end'],70*minute)
        self.assertNotIn('high',study.close_reference(bars[:9],5*minute,82*minute,spec))
        spec['rule']['method']='touch'
        self.assertIn('fallback',study.close_reference(bars,5*minute,82*minute,spec))
        for i,b in enumerate(bars):b['spread']=i%2
        self.assertNotIn('fallback',study.close_reference(bars,5*minute,82*minute,spec))

    def test_touch_is_an_independent_crossing_not_time_spent_at_level(self):
        prices=[0,10,10,10,10,0,10,0,10];times=[0,1,2,3,4,5,6,7,9]
        row=study.band(times,prices,10,dict(study.defaults('venues'),upper=95),True)
        self.assertEqual(row['touches'],2)

    def test_opposite_book_must_reach_frozen_target_and_gaps_are_censored(self):
        model=dict(forward=dict(bound=-18),reverse=dict(center=-19))
        rows={i:model for i in range(30)}
        prices={0:(-20,-19),1:(-18,-17),2:(-19.5,-18.5),3:(-20,-19),4:(-20,-19),5:(-17,-16),7:(-20,-19)}
        result=study.replay(prices,rows,15,study.defaults('general'),'forward')
        self.assertEqual((result['touches'],result['hits'],result['gaps']),(2,1,1))
        self.assertEqual(result['median_minutes'],2)
        self.assertEqual(result['mean'],1)
        self.assertEqual(result['worst'],-1)

    def test_both_sides_wait_for_retreat_and_reset_inside_the_channel(self):
        for sign in (1,-1):
            peak=None;flags=[]
            for value in (5,5.4,5.3,5.2,4.9,5.1):
                flag,peak=study.trigger(peak,sign*value,sign*5,sign,.2);flags.append(flag)
            self.assertEqual(flags,[False,False,False,True,False,False])

    def test_rule_limits_and_switching_off(self):
        for update in (dict(minutes=0),dict(mode='other'),dict(reserve=-1),dict(z=float('nan')),
                       dict(upper=50),dict(method='off',mode='filter'),dict(pullback=True)):
            with self.assertRaises(ValueError):study.validate(dict(study.defaults('index'),**update))


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        directory=tempfile.TemporaryDirectory();self.addCleanup(directory.cleanup)
        base=Path(directory.name);self.store=Store(base/'db');self.addCleanup(self.store.close)
        self.settings=base/'settings.json';self.engine=Engine(self.store,PaperBroker())
        self.service=study.Studies(self.store.path,self.settings,lambda p,s:p.write_text(json.dumps(s)))
        self.addCleanup(self.service.worker.shutdown);self.engine.studies=self.service
        self.c=config();validate(self.c);self.key=pair_key(self.c);self.plan=dict(lots=.02,qty=2,contract=100)
        self.rule=dict(study.defaults('exchange'),minutes=30,mode='filter')
        self.service.save(self.key,self.rule);self.engine.start(self.c)

    def load(self,center=0):
        now=stamp()//60000
        for i in range(1,31):
            q=quote(self.c,bid=4300+center+math.cos(i),ask=4300.1+center+math.cos(i))
            t=(now-i)*60000+1000;q['time_ms']=q['mt5']['time_ms']=q['binance']['time_ms']=t
            self.store.sample(q,cleanup=False)
        self.service.gate(self.c,quote(self.c),stamp())
        self.service.worker.submit(lambda:None).result(timeout=3)

    def test_warmup_and_cost_shortfall_block_new_entries_without_arming_other_pairs(self):
        self.engine.tick(self.c,self.plan,quote(self.c));self.assertFalse(self.engine.active())
        self.assertIsNone(self.service.inspect('different',{},self.c['strategy'],None,stamp(),gate=True))
        saved=self.settings.read_text();self.assertNotIn(self.key,saved)
        self.service.save(self.key,dict(self.rule,reserve=50));self.load()
        self.engine.tick(self.c,self.plan,quote(self.c));self.assertFalse(self.engine.active())
        self.assertEqual(self.service.gate(self.c,quote(self.c),stamp())['count'],30)

    def test_chart_reference_cannot_satisfy_live_filter_and_retires_when_ready(self):
        self.service.gate(self.c,quote(self.c),stamp())
        self.service.worker.submit(lambda:None).result(timeout=3)
        now=stamp();spec=self.service.chart_request(self.key,{},now)
        bars=[dict(time_ms=(now//60000-i)*60000,spread=i) for i in range(1,31)]
        ref=study.close_reference(bars,60000,now,spec)
        self.assertIn('high',ref)
        self.assertFalse(study.allowed(ref,'forward'))
        self.assertTrue(self.service.gate(self.c,quote(self.c),now)['warming'])
        self.engine.tick(self.c,self.plan,quote(self.c));self.assertFalse(self.engine.active())
        self.load()
        # Completed-minute fits are cached until the next minute, even after a backfill.
        later=now+60000
        q=quote(self.c);q['time_ms']=q['mt5']['time_ms']=q['binance']['time_ms']=later
        self.service.gate(self.c,q,later)
        self.service.worker.submit(lambda:None).result(timeout=3)
        self.assertTrue(self.service.gate(self.c,q,later)['ready'])
        self.assertIsNone(self.service.chart_request(self.key,{},later))

    def test_study_does_not_replace_original_threshold_or_prevent_close(self):
        self.load()
        self.engine.tick(self.c,self.plan,quote(self.c,bid=4304,ask=4304.1));self.assertFalse(self.engine.active())
        self.engine.tick(self.c,self.plan,quote(self.c));self.assertEqual(len(self.engine.active()),1)
        self.service.broken=True
        self.engine.tick(self.c,self.plan,quote(self.c,bid=4300,ask=4300.1))
        self.assertFalse(self.engine.active());self.assertEqual(self.engine.state['groups'][0]['status'],'closed')

    def test_reverse_entry_uses_buy_boundary_and_sell_center(self):
        self.c['strategy'].update(direction_mode='reverse',entry_lower_usd=-3)
        self.load()
        self.engine.tick(self.c,self.plan,quote(self.c,bid=4294,ask=4294.1))
        self.assertEqual(self.engine.active()[0]['direction'],'reverse')

    def test_study_can_block_even_after_original_threshold_is_reached(self):
        self.load(8)
        self.engine.tick(self.c,self.plan,quote(self.c));self.assertFalse(self.engine.active())
        self.assertFalse(self.service.gate(self.c,quote(self.c),stamp())['forward']['matched'])
