"""Offline serial hedge completion, fixed price budgets and interruption tests."""
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from entry_completion import assess
from execution_diagnostics import build_report
from trading_brokers import PaperBroker
from trading_config import validate
from trading_engine import Engine
from trading_store import Store
from test_trading_engine import config, quote
from test_pair_combinations import native_config


class Clock:
    def __init__(self):
        self.ms=1796370000000
        self.seconds=100.

    def advance(self,ms):
        self.ms+=ms
        self.seconds+=ms/1000


class Broker(PaperBroker):
    def __init__(self):
        self.sent=[]
        self.read=[]
        self.response=None
        self.confirmation=None

    def submit(self,o):
        self.sent.append(copy.deepcopy(o))
        r=self.response(o) if self.response else None
        return r if r is not None else super().submit(o)

    def query(self,o):
        self.read.append(copy.deepcopy(o))
        r=self.confirmation(o) if self.confirmation else None
        return r if r is not None else super().query(o)


class CompletionTests(unittest.TestCase):
    def setUp(self):
        self.clock=Clock()
        for target,replacement in [('trading_engine.stamp',lambda:self.clock.ms),
                                    ('trading_engine.time.monotonic',lambda:self.clock.seconds)]:
            p=patch(target,replacement);p.start();self.addCleanup(p.stop)
        t=tempfile.TemporaryDirectory();self.addCleanup(t.cleanup)
        self.path=Path(t.name)/'completion.db'
        self.store=Store(self.path);self.addCleanup(self.store.close)
        self.b=Broker();self.e=Engine(self.store,self.b)
        self.c=config();self.c['execution'].update(entry_dispatch='serial',entry_leg='binance')
        self.c['costs'].update(usdt_usd=1,binance_taker_percent=0,mt5_commission_per_lot_side=0)
        self.c['strategy'].update(entry_completion_enabled=True,entry_recovery_ms=5000,
            entry_completion_slippage_usd=.5,liquidity_guard_enabled=False,
            group_loss_enabled=False,total_loss_enabled=False)
        self.p=dict(qty=1,lots=.01,contract=100)
        self.latest=None
        self.e.quote_provider=lambda *_:self.latest or self.market()
        self.e.start(self.c)

    def market(self,a=110,b=100):
        q=quote(self.c,bid=a,ask=a+.1,mt_bid=b-.1,mt_ask=b)
        q['time_ms']=self.clock.ms
        for leg in ('binance','mt5'):
            q[leg].update(time_ms=self.clock.ms,observed_ms=self.clock.ms)
        return q

    def open(self,**kwargs):
        self.e.open(self.c,self.p,self.market(),**kwargs)
        return self.e.state['groups'][-1]

    def opens(self):return [o for o in self.b.sent if o['action']=='open']

    def test_normal_full_pair_has_checkpoint_and_tightened_price_limit(self):
        g=self.open();self.assertEqual(g['status'],'open')
        self.assertEqual(len(self.opens()),2)
        d=g['entry_completion'];self.assertEqual(d['code'],'COMPLETION_READY')
        self.assertEqual(d['signal_spread'],10);self.assertEqual(d['minimum_spread'],9.5)
        self.assertEqual(self.opens()[1]['limit'],100.5)
        self.assertEqual(d['total_window_ms'],6500)

    def test_late_first_fill_can_complete_using_actual_price_and_fresh_second_quote(self):
        def result(o):
            if o['action']=='open' and len(self.opens())==1:
                self.clock.advance(6000);self.latest=self.market(a=130,b=99.5)
                return dict(status='done',qty=1,price=110)
        self.b.response=result
        g=self.open();self.assertEqual(g['status'],'open')
        d=g['entry_completion'];self.assertAlmostEqual(d['estimated_spread'],10.5)
        self.assertEqual(d['remaining_ms'],500)
        self.assertEqual([o['action'] for o in self.b.sent],['open','open'])

    def test_adverse_but_allowed_quote_tightens_remaining_second_budget(self):
        self.latest=self.market(b=100.4)
        g=self.open();self.assertEqual(g['status'],'open')
        self.assertAlmostEqual(self.opens()[1]['limit'],100.5)
        self.assertAlmostEqual(g['entry_completion']['adverse_usd'],.4)

    def test_actual_first_fill_overrides_better_current_first_quote(self):
        self.latest=self.market(a=200,b=101)
        g=self.open();self.assertEqual(g['status'],'closed')
        self.assertEqual(len(self.opens()),1)
        self.assertEqual(g['entry_completion']['code'],'COMPLETION_PRICE')
        self.assertAlmostEqual(g['entry_completion']['estimated_spread'],9)
        self.assertEqual(self.b.sent[-1]['action'],'close')

    def test_first_fill_slippage_consumes_the_same_combined_budget(self):
        self.b.response=lambda o:dict(status='done',qty=1,price=109.8) if o['action']=='open' and o['leg']=='binance' else None
        self.latest=self.market(b=100.2)
        g=self.open();self.assertEqual(g['status'],'open')
        self.assertAlmostEqual(self.opens()[1]['limit'],100.3)

    def test_zero_allowed_deterioration_accepts_exact_boundary_and_rejects_worse(self):
        self.c['strategy']['entry_completion_slippage_usd']=0
        g=self.open();self.assertEqual(g['status'],'open')
        self.assertEqual(self.opens()[1]['limit'],100)
        self.e.request_close(g['id']);self.e.tick(self.c,self.p,self.market())
        self.latest=self.market(b=100.01)
        g=self.open();self.assertEqual(g['entry_completion']['code'],'COMPLETION_PRICE')

    def test_actual_second_fill_outside_budget_protectively_closes_both(self):
        self.b.response=lambda o:dict(status='done',qty=1,price=101) if o['action']=='open' and o['leg']=='mt5' else None
        g=self.open();self.assertEqual(g['status'],'closed')
        self.assertEqual(len(self.opens()),2)
        self.assertEqual(g['entry_completion']['actual_adverse_usd'],1)
        self.assertFalse(g['entry_completion']['ready'])
        self.assertEqual(len([o for o in self.b.sent if o['action']=='close']),2)

    def unknown_first(self):
        self.b.response=lambda o:dict(status='unknown',qty=0,price=0) if o['action']=='open' and o['leg']=='binance' else None
        g=self.open();self.assertEqual(g['status'],'opening')
        self.b.confirmation=lambda o:dict(status='done',qty=1,price=110)
        return g

    def test_late_unknown_first_queries_original_id_then_completes_without_rearming(self):
        g=self.unknown_first();oid=self.opens()[0]['id']
        self.clock.advance(6000);self.e.tick(self.c,self.p,self.market())
        self.assertEqual(g['status'],'open');self.assertEqual(len(self.opens()),2)
        self.assertTrue(all(o['id']==oid for o in self.b.read))
        self.assertFalse(self.e.state['enabled'])

    def test_late_proven_unsent_closes_empty_group_without_second_leg_or_success_checkpoint(self):
        g=self.unknown_first();oid=self.opens()[0]['id']
        self.b.confirmation=lambda o:dict(status='unknown',qty=0,price=0)
        self.clock.advance(6500);self.e.reconcile_pending(self.c)
        self.assertEqual(g['status'],'unwinding')
        self.b.confirmation=lambda o:dict(status='done',qty=0,price=0,submitted=False,
            error_code='DISPATCH_NOT_STARTED',error='Lighter 本机拦截，订单未发送',
            dispatch_progress=dict(stage='expired_before_send',blocked_reason='deadline'))
        self.clock.advance(1000);self.e.tick(self.c,self.p,self.market())
        self.assertEqual(g['status'],'closed');self.assertEqual(len(self.b.sent),1)
        self.assertTrue(all(o['id']==oid for o in self.b.read));self.assertFalse(self.e.uncertain(g))
        self.assertNotIn('confirmed_ms',g['execution_open']);self.assertFalse(self.e.state['enabled'])
        self.assertFalse(self.e.state['orders'][0]['result']['submitted'])
        self.assertEqual(self.e.state['orders'][0]['result']['error_code'],'DISPATCH_NOT_STARTED')

    def test_manual_pause_or_close_request_invalidates_unsubmitted_second(self):
        for action in ('pause','request_close'):
            with self.subTest(action=action):
                if self.e.active():self.e.state['groups'].clear();self.e.state['orders'].clear()
                self.e.state['enabled']=True;self.b.sent.clear()
                g=self.unknown_first();getattr(self.e,action)()
                self.clock.advance(200);self.e.tick(self.c,self.p,self.market())
                self.assertEqual(len(self.opens()),1)
                self.assertEqual(g['status'],'closed')
                self.assertEqual(g['entry_completion']['code'],'COMPLETION_INTERRUPTED')

    def test_restart_does_not_restore_second_submission_permission(self):
        g=self.unknown_first()
        e=Engine(self.store,self.b);self.e=e;e.state['recovery']=False
        self.clock.advance(200);e.tick(self.c,self.p,self.market())
        group=e.state['groups'][0]
        self.assertEqual(len(self.opens()),1);self.assertEqual(group['status'],'closed')
        self.assertEqual(group['entry_completion']['code'],'COMPLETION_INTERRUPTED')

    def test_second_unknown_is_queried_without_duplicate_open_and_late_full_pair_is_kept(self):
        self.b.response=lambda o:dict(status='unknown',qty=0,price=0) if o['action']=='open' and o['leg']=='mt5' else None
        g=self.open();self.assertEqual(g['status'],'opening')
        self.clock.advance(6400)
        def confirmed(o):
            self.clock.advance(200)
            return dict(status='done',qty=1,price=100)
        self.b.confirmation=confirmed
        self.e.tick(self.c,self.p,self.market())
        self.assertEqual(g['status'],'open');self.assertEqual(len(self.opens()),2)
        self.assertEqual(len(self.b.sent),2)

    def test_first_unknown_expiry_is_recorded_and_late_fill_only_closes(self):
        g=self.unknown_first();self.b.confirmation=lambda o:dict(status='unknown',qty=0,price=0)
        self.clock.advance(6500);self.e.reconcile_pending(self.c)
        self.assertEqual(g['status'],'unwinding')
        self.assertEqual(g['entry_completion']['code'],'COMPLETION_EXPIRED')
        self.clock.advance(1000);self.b.confirmation=lambda o:dict(status='done',qty=1,price=110)
        self.e.tick(self.c,self.p,self.market())
        self.assertEqual(g['status'],'closed');self.assertEqual(len(self.opens()),1)

    def test_wall_or_monotonic_expiry_is_sufficient_and_quotes_never_extend_window(self):
        for wall,mono in ((6500,0),(0,6.5)):
            with self.subTest(wall=wall,mono=mono):
                self.e.state['groups'].clear();self.e.state['orders'].clear();self.e.state['enabled']=True
                self.b.sent.clear();g=self.unknown_first()
                self.clock.ms+=wall;self.clock.seconds+=mono
                self.e.tick(self.c,self.p,self.market())
                self.assertEqual(len(self.opens()),1)
                self.assertEqual(g['entry_completion']['code'],'COMPLETION_EXPIRED')

    def test_first_or_second_partial_terminal_fills_only_reduce_actual_exposure(self):
        for leg in ('binance','mt5'):
            with self.subTest(leg=leg):
                self.e.state['groups'].clear();self.e.state['orders'].clear();self.e.state['enabled']=True;self.b.sent.clear()
                self.b.response=lambda o:dict(status='done',qty=.4,price=o['reference']) if o['action']=='open' and o['leg']==leg else None
                g=self.open();self.assertEqual(g['status'],'closed')
                closes=[o for o in self.b.sent if o['action']=='close' and o['leg']==leg]
                self.assertEqual(sum(o['requested'] for o in closes),.4)
                if leg=='binance':self.assertEqual(len(self.opens()),1)

    def test_second_quote_failure_or_staleness_never_submits_second(self):
        for kind in ('stale','wrong_pair','exception'):
            with self.subTest(kind=kind):
                self.e.state['groups'].clear();self.e.state['orders'].clear();self.e.state['enabled']=True;self.b.sent.clear()
                q=self.market()
                if kind=='stale':q['mt5']['observed_ms']-=4000
                if kind=='wrong_pair':q['key']='wrong'
                def provider(*_):
                    if kind=='exception':raise RuntimeError('unavailable')
                    return q
                self.e.quote_provider=provider
                g=self.open();self.assertEqual(len(self.opens()),1)
                self.assertEqual(g['entry_completion']['code'],'COMPLETION_QUOTE')

    def test_changed_page_parameters_do_not_override_locked_completion_budget(self):
        g=self.unknown_first();self.c['strategy'].update(entry_completion_slippage_usd=100,entry_recovery_ms=30000)
        self.clock.advance(200);self.latest=self.market(b=101);self.e.tick(self.c,self.p,self.latest)
        self.assertEqual(len(self.opens()),1)
        self.assertEqual(g['entry_completion']['allowed_adverse_usd'],.5)
        self.assertEqual(g['entry_completion']['total_window_ms'],6500)

    def test_no_second_submission_when_durable_journal_consumes_remaining_window(self):
        original=self.e._journal_order
        def journal(o):
            original(o)
            if o['action']=='open' and o['leg']=='mt5':self.clock.advance(6500)
        self.e._journal_order=journal
        g=self.open();self.assertEqual(len(self.opens()),1)
        second=next(o for o in self.e.state['orders'] if o['action']=='open' and o['leg']=='mt5')
        self.assertFalse(second['result']['submitted'])
        self.assertEqual(second['result']['error_code'],'ENTRY_COMPLETION_EXPIRED')

    def test_reverse_and_either_first_leg_use_fixed_signed_actual_fill(self):
        for direction in ('forward','reverse'):
            for first in ('binance','mt5'):
                with self.subTest(direction=direction,first=first):
                    self.e.state['groups'].clear();self.e.state['orders'].clear();self.b.sent.clear()
                    self.c['execution']['entry_leg']=first
                    g=self.open(direction=direction)
                    self.assertEqual(g['status'],'open')
                    self.assertEqual([o['leg'] for o in self.opens()],[first,'mt5' if first=='binance' else 'binance'])
                    self.assertAlmostEqual(g['entry_completion']['estimated_spread'],10 if direction=='forward' else -10.2)

    def test_parallel_remains_on_original_window_without_serial_checkpoints(self):
        self.c['execution']['entry_dispatch']='parallel'
        g=self.open();self.assertEqual(g['status'],'open')
        self.assertNotIn('entry_completion',g)
        self.assertEqual({o['dispatch_mode'] for o in self.opens()},{'parallel'})

    def test_normal_completion_adds_no_platform_queries_or_durable_commits(self):
        events=[]
        for enabled in (False,True):
            self.e.state['groups'].clear();self.e.state['orders'].clear();self.b.sent.clear()
            self.c['strategy']['entry_completion_enabled']=enabled
            previous=len(self.store.events(10000))
            self.open()
            events.append([row['kind'] for row in self.store.events(10000)][:len(self.store.events(10000))-previous])
            self.assertEqual(len(self.b.sent),2);self.assertEqual(self.b.read,[])
        self.assertEqual(events[0],events[1])

    def test_manual_entry_late_completion_does_not_enable_automatic_entries(self):
        self.c['strategy'].update(control_mode='manual_entry',direction_mode='auto')
        self.e.pause()
        self.b.response=lambda o:dict(status='unknown',qty=0,price=0) if o['action']=='open' and o['leg']=='binance' else None
        self.e.manual_open(self.c,self.p,self.market(),'forward','manual-completion-once',self.clock.ms)
        g=self.e.active()[0]
        self.clock.advance(5000);self.b.confirmation=lambda o:dict(status='done',qty=1,price=110)
        self.e.tick(self.c,self.p,self.market())
        self.assertEqual(g['status'],'open');self.assertEqual(g['entry_source'],'manual')
        self.assertFalse(self.e.state['enabled']);self.assertEqual(len(self.opens()),2)

    def test_native_both_first_legs_and_buy_sell_combinations_complete_equal_lots(self):
        self.c=native_config();self.c['execution'].update(entry_dispatch='serial')
        self.c['strategy'].update(entry_completion_enabled=True,entry_recovery_ms=5000,entry_completion_slippage_usd=.5)
        self.p=dict(qty=.01,lots=.01,contract=1,leg_contracts=dict(binance=100,mt5=10))
        for direction in ('forward','reverse'):
            for first in ('binance','mt5'):
                with self.subTest(direction=direction,first=first):
                    self.e.state['groups'].clear();self.e.state['orders'].clear();self.b.sent.clear()
                    self.c['execution']['entry_leg']=first
                    g=self.open(direction=direction)
                    self.assertEqual(g['status'],'open')
                    self.assertEqual([o['requested'] for o in self.opens()],[.01,.01])
                    self.assertTrue(all(o['platform']=='mt5' for o in self.opens()))
                    self.assertEqual(g['entry_completion']['code'],'COMPLETION_READY')

    def test_reverse_negative_spread_rejects_deterioration_in_the_correct_direction(self):
        self.latest=self.market(b=99.4)
        g=self.open(direction='reverse')
        self.assertEqual(len(self.opens()),1)
        self.assertEqual(g['entry_completion']['code'],'COMPLETION_PRICE')
        self.assertAlmostEqual(g['entry_completion']['minimum_spread'],-10.7)
        self.assertAlmostEqual(g['entry_completion']['estimated_spread'],-10.8)

    def test_pause_between_second_intent_and_dispatch_prevents_broker_write(self):
        original=self.e._journal_order
        def journal(o):
            original(o)
            if o['action']=='open' and o['leg']=='mt5':self.e.pause()
        self.e._journal_order=journal
        g=self.open();self.assertEqual(len(self.opens()),1)
        self.assertEqual(g['entry_completion']['code'],'COMPLETION_INTERRUPTED')

    def test_quote_aging_during_second_intent_commit_prevents_broker_write(self):
        original=self.e._journal_order
        def journal(o):
            original(o)
            if o['action']=='open' and o['leg']=='mt5':self.clock.advance(4000)
        self.e._journal_order=journal
        self.open();self.assertEqual(len(self.opens()),1)
        o=next(o for o in self.e.state['orders'] if o['action']=='open' and o['leg']=='mt5')
        self.assertEqual(o['result']['error_code'],'STALE_EXECUTION_QUOTE')
        self.assertFalse(o['result']['submitted'])

    def test_disabled_or_missing_policy_retains_original_expiry(self):
        for missing in (False,True):
            with self.subTest(missing=missing):
                self.e.state['groups'].clear();self.e.state['orders'].clear();self.b.sent.clear()
                if missing:
                    for k in ('entry_completion_enabled','entry_recovery_ms','entry_completion_slippage_usd'):
                        self.c['strategy'].pop(k,None)
                else:self.c['strategy']['entry_completion_enabled']=False
                def result(o):
                    if o['action']=='open':
                        self.clock.advance(1600)
                        return dict(status='done',qty=1,price=o['reference'])
                self.b.response=result
                g=self.open();self.assertEqual(len(self.opens()),1)
                self.assertNotIn('entry_completion',g)
                self.assertFalse(self.e._completion_enabled(g))

    def test_export_contains_sanitized_group_order_decisions_and_fixed_reason(self):
        g=self.open();g['entry_completion'].update(api_key='PRIVATE',error='RAW',first_fx=float('nan'))
        report=build_report(self.e.state,[])
        text=json.dumps(report,ensure_ascii=False)
        self.assertNotIn('PRIVATE',text);self.assertNotIn('RAW',text);self.assertNotIn('NaN',text)
        self.assertEqual(report['groups'][0]['entry_completion']['code'],'COMPLETION_READY')
        self.assertEqual(report['orders'][1]['entry_completion']['minimum_spread'],9.5)
        self.assertTrue(report['groups'][0]['parameters']['entry_completion_enabled'])
        g['entry_completion'].pop('first_fx')
        self.latest=self.market(b=102);g=self.open()
        report=build_report(self.e.state,[])
        self.assertEqual(report['groups'][-1]['reason_code'],'ENTRY_COMPLETION_BLOCKED')


class CompletionAssessmentTests(unittest.TestCase):
    def setUp(self):
        self.c=config();self.c['costs'].update(usdt_usd=1,binance_taker_percent=0,mt5_commission_per_lot_side=0)
        self.c['strategy'].update(entry_completion_enabled=True,entry_recovery_ms=5000,entry_completion_slippage_usd=.5)
        self.q=quote(self.c,bid=110,ask=110.1,mt_bid=99.9,mt_ask=100)
        self.now=self.q['time_ms']
        self.g=dict(entry=10,entry_signal=10,pair=dict(type='exchange_mt5',exchange='lighter'),
            parameters=self.c['strategy'],costs=self.c['costs'],qty=1,lots=.01,symbol='XAU',mt5_symbol='GOLD')
        self.first=dict(leg='mt5',fx=1,result=dict(status='done',qty=1,price=100))
        self.book=dict(received_ms=self.now,bids=[(110,.5),(109.8,2)],asks=[(110.1,10)])

    def result(self):return assess(self.g,self.first,self.q,self.now,self.book)

    def test_second_exchange_uses_cached_depth_vwap_capacity_and_consumed_price_limit(self):
        self.g['parameters'].update(liquidity_guard_enabled=True,liquidity_buffer_usd=0,liquidity_max_usage_percent=80)
        r=self.result();self.assertTrue(r['ready']);self.assertAlmostEqual(r['second_price'],109.9)
        self.assertEqual(r['second_limit'],109.8);self.assertEqual(r['depth']['levels'],2)
        self.book['bids']=[(110,1)];r=self.result()
        self.assertFalse(r['ready']);self.assertEqual(r['code'],'COMPLETION_DEPTH')

    def test_second_depth_cannot_consume_levels_beyond_combined_price_floor(self):
        self.g['parameters'].update(liquidity_guard_enabled=True,liquidity_buffer_usd=0,liquidity_max_usage_percent=100)
        self.first['result']['price']=100.4
        self.book['bids']=[(110,.5),(109.8,10)]
        self.assertEqual(self.result()['code'],'COMPLETION_DEPTH')

    def test_unavailable_stale_or_misaligned_book_cannot_claim_ready(self):
        self.g['parameters']['liquidity_guard_enabled']=True
        for book in (None,{**self.book,'received_ms':self.now-4000},{**self.book,'received_ms':self.now-2100}):
            self.book=book;self.assertFalse(self.result()['ready'])

    def test_existing_lighter_cost_guard_uses_actual_opening_fee_and_rebates(self):
        self.g['parameters'].update(liquidity_guard_enabled=True,liquidity_buffer_usd=0)
        self.first['result']['fee']=3
        r=self.result();self.assertFalse(r['ready']);self.assertEqual(r['code'],'COMPLETION_COST')
        self.g['costs']['mt5_rebate_percent']=50
        r=self.result();self.assertTrue(r['ready']);self.assertEqual(r['estimated_fees'],3)
        self.assertEqual(r['estimated_rebate'],1.5)

    def test_net_profit_exit_requirement_does_not_become_new_generic_entry_rejection(self):
        self.g['parameters'].update(liquidity_guard_enabled=False,require_net_profit=True)
        self.first['result']['fee']=100
        self.assertTrue(self.result()['ready'])

    def test_first_exchange_uses_its_original_fx_and_second_current_fx_is_independent(self):
        self.g['parameters']['liquidity_guard_enabled']=False
        self.first=dict(leg='binance',fx=.99,result=dict(status='done',qty=1,price=110))
        self.q['usdt_usd']=1.01;self.g['entry_signal']=8.9
        r=self.result();self.assertTrue(r['ready'])
        self.assertAlmostEqual(r['estimated_spread'],8.9);self.assertEqual(r['first_fx'],.99)
        self.first=dict(leg='mt5',result=dict(status='done',qty=1,price=100))
        self.g['entry_signal']=11.1;r=self.result()
        self.assertTrue(r['ready']);self.assertAlmostEqual(r['estimated_spread'],11.1)

    def test_native_equal_lots_keep_actual_contract_exposures_and_negative_spreads(self):
        self.g.update(pair=dict(type='mt5_mt5'),qty=.01,lots=.01,entry_signal=-10.2,direction='reverse',
            leg_contracts=dict(binance=100,mt5=10))
        self.g['parameters'].update(require_net_profit=True)
        self.first=dict(leg='mt5',result=dict(status='done',qty=.01,price=99.9))
        r=self.result();self.assertTrue(r['ready'])
        self.assertAlmostEqual(r['estimated_spread'],-10.2)
        self.assertNotIn('expected_net',r)

    def test_defaults_enabled_and_validation_rejects_nonfinite_negative_or_boolean_numbers(self):
        c=json.loads((Path(__file__).resolve().parents[1]/'config.example.json').read_text())
        self.assertTrue(c['strategy']['entry_completion_enabled'])
        for key,bad in [('entry_recovery_ms',-1),('entry_recovery_ms',30001),('entry_recovery_ms',True),
                        ('entry_completion_slippage_usd',float('nan')),('entry_completion_slippage_usd',-1),
                        ('entry_completion_enabled',1)]:
            invalid=copy.deepcopy(self.c);invalid['strategy'][key]=bad
            with self.subTest(key=key,bad=bad),self.assertRaises(ValueError):validate(invalid)
        self.c['strategy'].update(entry_recovery_ms=0,entry_completion_slippage_usd=0);validate(self.c)


class CompletionProfileTests(unittest.TestCase):
    def test_profile_switch_does_not_inherit_other_pairs_completion_settings(self):
        import pair_profiles
        c=config();c['strategy'].update(entry_completion_enabled=False,entry_recovery_ms=30000,entry_completion_slippage_usd=50)
        p=pair_profiles.capture(config())
        p['strategy'].update(entry_completion_enabled=True,entry_recovery_ms=2000,entry_completion_slippage_usd=0)
        switched=pair_profiles.activate(c,p)
        self.assertTrue(switched['strategy']['entry_completion_enabled'])
        self.assertEqual(switched['strategy']['entry_recovery_ms'],2000)
        self.assertEqual(switched['strategy']['entry_completion_slippage_usd'],0)
        for key in ('entry_completion_enabled','entry_recovery_ms','entry_completion_slippage_usd'):p['strategy'].pop(key)
        p['strategy']['max_slippage_usd']=.3
        switched=pair_profiles.activate(c,p)
        self.assertTrue(switched['strategy']['entry_completion_enabled'])
        self.assertEqual(switched['strategy']['entry_recovery_ms'],5000)
        self.assertEqual(switched['strategy']['entry_completion_slippage_usd'],.3)
