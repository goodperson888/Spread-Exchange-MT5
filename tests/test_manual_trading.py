"""Offline manual controls and exchange reverse execution. No platform writes."""
import copy
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch
import _test_runtime
from server import TradingRuntime
from trading_brokers import Binance, PaperBroker
from trading_config import validate, pair_key
from trading_engine import Engine, stamp
from trading_store import Store
from pair_instruments import equal_lot_plan
from lighter_broker import order_plan, Lighter
from liquidity_guard import assess
from external_closes import observed, binance_backfill
from commission_reference import fee_rate
from entry_preflight import EntryPreflight
from test_trading_engine import config, quote
from test_pair_combinations import native_config, specs
from test_exchange_venues import lighter_config, spec, intent, row


class ManualTradingTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        self.store=Store(Path(tmp.name)/'manual.db');self.addCleanup(self.store.close)
        self.e=Engine(self.store,PaperBroker())
        self.c=config();self.c['strategy'].update(control_mode='manual_entry',direction_mode='auto',
            entry_spread_usd=1000,entry_lower_usd=-1000,mt5_lots=.01,require_net_profit=False)
        self.p=dict(qty=1,lots=.01,contract=100)
        self.q=quote(self.c,bid=90,ask=90.1,mt_bid=99.9,mt_ask=100)

    def manual(self,direction='reverse',key='manual-click-00000001'):
        return self.e.manual_open(self.c,self.p,self.q,direction,key,stamp())

    def test_manual_entry_overlaps_independent_checks_then_reads_latest_quote(self):
        from execution_dispatch import warm_dispatch_pool
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.connected=r.reconciled=True
        r.config=self.c;r.plan=self.p;self.c['execution']['mode']='live'
        r.engine=self.e;r.market_wake=threading.Event();r.snapshot=lambda:{}
        r.config_changed=lambda _:False;r.terminal=Mock();r.binance=Binance()
        pool=warm_dispatch_pool();self.addCleanup(pool.shutdown);self.e.dispatch_pool=pool
        rendezvous=threading.Barrier(2,timeout=2);completed=[]
        def mode():rendezvous.wait();completed.append('mode');return 'one_way'
        def margin(*args):rendezvous.wait();completed.append('margin');return {'ready':True}
        r.binance.refresh_position_mode=mode;r._mt5_entry_margin_check=margin
        def latest():self.assertCountEqual(completed,['mode','margin']);return self.q
        r._execution_quote=latest;self.e.manual_open=Mock(return_value={'state':'submitted'})
        body=dict(request_id='manual-test-000001',direction='forward',requested_ms=stamp(),key=pair_key(self.c))
        with patch('server.load_config',return_value=self.c):
            r.manual_open(body);self.assertIs(self.e.manual_open.call_args.args[2],self.q)
            r._mt5_entry_margin_check=lambda *args:dict(ready=False,message='保证金不足')
            r.binance.refresh_position_mode=lambda:'one_way'
            with self.assertRaisesRegex(ValueError,'保证金不足'):r.manual_open(body)
            r.binance.refresh_position_mode=lambda:'hedge'
            with self.assertRaisesRegex(ValueError,'持仓模式变化'):r.manual_open(body)
            self.assertFalse(r.reconciled);self.e.manual_open.assert_called_once()

    def test_manual_close_can_use_valid_published_pair_before_next_strategy_tick(self):
        self.manual();g=self.e.active()[0]
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.config=self.c
        r.engine=self.e;r.plan=self.p;r.quote=copy.deepcopy(self.q);r.snapshot=lambda:{}
        for leg in ('binance','mt5'):r.quote[leg]['time_ms']-=60000
        r.pump=Mock();r.pump.read.return_value=(self.q,2,'')
        r.close_group(g['id']);self.assertEqual(g['status'],'closed')
        self.assertEqual(len(self.e.state['orders']),4)

    def test_manual_bypasses_signal_confirmation_without_arming_auto(self):
        self.c['strategy'].update(entry_forward_confirmation_ticks=999,entry_reverse_confirmation_ticks=999)
        result=self.manual();g=self.e.active()[0]
        self.assertEqual(result['state'],'submitted');self.assertEqual(g['status'],'open')
        self.assertFalse(self.e.state['enabled']);self.assertEqual(g['entry_source'],'manual')
        self.assertEqual(g['direction'],'reverse');self.assertFalse(g['parameters']['grid_enabled'])
        opens=self.e.state['orders']
        self.assertEqual(opens[0]['position_side'],'LONG');self.assertEqual(opens[1]['native_position_side'],1)
        self.assertEqual(opens[0]['reference'],90.1);self.assertEqual(opens[1]['reference'],99.9)

    def test_automatic_lighter_long_opens_and_exits_with_reverse_depth(self):
        self.c['pair']=dict(type='exchange_mt5',exchange='lighter')
        self.c['strategy'].update(control_mode='auto',entry_spread_usd=5,entry_lower_usd=-5,liquidity_guard_enabled=True)
        q=self.q=quote(self.c,bid=90,ask=90.1,mt_bid=99.9,mt_ask=100)
        self.e.depth_provider=lambda:dict(received_ms=stamp(),bids=[(q['binance']['bid'],10)],asks=[(q['binance']['ask'],10)])
        self.e.start(self.c);self.e.tick(self.c,self.p,q);g=self.e.active()[0]
        self.assertEqual(g['direction'],'reverse');self.assertEqual(g['entry_source'],'auto')
        q=quote(self.c,bid=94,ask=94.1,mt_bid=99.9,mt_ask=100)
        self.e.tick(self.c,self.p,q);self.assertEqual(g['status'],'closed')
        self.assertAlmostEqual(g['valuation']['gross'],3.8)

    def test_both_venues_and_directions_have_correct_cashflow_and_closing_sides(self):
        for venue in ('binance','lighter'):
            for d in ('forward','reverse'):
                with self.subTest(venue=venue,direction=d):
                    c=copy.deepcopy(self.c);c['pair']=dict(type='exchange_mt5',exchange=venue)
                    c['strategy'].update(control_mode='manual',max_groups=10,liquidity_guard_enabled=False)
                    q=quote(c,bid=90,ask=90.1,mt_bid=99.9,mt_ask=100)
                    self.e.state['last_open_ms']=0
                    self.e.manual_open(c,self.p,q,d,'manual-'+venue+'-'+d,stamp())
                    g=self.e.active()[0];later=quote(c,bid=94,ask=94.1,mt_bid=99.9,mt_ask=100)
                    expected=3.8 if d=='reverse' else -4.2
                    self.assertAlmostEqual(self.e.valuation(g,later)['gross'],expected)
                    self.e.request_close(g['id']);self.e.tick(c,self.p,later)
                    self.assertEqual(g['status'],'closed');self.assertAlmostEqual(g['valuation']['gross'],expected)
                    ex=next(o for o in self.e.state['orders'] if o['group']==g['id'] and o['action']=='close' and o['leg']=='binance')
                    self.assertEqual(ex['reference'],94 if d=='reverse' else 94.1)

    def test_manual_entry_retains_auto_exit_but_never_auto_opens(self):
        self.manual();g=self.e.active()[0]
        self.e.tick(self.c,self.p,quote(self.c,bid=94,ask=94.1,mt_bid=99.9,mt_ask=100))
        self.assertEqual(g['status'],'closed');self.assertEqual(len(self.e.state['groups']),1)

    def test_full_manual_disables_strategy_profit_loss_timeout_but_keeps_explicit_close(self):
        self.c['strategy'].update(control_mode='manual',group_loss_enabled=True,group_max_loss_usd=.01,
            total_loss_enabled=True,total_max_loss_usd=.01,max_hold_minutes=.0001)
        self.manual();g=self.e.active()[0];g['opened_ms']-=60000
        for bid in (80,94):
            self.e.tick(self.c,self.p,quote(self.c,bid=bid,ask=bid+.1,mt_bid=99.9,mt_ask=100))
            self.assertEqual(g['status'],'open')
        self.e.request_close(g['id']);self.e.tick(self.c,self.p,self.q)
        self.assertEqual(g['status'],'closed')

    def test_failed_parallel_leg_is_still_protected_in_full_manual_mode(self):
        self.c['strategy']['control_mode']='manual';self.c['execution']['entry_dispatch']='parallel'
        broker=Mock(wraps=PaperBroker())
        broker.submit.side_effect=lambda o:dict(status='done',qty=0,price=0) if o['leg']=='mt5' and o['action']=='open' else PaperBroker().submit(o)
        self.e.broker=broker;self.manual();g=self.e.state['groups'][0]
        self.assertEqual(g['entry_dispatch'],'parallel');self.assertEqual(g['status'],'closed')
        self.assertTrue(any(x.args[0]['action']=='close' for x in broker.submit.call_args_list))

    def test_same_request_and_restart_never_duplicate_orders(self):
        result=self.manual();orders=len(self.e.state['orders'])
        again=self.e.manual_open(self.c,self.p,None,'forward','manual-click-00000001',0)
        self.assertEqual(result,again);self.assertEqual(len(self.e.state['orders']),orders)
        restarted=Engine(self.store,PaperBroker())
        restarted.manual_open(self.c,self.p,None,'forward','manual-click-00000001',0)
        self.assertEqual(len(restarted.state['orders']),orders)

    def test_manual_lighter_depth_block_returns_the_actual_reason_and_no_orders(self):
        self.c['pair']=dict(type='exchange_mt5',exchange='lighter')
        self.c['strategy']['liquidity_guard_enabled']=True;self.q=quote(self.c)
        self.e.state['alarm']='旧模式切换提示'
        result=self.manual();self.assertEqual(result['state'],'blocked')
        self.assertIn('本次未发送订单',result['message']);self.assertNotIn('旧模式',result['message'])
        self.assertFalse(self.e.state['orders'])

    def test_manual_gates_recovery_stale_quotes_limits_cooldown_and_disabled_direction(self):
        cases=[('recovery',lambda:self.e.state.update(recovery=True)),('enabled',lambda:self.e.state.update(enabled=True)),
               ('mode',lambda:self.c['strategy'].update(control_mode='auto')),
               ('direction',lambda:self.c['strategy'].update(direction_mode='forward')),
               ('limit',lambda:self.c['strategy'].update(max_total_lots=.001)),
               ('stale',lambda:self.q['binance'].update(time_ms=stamp()-60000)),
               ('cooldown',lambda:self.e.state.update(last_open_ms=stamp()))]
        for name,change in cases:
            c,st,q=copy.deepcopy(self.c),copy.deepcopy(self.e.state),copy.deepcopy(self.q);change()
            with self.subTest(name=name),self.assertRaises(ValueError):self.manual()
            self.assertFalse(self.e.state['orders']);self.c,self.e.state,self.q=c,st,q

    def test_opposite_manual_position_cannot_net_a_new_group(self):
        self.manual();self.e.state['last_open_ms']=0
        with self.assertRaisesRegex(ValueError,'相反方向'):self.manual('forward','manual-other-000001')
        self.assertEqual(len(self.e.active()),1)

    def test_native_pair_uses_same_manual_controls(self):
        self.c=native_config();self.c['strategy'].update(control_mode='manual',direction_mode='auto')
        self.p=equal_lot_plan(self.c,specs());self.q=quote(self.c)
        self.manual();g=self.e.active()[0];self.assertEqual(g['status'],'open')
        self.assertEqual([o['native_position_side'] for o in self.e.state['orders']],[0,1])
        self.e.request_close();self.e.tick(self.c,self.p,self.q);self.assertEqual(g['status'],'closed')

    def test_start_cannot_arm_a_manual_mode(self):
        for mode in ('manual','manual_entry'):
            self.c['strategy']['control_mode']=mode
            with self.assertRaises(ValueError):self.e.start(self.c)
        self.assertFalse(self.e.state['enabled'])

    def test_reverse_actual_funding_keeps_platform_sign_and_paper_funding_inverts(self):
        self.c['costs']['paper_funding_percent_day']=.1
        self.manual();g=self.e.active()[0];g['opened_ms']-=86400000
        self.assertLess(self.e.valuation(g,self.q)['binance_funding'],0)
        g.update(mode='live',live_binance_funding_usd=3.14)
        self.assertEqual(self.e.valuation(g,self.q)['binance_funding'],3.14)

    def test_reverse_external_closes_and_position_identity_are_attributed(self):
        self.manual();g=self.e.active()[0];bo,mo=self.e.state['orders']
        mt=dict(positions=[],orders=[],account=dict(account=self.c['mt5']['account'],server=self.c['mt5']['server']))
        positions=[dict(symbol=self.c['symbol'],positionSide='BOTH',positionAmt=1)]
        self.assertEqual(observed(self.c,'one_way',positions,mt,self.e.state)[0],1)
        with self.assertRaises(ValueError):observed(self.c,'one_way',[{**positions[0],'positionAmt':-1}],mt,self.e.state)
        fills=[dict(id='open',orderId=bo['result']['ticket'],symbol=g['symbol'],side='BUY',positionSide='BOTH',qty=1,price=90.1,commission=.1,commissionAsset='USDT',time=stamp()),
               dict(id='close',orderId='manual-external',symbol=g['symbol'],side='SELL',positionSide='BOTH',qty=1,price=94,commission=.1,commissionAsset='USDT',time=stamp())]
        orders=binance_backfill(self.e.state,self.c,g,'one_way',0,fills,lambda rows:sum(r['commission'] for r in rows))
        self.assertEqual(len(orders),1);self.assertEqual(orders[0]['position_side'],'LONG')
        self.assertEqual(orders[0]['result']['price'],94)


class ReverseAdapterTests(unittest.TestCase):
    def test_lighter_long_open_and_reduce_only_sell_close(self):
        for action,is_ask,reduce_only in [('open',False,False),('close',True,True)]:
            plan=order_plan(intent(action=action,position_side='LONG'),spec())
            self.assertIs(plan['is_ask'],is_ask);self.assertIs(plan['reduce_only'],reduce_only)

    def test_binance_long_in_one_way_and_hedge_mode(self):
        b=Binance()
        for mode in ('one_way','hedge'):
            b.position_mode=mode
            for action,side in [('open','BUY'),('close','SELL')]:
                args=b.order_args(intent(action=action,position_side='LONG'),spec());self.assertEqual(args['side'],side)
                if mode=='hedge':self.assertEqual(args['positionSide'],'LONG');self.assertNotIn('reduceOnly',args)
                else:self.assertEqual(args.get('reduceOnly'),'true' if action=='close' else None)

    def test_lighter_long_preflight_accepts_own_side_and_rejects_an_existing_short(self):
        b=Lighter.__new__(Lighter);b._positions=Mock(return_value=[dict(positionAmt=1)])
        account=dict(available_balance='10000',positions=[dict(market_id=92,initial_margin_fraction='10')])
        self.assertTrue(b.test_order(intent(position_side='LONG'),spec(),account=account)['read_only'])
        b._positions.return_value=[dict(positionAmt=-1)]
        with self.assertRaisesRegex(ValueError,'相反方向'):b.test_order(intent(position_side='LONG'),spec(),account=account)

    def test_lighter_reverse_receipts_reject_the_wrong_side_or_reduce_only_flag(self):
        from lighter_broker import terminal_receipt,client_index
        for action,is_ask,reduce_only in [('open',False,False),('close',True,True)]:
            plan=order_plan(intent(position_side='LONG',action=action),spec())
            good=row(is_ask=is_ask,reduce_only=reduce_only,filled_quote_amount='3500')
            receipt=terminal_receipt(good,plan,123,client_index(123,'persisted-123'))
            self.assertEqual(receipt['status'],'done')
            bad=terminal_receipt({**good,'is_ask':not is_ask},plan,123,client_index(123,'persisted-123'))
            self.assertEqual(bad['status'],'unknown')

    def test_preflight_invalidates_an_opposite_direction_result(self):
        client=NS(offset=0,sync_rtt_ms=0,_clock_anchor=None);check=EntryPreflight(client,client,spec(),start=False)
        base=dict(key='pair',symbol='XAU',qty=1,position_mode='one_way',position_side='SHORT',price=100)
        check.update(base);check.result=dict(ok=True,message='ready',started=check.clock())
        self.assertTrue(check.status()['ready']);check.update({**base,'position_side':'LONG'});self.assertFalse(check.status()['ready'])

    def test_reverse_mt5_fee_samples_select_sell_open_and_buy_close(self):
        g=dict(pair=dict(type='exchange_mt5'),direction='reverse',symbol='XAU',mt5_symbol='XAUUSD',lots=.01,opened_ms=stamp(),
            costs=dict(mt5_fee_auto=True,mt5_commission_per_lot_side=9),commission_reference=dict(mt5=dict(symbol='XAUUSD',checked_ms=stamp()-100,profiles={
                'open_1':dict(state='ready',rate=4,lots=.01,samples=3),'close_0':dict(state='ready',rate=6,lots=.01,samples=3)})))
        self.assertEqual(fee_rate(g,'mt5','open'),4);self.assertEqual(fee_rate(g,'mt5','close'),6)

    def test_reverse_depth_sweeps_asks_on_open_and_bids_on_close(self):
        c=lighter_config();c['strategy'].update(max_slippage_usd=.5,liquidity_max_usage_percent=80)
        q=quote(c,bid=90,ask=90.1,mt_bid=100,mt_ask=100.1)
        book=dict(received_ms=stamp(),bids=[(90,2)],asks=[(90.1,.4),(90.2,2)])
        args=dict(book=book,q=q,qty=1,strategy=c['strategy'],now=stamp(),costs=c['costs'],direction='reverse')
        opened=assess(**args,action='open',threshold=9.7);self.assertTrue(opened['ready'])
        self.assertAlmostEqual(opened['vwap'],90.16);self.assertAlmostEqual(opened['executable_spread'],9.84)
        closed=assess(**args,action='close');self.assertTrue(closed['ready']);self.assertEqual(closed['vwap'],90)


class ModeRuntimeTests(unittest.TestCase):
    def test_chart_scoped_close_only_closes_selected_pair(self):
        tmp=tempfile.TemporaryDirectory();self.addCleanup(tmp.cleanup)
        store=Store(Path(tmp.name)/'scope.db');self.addCleanup(store.close);e=Engine(store,PaperBroker());e.multi_pair=True
        c=native_config();c['strategy'].update(control_mode='manual',max_groups=5,max_total_lots=1,direction_mode='auto')
        p=equal_lot_plan(c,specs());q=quote(c);e.manual_open(c,p,q,'forward','scope-request-one-000',stamp());g1=e.active()[0]
        other=copy.deepcopy(c);other['mt5']['symbol']='OTHER';q2=quote(other);e.state['last_open_ms']=0
        e.manual_open(other,p,q2,'forward','scope-request-two-000',stamp());g2=e.active()[1]
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.config=c;r.plan=p;r.engine=e;r.quote=q;r.reconciled=True
        r.pool=NS();r._pool_execution_quote=lambda g:q if g['key']==q['key'] else q2
        def poll():e.tick(c,p,q);e.tick(other,p,q2)
        r._pool_poll=poll;r.snapshot=Mock(return_value={})
        r.close_group(key=q['key'])
        self.assertEqual(g1['status'],'closed');self.assertEqual(g2['status'],'open')

    def test_exchange_margin_checks_actual_mt5_side_and_rejects_unknown_other_side(self):
        r=TradingRuntime.__new__(TradingRuntime);r.engine=Mock();r.engine.active.return_value=[]
        c=config();c['strategy']['direction_mode']='auto';terminal=Mock()
        terminal.call.side_effect=[dict(required=10,available=100),dict(required=float('nan'),available=100)]
        self.assertFalse(r._mt5_entry_margin_check(c,terminal)['ready'])
        self.assertEqual(terminal.call.call_args_list[1].kwargs['native_position_side'],1)

    def test_mode_changes_apply_to_pool_candidates_and_pause_auto_without_reconnecting(self):
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.connected=True;r.config=native_config()
        r.engine=Mock();r.engine.active.return_value=[];r.engine.state={};ctx=NS(config=copy.deepcopy(r.config))
        r.pool=NS(contexts={'a~b':ctx});r.market_wake=threading.Event();r.snapshot=Mock(return_value={'ok':True})
        for mode in ('manual_entry','manual','auto'):
            with patch('server.load_config',return_value=copy.deepcopy(r.config)),patch('server.write_config') as write:r.set_control_mode(mode)
            self.assertEqual(write.call_args.args[0]['strategy']['control_mode'],mode)
            self.assertEqual(ctx.config['strategy']['control_mode'],mode);self.assertEqual(r.config['strategy']['control_mode'],mode)
        self.assertEqual(r.engine.pause.call_count,3);r.engine.start.assert_not_called()

    def test_study_manual_confirmation_rechecks_quote_and_cannot_bypass_with_old_click(self):
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.connected=True;r.reconciled=True
        c=config();c['strategy']['control_mode']='manual_entry';r.config=c;r.plan=dict(qty=1,lots=.01)
        r.engine=Mock();r.engine.state={'recovery':False};r.market_wake=threading.Event();r.snapshot=Mock(return_value={})
        r._execution_quote=Mock(return_value=quote(c));r.engine.manual_open.return_value={'state':'submitted'}
        service=r.engine.studies;service.identity.return_value='active';service.records={'active':{'mode':'confirm'}}
        service.inspect.return_value={'ready':True,'forward':{'matched':True}}
        body=dict(request_id='study-request-000001',requested_ms=stamp(),direction='forward',key=pair_key(c))
        with patch('server.load_config',return_value=c):
            with self.assertRaisesRegex(ValueError,'请先确认'):r.manual_open(body)
            body['study_confirmed']=True
            service.inspect.return_value={'ready':False}
            with self.assertRaisesRegex(ValueError,'未就绪'):r.manual_open(body)
            r.engine.manual_open.assert_not_called()
            service.inspect.return_value={'ready':True,'forward':{'matched':True}}
            r.manual_open(body);r.engine.manual_open.assert_called_once()

    def test_pool_manual_uses_explicit_edge_even_when_other_edge_is_ranked_best(self):
        r=TradingRuntime.__new__(TradingRuntime);r.lock=threading.RLock();r.connected=True;r.reconciled=True
        c=native_config();c['strategy']['control_mode']='manual';r.config=copy.deepcopy(c)
        ctx=NS(config=c,plan={'lots':.01});q=quote(c)
        r.engine=Mock();r.engine.state={'recovery':False};r.engine.manual_open.return_value={'state':'submitted'}
        r.plan=None;r.pool=NS(contexts={'explicit-edge':ctx},block_info=Mock(return_value=('','')),pump=NS(for_key=Mock(return_value=q)))
        r.market_wake=threading.Event();r.snapshot=Mock(return_value={});r.config_changed=Mock(return_value=False)
        body=dict(request_id='pool-manual-00000001',requested_ms=stamp(),direction='reverse',edge='explicit-edge',key=pair_key(c))
        with patch('server.load_config',return_value=c):r.manual_open(body)
        self.assertIs(r.engine.manual_open.call_args.args[0],ctx.config);r.pool.block_info.assert_called_once_with(ctx,'reverse')

    def test_configuration_rejects_unknown_mode_and_keeps_legacy_default(self):
        c=config();c['strategy'].pop('control_mode',None);validate(c);self.assertEqual(c['strategy']['control_mode'],'auto')
        c['strategy']['control_mode']='invalid'
        with self.assertRaises(ValueError):validate(c)
