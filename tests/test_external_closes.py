import copy
import io
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from types import SimpleNamespace
from collections import namedtuple

import _test_runtime
from server import TradingRuntime
from trading_brokers import Binance, PaperBroker, worker_main, native_external_history, native_external_history_probe
from trading_engine import Engine
from trading_store import Store
from trading_config import pair_key
from external_closes import ExternalCloseMonitor, fingerprint
from execution_diagnostics import build_report
from test_trading_engine import config, quote


class ExternalCloseTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.store=Store(Path(self.tmp.name)/'records.sqlite3');self.addCleanup(self.store.close)
        self.c=config();self.c['execution']['mode']='live';self.c['mt5']['adapter']='native'
        self.broker=Mock(wraps=PaperBroker());self.e=Engine(self.store,self.broker)
        self.e.start(self.c);self.plan=dict(qty=2,lots=.02,contract=100);self.q=quote(self.c)
        self.e.tick(self.c,self.plan,self.q);self.g=self.e.active()[0]
        self.g['opened_ms']=int(time.time()*1000)-10000
        self.at=self.g['opened_ms']+8000
        self.bo=next(o for o in self.e.state['orders'] if o['leg']=='binance')
        self.mo=next(o for o in self.e.state['orders'] if o['leg']=='mt5')
        self.bo['result']['ticket']='101'
        self.mo['result'].update(ticket='1001',position='800',position_identifier='900')
        for o in self.e.state['orders']:o['created_ms']=self.g['opened_ms']
        self.broker.reset_mock()
        self.r=TradingRuntime.__new__(TradingRuntime);self.r.lock=threading.RLock();self.r.stop_event=threading.Event()
        self.r.engine=self.e;self.r.config=self.c;self.r.connected=True;self.r.reconciled=True;self.r.quote=self.q
        self.r.external_close_status=None
        self.client=Mock();self.client.refresh_position_mode.return_value='one_way'
        self.client.positions.return_value=[];self.client.open_orders.return_value=[]
        self.client.query.side_effect=lambda o:copy.deepcopy(o['result'])
        self.client.commissions_usdt.side_effect=lambda rows:sum(float(f['commission']) for f in rows)
        self.fills=[dict(id='1',orderId='101',symbol=self.g['symbol'],side='SELL',positionSide='BOTH',
                         qty='2',price=str(self.bo['result']['price']),commission='.1',commissionAsset='USDT',time=self.g['opened_ms']+1),
                    dict(id='2',orderId='102',symbol=self.g['symbol'],side='BUY',positionSide='BOTH',
                         qty='2',price='4303',commission='.2',commissionAsset='USDT',time=self.at)]
        self.deals=[dict(ticket=11,order=1001,position_id=900,entry=0,type=0,magic=self.c['execution']['magic'],
                         comment=self.mo['id'],volume=.02,price=self.mo['result']['price'],commission=-.12,fee=0,swap=0,time_msc=self.g['opened_ms']+1),
                    dict(ticket=12,order=1002,position_id=900,entry=1,type=1,magic=0,
                         comment='manual close',volume=.02,price=4301,commission=-.13,fee=-.01,swap=-.4,time_msc=self.at)]
        self.mt5=dict(account=dict(account=self.c['mt5']['account'],server=self.c['mt5']['server']),positions=[],orders=[])
        self.terminal=Mock();self.factory=Mock(return_value=self.terminal)
        self.terminal.call.side_effect=lambda command,**kwargs:copy.deepcopy(self.mt5 if command=='snapshot' else self.deals)
        self.client.trade_history.side_effect=lambda *args:copy.deepcopy(self.fills)
        self.monitor=ExternalCloseMonitor(self.r,self.client,self.factory,start=False);self.r.external_monitor=self.monitor

    def mt_position(self,lots=.02):
        return dict(ticket='800',identifier='900',symbol=self.g['mt5_symbol'],lots=lots,side=0,
                    magic=self.c['execution']['magic'],comment=self.mo['id'],swap=-.2)

    def b_position(self,qty=-2,side='BOTH'):
        return dict(symbol=self.g['symbol'],positionSide=side,positionAmt=str(qty))

    def external(self):return [o for o in self.e.state['orders'] if o.get('source')=='external']

    def test_old_unknown_schedule_is_owned_by_engine_without_duplicate_monitor_queries(self):
        self.bo['result']=dict(status='unknown',qty=0,price=0,error_code='ORDER_LOOKUP_EMPTY')
        self.bo['reconcile']=dict(background=True,interval_ms=60000,next_ms=int(time.time()*1000)+60000)
        self.e.state.update(enabled=False,recovery=True)
        self.monitor.step();self.monitor.step()
        self.client.query.assert_not_called();self.terminal.call.assert_not_called()
        self.assertEqual(self.bo['result']['status'],'unknown')
        self.assertIsNone(self.r.external_close_status)
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called()

    def test_terminal_zero_fill_is_automatically_reconciled_without_manual_confirmation(self):
        self.e.state['orders']=[self.bo]
        self.bo['result']=dict(status='unknown',qty=0,price=0)
        self.bo['initial_result']=dict(status='unknown',qty=0,price=0)
        self.g.update(status='unwinding');self.e.state.update(enabled=False,recovery=True)
        self.client.query.return_value=dict(status='done',qty=0,price=0)
        self.client.query.side_effect=None
        self.monitor.step()
        self.assertEqual(self.bo['result']['status'],'done')
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertTrue(self.r.reconciled)
        self.assertFalse(self.e.state['recovery']);self.assertFalse(self.e.state['enabled'])
        self.assertNotIn('flat_archive',self.g)
        self.assertEqual(self.external(),[])
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called()

    def test_manual_both_flat_is_durable_actual_and_never_submits(self):
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertEqual(len(self.external()),2)
        self.assertFalse(self.e.state['enabled']);self.assertFalse(self.e.state['recovery']);self.assertTrue(self.r.reconciled)
        self.assertGreaterEqual(self.g['closed_ms'],self.at);self.assertAlmostEqual(self.g['exit'],2)
        self.assertEqual(self.e.amounts(self.g),dict(mt5=0,binance=0))
        self.assertEqual(self.store.load()['groups'][0]['status'],'closed')
        self.assertAlmostEqual(sum(o['result']['fee'] for o in self.external()),.34)
        for o in self.external():
            self.assertEqual(o['result']['platform_time_ms'],self.at)
            self.assertNotIn('dispatch_ms',o);self.assertNotIn('request_ms',o['result']);self.assertNotIn('signal_spread',o)
        self.assertNotIn('execution_close',self.g)
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called()
        self.assertEqual([x[0][0] for x in self.terminal.call.call_args_list],['snapshot','external_history','snapshot'])

    def test_matching_positions_do_not_fetch_histories_or_pause_trading(self):
        self.client.positions.return_value=[self.b_position()];self.mt5['positions']=[self.mt_position()]
        for order in self.e.state['orders']: order['result']['fee_verified']=True
        self.monitor.step()
        self.client.trade_history.assert_not_called();self.client.query.assert_not_called()
        self.assertTrue(self.e.state['enabled']);self.assertFalse(self.e.state['recovery'])
        self.assertEqual(self.terminal.call.call_args.args,('snapshot',))

    def test_stable_opening_fees_are_verified_read_only_one_order_per_pass(self):
        self.client.positions.return_value=[self.b_position()];self.mt5['positions']=[self.mt_position()]
        self.client.trades.return_value=[self.fills[0]]
        self.terminal.call.side_effect=lambda command,**kwargs:copy.deepcopy(
            self.mt5 if command=='snapshot' else {**self.mo['result'],'fee':.12})
        self.monitor.step()
        self.assertTrue(self.bo['result']['fee_verified']);self.assertFalse(self.mo['result'].get('fee_verified',False))
        self.monitor.step()
        self.assertTrue(self.mo['result']['fee_verified']);self.assertTrue(self.g['valuation']['fees_verified'])
        self.assertAlmostEqual(self.g['valuation']['fees'],.22)
        self.assertTrue(self.e.state['enabled']);self.assertFalse(self.e.state['recovery'])
        self.assertTrue(self.store.load()['orders'][0]['result']['fee_verified'])
        self.assertFalse(self.g.get('costs_verified',False))  # Exit and funding remain separate.
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called();self.client.cancel.assert_not_called()
        self.r.terminal=Mock();self.r.binance=Mock()
        self.monitor.step();self.r.terminal.call.assert_not_called();self.r.binance.trades.assert_not_called()
        self.client.trades.assert_called_once()

    def test_fee_history_failure_keeps_estimate_and_does_not_pause_or_retry_each_scan(self):
        self.client.positions.return_value=[self.b_position()];self.mt5['positions']=[self.mt_position()]
        self.mo['result']['fee_verified']=True
        self.client.trades.return_value=[]
        previous=copy.deepcopy(self.bo['result'])
        self.monitor.step();self.monitor.step()
        self.assertEqual(self.bo['result'],previous);self.client.trades.assert_called_once()
        self.assertTrue(self.e.state['enabled']);self.assertFalse(self.e.state['recovery'])

    def test_fee_result_discarded_if_close_requested_during_network_read(self):
        self.client.positions.return_value=[self.b_position()];self.mt5['positions']=[self.mt_position()]
        def trades(*args):
            self.e.request_close(self.g['id'])
            return [self.fills[0]]
        self.client.trades.side_effect=trades
        self.monitor.step()
        self.assertEqual(self.g['status'],'closing')
        self.assertNotIn('fee_verified',self.bo['result'])
        self.broker.submit.assert_not_called()

    def test_fee_read_does_not_hold_the_execution_lock(self):
        self.client.positions.return_value=[self.b_position()];self.mt5['positions']=[self.mt_position()]
        acquired=[]
        def trades(*args):
            def probe():
                ok=self.r.lock.acquire(timeout=.1);acquired.append(ok)
                if ok: self.r.lock.release()
            thread=threading.Thread(target=probe);thread.start();thread.join()
            return [self.fills[0]]
        self.client.trades.side_effect=trades
        self.monitor.step();self.assertEqual(acquired,[True])

    def test_fee_publish_never_waits_for_execution_lock(self):
        token=fingerprint(self.e.state);held=threading.Event();release=threading.Event()
        def holder():
            with self.r.lock: held.set();release.wait(1)
        thread=threading.Thread(target=holder);thread.start();held.wait(1)
        try: self.assertFalse(self.r._opening_fee_publish(self.monitor,token,self.bo['id'],.1))
        finally: release.set();thread.join()
        self.assertNotIn('fee_verified',self.bo['result'])

    def test_verified_opening_costs_update_the_net_profit_exit_decision(self):
        self.g['costs']['binance_taker_percent']=.05
        self.g['parameters'].update(require_net_profit=True,min_net_profit_usd=0,exit_mode='group')
        q=quote(self.c,bid=4302.6,ask=4302.7)
        self.r.quote=q
        self.e.tick(self.c,self.plan,q)
        self.assertEqual(self.g['status'],'open');self.assertLess(self.g['valuation']['net'],0)
        self.client.positions.return_value=[self.b_position()];self.mt5['positions']=[self.mt_position()]
        self.client.trades.return_value=[self.fills[0]]
        self.terminal.call.side_effect=lambda command,**kwargs:copy.deepcopy(
            self.mt5 if command=='snapshot' else {**self.mo['result'],'fee':.12})
        self.monitor.step();self.monitor.step()
        self.assertGreater(self.g['valuation']['net'],0)
        self.broker.submit.assert_not_called()  # Observer only updated fees.
        self.e.tick(self.c,self.plan,q)
        self.assertEqual(self.g['status'],'closed')

    def test_failed_fee_commit_restores_previous_values(self):
        previous=copy.deepcopy(self.bo['result']);valuation=copy.deepcopy(self.g.get('valuation'))
        with patch.object(self.e,'save',side_effect=OSError('disk unavailable')):
            self.assertFalse(self.r._opening_fee_publish(self.monitor,fingerprint(self.e.state),self.bo['id'],.1))
        self.assertEqual(self.bo['result'],previous);self.assertEqual(self.g.get('valuation'),valuation)

    def test_hedge_short_manual_close_and_split_fills_preserve_actual_price_and_fee(self):
        self.client.refresh_position_mode.return_value='hedge'
        for f in self.fills:f['positionSide']='SHORT'
        self.fills[1].update(qty='1',price='4302',commission='.1')
        self.fills.append(dict(self.fills[1],id='3',price='4304'))
        self.monitor.step();self.assertEqual(self.g['status'],'closed')
        b=next(o for o in self.external() if o['leg']=='binance')
        self.assertEqual(b['result']['price'],4303);self.assertEqual(b['external_deal_ids'],['2','3'])
        self.assertEqual(b['result']['fee'],.2)

    def test_broker_clock_offsets_preserve_raw_times_without_changing_ownership_or_confirmation_time(self):
        local=int(time.time()*1000)
        for sign in (-1,1):
            with self.subTest(offset=sign*7200000):
                from external_closes import propose
                deals=copy.deepcopy(self.deals)
                for d in deals:d['time_msc']+=sign*7200000
                proposals,errors=propose(self.e.state,self.c,'one_way',[],self.mt5,self.fills,deals,self.client.commissions_usdt)
                self.assertEqual(errors,[])
                mt=next(o for o in proposals if o['leg']=='mt5')
                self.assertEqual(mt['result']['platform_time_ms'],self.at+sign*7200000)
        self.deals[1]['time_msc']+=7200000
        self.monitor.step();self.assertLess(self.g['closed_ms'],local+10000)

    def test_opposite_direction_or_extra_program_position_blocks_backfill(self):
        self.client.positions.return_value=[self.b_position(2)]
        self.monitor.step();self.assertEqual(self.external(),[]);self.assertFalse(self.r.reconciled)
        self.client.positions.return_value=[]
        self.mt5['positions']=[dict(self.mt_position(),ticket='foreign',identifier='foreign')]
        self.monitor.step();self.assertEqual(self.external(),[])

    def test_original_zero_fill_order_is_never_relabeled_as_manual(self):
        self.e.state['orders'].append(dict(id='prior-program-close',group=self.g['id'],leg='binance',action='close',
                                           result=dict(status='done',qty=0,price=0,ticket='102')))
        self.monitor.step();self.assertFalse(any(o['leg']=='binance' for o in self.external()))

    def test_one_leg_manual_close_keeps_residual_and_blocks_automatic_trading(self):
        self.client.positions.return_value=[self.b_position()]
        self.fills=self.fills[:1]
        self.monitor.step()
        self.assertEqual(self.g['status'],'attention');self.assertEqual(len(self.external()),1)
        self.assertEqual(self.e.amounts(self.g),dict(mt5=0,binance=2))
        self.assertTrue(self.e.state['recovery']);self.assertFalse(self.r.reconciled)
        self.e.tick(self.c,self.plan,quote(self.c,bid=4303,ask=4303.1))
        self.broker.submit.assert_not_called();self.assertIn('剩余仓位',self.r.external_close_status['message'])

    def test_explicit_reconciliation_then_user_close_sends_only_the_remaining_leg(self):
        self.client.positions.return_value=[self.b_position()];self.monitor.step()
        self.r.binance=self.client;self.client.position_mode='one_way';self.r.terminal=self.terminal
        self.r.snapshot=Mock(return_value={})
        self.r.reconcile();self.assertTrue(self.r.reconciled);self.assertFalse(self.e.state['recovery'])
        self.e.request_close(self.g['id']);self.e.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(self.g['status'],'closed')
        self.assertEqual([c.args[0]['leg'] for c in self.broker.submit.call_args_list],['binance'])

    def test_binance_partial_manual_close_keeps_mt5_and_remaining_swap(self):
        self.client.positions.return_value=[self.b_position(-1)];self.mt5['positions']=[self.mt_position()]
        self.deals=self.deals[:1];self.fills[1].update(qty='1',commission='.1')
        self.monitor.step()
        self.assertEqual(self.e.amounts(self.g),dict(binance=1,mt5=2));self.assertEqual(self.g['status'],'attention')
        self.assertEqual([o['leg'] for o in self.external()],['binance'])
        self.assertAlmostEqual(self.g['live_mt5_swap_usd'],-.2)

    def test_partial_mt5_then_remaining_platform_closes_is_idempotent(self):
        self.client.positions.return_value=[self.b_position()];self.mt5['positions']=[self.mt_position(.01)]
        self.deals[1]['volume']=.01;self.fills=self.fills[:1]
        self.monitor.step();self.assertEqual(self.e.amounts(self.g),dict(mt5=1,binance=2))
        self.monitor.step();self.assertEqual(len(self.external()),1)
        self.client.positions.return_value=[];self.mt5['positions']=[]
        self.deals.append(dict(self.deals[1],ticket=13,order=1003,time_msc=self.at+100))
        self.fills.append(dict(id='2',orderId='102',symbol=self.g['symbol'],side='BUY',positionSide='BOTH',qty='2',price='4303',commission='.2',commissionAsset='USDT',time=self.at+100))
        self.monitor.step();self.assertEqual(self.g['status'],'closed');self.assertEqual(len(self.external()),3)
        count=len(self.e.state['orders']);self.monitor.step();self.assertEqual(len(self.e.state['orders']),count)

    def test_delayed_history_never_invents_fills_then_recovers(self):
        deals,fills=self.deals,self.fills;self.deals=[];self.fills=[]
        self.monitor.step();self.assertEqual(self.external(),[]);self.assertTrue(self.e.state['recovery'])
        self.assertEqual(self.e.amounts(self.g),dict(mt5=2,binance=2))
        self.deals=deals;self.fills=fills;self.monitor.history_retry_at=0
        self.monitor.step();self.assertEqual(self.g['status'],'closed')

    def test_missing_history_uses_backoff_without_repeating_expensive_queries(self):
        self.deals=[];self.fills=[];self.monitor.step()
        count=self.client.trade_history.call_count
        native_count=sum(c.args[0]=='external_history' for c in self.terminal.call.call_args_list)
        self.monitor.step()
        self.assertEqual(self.client.trade_history.call_count,count)
        self.assertEqual(sum(c.args[0]=='external_history' for c in self.terminal.call.call_args_list),native_count)
        self.assertIn('稍后重试',self.r.external_close_status['message'])

    def test_history_backoff_keeps_specific_recovery_reason_visible(self):
        self.deals=[];self.fills=[];self.monitor.step()
        self.assertIn('MT5 原开仓成交历史尚未完整返回',self.r.external_close_status['message'])
        self.monitor.step()
        self.assertIn('MT5 原开仓成交历史尚未完整返回',self.r.external_close_status['message'])
        self.assertIn('稍后重试',self.r.external_close_status['message'])
        self.assertFalse(self.e.state['enabled']);self.assertFalse(self.r.reconciled)

    def lighter_partial_manual_flat(self,fee_changes=None):
        from lighter_broker import Lighter
        self.c['pair']=dict(type='exchange_mt5',exchange='lighter',short_symbol='XAU')
        self.c['symbol']='XAU';self.c['lighter']=dict(account_index=123)
        self.g.update(key=pair_key(self.c),symbol='XAU',pair=copy.deepcopy(self.c['pair']))
        self.bo['symbol']='XAU'
        program=copy.deepcopy(self.bo)
        program.update(id='partial-program-close',action='close',requested=2)
        program['result'].update(qty=1.7338,price=4303,ticket='102')
        self.e.state['orders'].append(program)
        client=Lighter(dict(account_index=123));client.spec=Mock(return_value=dict(market_id=92))
        base=dict(market_id=92,ask_account_id=123,bid_account_id=42,is_maker_ask=False,
            ask_id=101,bid_id=1,size='2',price=str(self.bo['result']['price']),
            timestamp=(self.g['opened_ms']+1)//1000,taker_fee=0,integrator_taker_fee=0)
        rows=[dict(base,trade_id=1),
            dict(base,trade_id=2,ask_account_id=42,bid_account_id=123,is_maker_ask=True,
                bid_id=102,size='1.7338',price='4303',timestamp=(self.at-1000)//1000),
            dict(base,trade_id=3,ask_account_id=42,bid_account_id=123,is_maker_ask=True,
                bid_id=103,size='.2662',price='4304',timestamp=self.at//1000)]
        if fee_changes:
            rows=[dict(row,**fee_changes) for row in rows]
            self.g['costs']['binance_taker_percent']=.05
        session=Mock();session.call.side_effect=lambda value:value;session.pages.return_value=rows
        client.sdk=Mock(return_value=session)
        self.client.trade_history.side_effect=client.trade_history
        self.client.commissions_usdt.side_effect=client.commissions_usdt
        self.e.state.update(enabled=False,recovery=True);self.r.reconciled=False
        self.g['status']='attention'
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertTrue(self.r.reconciled)
        self.assertEqual(self.e.amounts(self.g),dict(binance=0,mt5=0))
        self.assertFalse(self.e.state['enabled']);self.assertFalse(self.e.state['recovery'])
        recovered=next(o for o in self.external() if o['leg']=='binance')
        self.assertAlmostEqual(recovered['result']['qty'],.2662)
        self.assertEqual(recovered['result']['price'],4304)
        self.assertEqual(recovered['result']['platform_time_ms'],self.at//1000*1000)
        self.assertEqual(self.store.load()['groups'][0]['status'],'closed')
        session.pages.assert_called_once()
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called();self.client.cancel.assert_not_called()
        return client,rows,recovered

    def test_lighter_partial_program_close_then_manual_flat_uses_real_history(self):
        self.lighter_partial_manual_flat()

    def test_lighter_missing_fee_fields_do_not_block_proven_flat_positions(self):
        client,rows,recovered=self.lighter_partial_manual_flat(dict(taker_fee=None,integrator_taker_fee=None))
        self.assertNotIn('fee',recovered['result']);self.assertFalse(recovered['result']['fee_verified'])
        self.assertEqual(recovered['result']['fee_pending_reason'],'FEE_FIELDS_MISSING')
        self.assertFalse(self.g['valuation']['fees_verified']);self.assertTrue(self.g['valuation']['estimated'])
        self.assertGreater(self.g['valuation']['fees'],0)
        report=build_report(self.e.state,self.store.events())
        result=next(o['result'] for o in report['orders'] if o['source']=='external' and o['leg']=='binance')
        self.assertEqual(result['fee_pending_reason'],'FEE_FIELDS_MISSING');self.assertNotIn('fee',result)

    def test_lighter_unknown_fee_units_do_not_block_proven_flat_positions_or_claim_zero(self):
        _,_,recovered=self.lighter_partial_manual_flat(dict(taker_fee=5))
        self.assertNotIn('fee',recovered['result']);self.assertFalse(recovered['result']['fee_verified'])
        self.assertEqual(recovered['result']['fee_pending_reason'],'FEE_UNITS_UNVERIFIED')
        self.assertFalse(self.g.get('costs_verified',False));self.assertGreater(self.g['valuation']['fees'],0)

    def test_missing_lighter_fees_do_not_relax_position_quantity_proof(self):
        self.c['pair']=dict(type='exchange_mt5',exchange='lighter')
        self.g['key']=pair_key(self.c)
        for row in self.fills:row.update(commission=None,commission_status='missing',commissionAsset='USDC')
        self.fills[1]['qty']='1.9'
        self.monitor.step()
        self.assertFalse(any(o['leg']=='binance' for o in self.external()))
        self.assertFalse(self.r.reconciled);self.assertTrue(self.e.state['recovery']);self.assertFalse(self.e.state['enabled'])
        self.assertIn('Lighter平仓历史与剩余持仓尚未一致',self.r.external_close_status['message'])
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called()

    def test_invalid_fill_number_identifies_field_without_duplicate_errors(self):
        self.fills[1]['price']='NaN'
        self.monitor.step()
        self.assertEqual(self.r.external_close_status['message'].count('无效币安成交价格'),1)
        self.assertFalse(self.r.reconciled);self.assertFalse(self.e.state['enabled'])

    def test_lighter_pending_manual_fee_retries_exact_fills_without_changing_flatness(self):
        client,rows,recovered=self.lighter_partial_manual_flat(dict(taker_fee=None))
        self.r.binance=self.client;self.r.terminal=self.terminal;self.client.income.return_value=[]
        self.client.trades.side_effect=lambda symbol,ticket:[r for r in client.normalized_trades(symbol,rows) if r['orderId']==ticket]
        self.r._verify_closed_costs()
        self.assertFalse(self.g.get('costs_verified',False));self.assertEqual(self.g['status'],'closed')
        self.assertTrue(self.r.reconciled);self.assertFalse(self.e.state['recovery'])
        known=[dict(row,taker_fee=0,integrator_taker_fee=0) for row in rows]
        normal=client.normalized_trades(self.g['symbol'],known)
        for change in (dict(id='foreign-fill'),dict(orderId='foreign-order'),dict(qty='.1'),
                       dict(price='4305'),dict(side='SELL'),dict(symbol='OTHER')):
            self.client.trades.side_effect=lambda symbol,ticket,change=change:[
                dict(r,**change) if ticket=='103' else r for r in normal if r['orderId']==ticket]
            self.g['cost_check_ms']=0;self.r._verify_closed_costs()
            self.assertFalse(self.g.get('costs_verified',False));self.assertNotIn('fee',recovered['result'])
        self.client.trades.side_effect=lambda symbol,ticket:[r for r in normal if r['orderId']==ticket]
        self.g['cost_check_ms']=0;self.r._verify_closed_costs()
        self.assertTrue(self.g['costs_verified']);self.assertEqual(recovered['result']['fee'],0)
        self.assertTrue(recovered['result']['fee_verified']);self.assertNotIn('fee_pending_reason',recovered['result'])
        self.assertEqual(self.g['status'],'closed');self.assertFalse(self.e.state['enabled'])
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called()

    def test_wrong_mt5_account_or_open_order_never_backfills(self):
        self.mt5['account']['account']='different'
        self.monitor.step();self.assertEqual(self.external(),[]);self.assertFalse(self.e.state['enabled'])
        self.mt5['account']['account']=self.c['mt5']['account'];self.client.open_orders.return_value=[dict(orderId='pending')]
        self.monitor.step();self.assertEqual(self.external(),[]);self.client.trade_history.assert_not_called()

    def test_unknown_binance_client_id_cannot_use_another_accounts_fills(self):
        self.client.query.return_value=dict(status='unknown',qty=0,price=0);self.client.query.side_effect=None
        self.monitor.step()
        self.assertEqual([o['leg'] for o in self.external()],['mt5']);self.assertEqual(self.g['status'],'attention')
        self.assertFalse(self.r.reconciled);self.assertIn('归属',self.r.external_close_status['message'])

    def test_foreign_mt5_history_with_same_manual_comment_is_ignored(self):
        self.deals[1]['position_id']=999
        self.monitor.step();self.assertFalse(any(o['leg']=='mt5' for o in self.external()))
        self.assertEqual(self.e.amounts(self.g)['mt5'],2)

    def test_foreign_or_duplicate_history_does_not_get_fabricated_into_profit(self):
        self.fills.append(dict(self.fills[1],id='3',side='SELL'))
        self.deals.append(copy.deepcopy(self.deals[1]))
        self.monitor.step();self.assertEqual(self.external(),[]);self.assertEqual(self.g['status'],'open')

    def test_multi_group_binance_manual_close_is_never_arbitrarily_distributed(self):
        other=copy.deepcopy(self.g);other.update(id='other',status='open');self.e.state['groups'].append(other)
        bo=copy.deepcopy(self.bo);bo.update(id='other-b',group='other');bo['result']['ticket']='103'
        mo=copy.deepcopy(self.mo);mo.update(id='other-m',group='other');mo['result'].update(ticket='2001',position='1800',position_identifier='1900')
        self.e.state['orders'].extend([bo,mo])
        self.mt5['positions']=[dict(self.mt_position(),ticket='1800',identifier='1900',comment='other-m')]
        self.deals.append(dict(self.deals[0],ticket=21,order=2001,position_id=1900,comment='other-m'))
        self.monitor.step()
        self.assertEqual([o['leg'] for o in self.external()],['mt5'])
        self.assertIn('无法唯一归属',self.r.external_close_status['message']);self.assertTrue(self.e.state['recovery'])

    def test_restart_reuses_deal_ids_and_recovers_remaining_records(self):
        self.client.positions.return_value=[self.b_position()];self.monitor.step()
        self.e=Engine(self.store,self.broker);self.r.engine=self.e;self.g=self.e.active()[0]
        self.client.positions.return_value=[]
        self.monitor.step();self.assertEqual(self.g['status'],'closed');self.assertEqual(len(self.external()),2)

    def test_racing_local_execution_discards_observation(self):
        calls=0
        def positions(*args):
            nonlocal calls
            calls+=1
            if calls==2:self.bo['result']['qty']=1.9
            return []
        self.client.positions.side_effect=positions
        self.monitor.step();self.assertEqual(self.external(),[]);self.assertTrue(self.e.state['recovery'])

    def test_racing_platform_execution_waits_for_stable_snapshot(self):
        self.client.positions.side_effect=[[],[self.b_position(-1)]]
        self.monitor.step();self.assertEqual(self.external(),[]);self.assertIn('仍在变化',self.r.external_close_status['message'])

    def test_execution_lock_skips_all_network_reads(self):
        acquired=threading.Event();release=threading.Event()
        def hold():
            with self.r.lock:acquired.set();release.wait(2)
        thread=threading.Thread(target=hold);thread.start();acquired.wait(1)
        try:self.monitor.step();self.factory.assert_not_called();self.client.positions.assert_not_called()
        finally:release.set();thread.join()

    def test_unknown_original_order_uses_only_read_queries_and_keeps_recovery(self):
        self.bo['result']['status']='unknown'
        self.monitor.step()
        self.client.query.assert_called_once();self.client.positions.assert_not_called()
        self.client.trade_history.assert_not_called();self.terminal.call.assert_not_called()
        self.assertEqual(self.external(),[]);self.assertFalse(self.r.reconciled)
        self.assertTrue(self.g['external_attention']);self.assertTrue(self.e.state['recovery'])
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called();self.client.cancel.assert_not_called()

    def test_restarted_unknown_open_resolves_before_manual_flat_history_backfill(self):
        self.g['status']='unwinding';self.e.state.update(recovery=True,enabled=False);self.r.reconciled=False
        known=copy.deepcopy(self.mo['result']);known.pop('position')
        self.mo['result']=dict(status='unknown',qty=0,price=0,ticket='1001')
        self.terminal.call.side_effect=lambda command,**kwargs:copy.deepcopy(
            known if command=='query' else self.mt5 if command=='snapshot' else self.deals)
        self.monitor.step()
        self.assertEqual(self.mo['result']['status'],'done');self.assertEqual(self.mo['result']['qty'],2)
        self.assertEqual(self.external(),[]);self.assertFalse(self.e.state['enabled'])
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertEqual(len(self.external()),2)
        self.assertEqual(self.e.amounts(self.g),dict(mt5=0,binance=0))
        self.assertTrue(self.r.reconciled);self.assertFalse(self.e.state['recovery']);self.assertFalse(self.e.state['enabled'])
        self.assertEqual(self.mo['result']['position_identifier'],'900');self.assertNotIn('position',self.mo['result'])
        self.broker.submit.assert_not_called();self.client.submit.assert_not_called();self.client.cancel.assert_not_called()
        self.assertEqual([x.args[0] for x in self.terminal.call.call_args_list],['query','snapshot','external_history','snapshot'])

    def test_recovery_statuses_include_settled_unwinding_and_closing(self):
        self.g['status']='closing';self.e.state['recovery']=True;self.r.reconciled=False
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertTrue(self.r.reconciled)
        self.broker.submit.assert_not_called()

    def test_closed_original_position_without_ticket_uses_proven_identifier(self):
        self.mo['result'].pop('position');self.mo['result'].pop('position_identifier')
        self.g['status']='unwinding';self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertEqual(self.mo['result']['position_identifier'],'900')
        self.assertEqual(self.e.amounts(self.g),dict(mt5=0,binance=0))

    def test_missing_mt5_order_ticket_uses_proven_position_identifier(self):
        # Some MT5 acknowledgements persist the immutable position identifier
        # but omit the original order ticket.  Manual close history is still
        # attributable to that position and must unblock a flat account.
        self.mo['result'].pop('ticket')
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed')
        self.assertEqual([o['leg'] for o in self.external()],['mt5','binance'])
        self.assertTrue(self.r.reconciled)

    def test_missing_original_ticket_can_find_unique_owned_partial_position(self):
        self.mo['result'].pop('position');self.mo['result'].pop('position_identifier')
        self.mt5['positions']=[self.mt_position(.01)];self.deals[1]['volume']=.01
        self.monitor.step()
        self.assertEqual(self.mo['result']['position'],'800');self.assertEqual(self.g['status'],'attention')
        self.assertEqual(self.e.mt5_tickets(self.g),{'800':1});self.assertFalse(self.r.reconciled)
        self.broker.submit.assert_not_called()

    def test_rejected_mt5_leg_does_not_block_binance_only_unwind_backfill(self):
        self.mo['result'].update(qty=0,price=0);self.deals=[];self.g['status']='unwinding'
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertEqual([o['leg'] for o in self.external()],['binance'])
        self.assertEqual(self.e.amounts(self.g),dict(mt5=0,binance=0))

    def test_unknown_original_closes_resolve_flat_without_duplicate_external_fills(self):
        self.g['status']='closing';self.e.state.update(enabled=False,recovery=True);self.r.reconciled=False
        for opening in (self.bo,self.mo):
            self.e.state['orders'].append(dict(id='close-'+opening['id'],group=self.g['id'],leg=opening['leg'],
                action='close',requested=2,position=opening['result'].get('position'),
                result=dict(status='unknown',qty=0,price=0)))
        self.client.query.side_effect=lambda o:dict(status='done',qty=2,price=4303,ticket='102')
        self.terminal.call.side_effect=lambda command,**kwargs:copy.deepcopy(
            dict(status='done',qty=2,price=4301,ticket='1002',position='800') if command=='query' else self.mt5)
        self.monitor.step();self.assertEqual(self.g['status'],'closing')
        self.monitor.step()
        self.assertEqual(self.g['status'],'closed');self.assertEqual(self.external(),[])
        self.assertTrue(self.r.reconciled);self.assertFalse(self.e.state['enabled'])
        self.client.trade_history.assert_not_called();self.broker.submit.assert_not_called()
        report=build_report(self.e.state,self.store.events())
        events=[e for e in report['events'] if e['kind'] in ('external_orders_resolved','recovery_flat_confirmed')]
        self.assertEqual(len(events),2)
        self.assertNotIn(self.g['id'],json.dumps(events));self.assertNotIn(self.mo['id'],json.dumps(events))

    def test_retry_bookkeeping_does_not_discard_observation_but_fill_changes_do(self):
        token=fingerprint(self.e.state)
        self.mo['reconcile']=dict(attempts=10,next_ms=1234);self.mo['result']['error']='waiting'
        self.assertEqual(token,fingerprint(self.e.state))
        self.mo['result']['qty']=1
        self.assertFalse(self.r._external_publish(self.monitor,token,'checked',[],[]))

    def test_failed_original_query_never_turns_platform_absence_into_a_fill(self):
        self.bo['result']['status']='unknown';self.client.query.side_effect=ValueError('unavailable')
        self.monitor.step();self.monitor.step()
        self.assertEqual(self.bo['result']['status'],'unknown');self.assertEqual(self.external(),[])
        self.assertNotEqual(self.g['status'],'closed');self.assertFalse(self.r.reconciled)
        self.client.trade_history.assert_not_called();self.broker.submit.assert_not_called()

    def test_recovery_result_commit_failure_rolls_back_confirmed_order(self):
        self.bo['result']['status']='unknown';token=fingerprint(self.e.state)
        result=dict(self.bo['result'],status='done')
        with patch.object(self.store,'commit',side_effect=OSError('disk full')):
            with self.assertRaises(OSError):
                self.r._external_publish(self.monitor,token,'resolved',[dict(id=self.bo['id'],result=result)],[])
        self.assertEqual(self.e.state['orders'][0]['result']['status'],'unknown')
        self.assertTrue(self.e.state['recovery']);self.assertFalse(self.e.state['enabled']);self.assertFalse(self.r.reconciled)

    def test_stopped_or_disconnected_observer_rejects_late_results(self):
        token=fingerprint(self.e.state);self.r.connected=False
        self.assertFalse(self.r._external_publish(self.monitor,token,'checked',[],[]))
        self.r.connected=True;self.monitor.close()
        self.assertFalse(self.r._external_publish(self.monitor,token,'checked',[],[]))

    def test_explicit_reconcile_flat_zero_rows_requests_history_retry(self):
        self.g['status']='unwinding';self.r.binance=self.client;self.client.position_mode='one_way'
        self.r.terminal=self.terminal;self.r.snapshot=Mock(return_value={})
        self.client.positions.return_value=[self.b_position(0)]
        self.monitor.history_retry_at=time.monotonic()+60
        with self.assertRaisesRegex(ValueError,'双边平台当前空仓'):
            self.r.reconcile()
        self.assertTrue(self.monitor.retry_requested.is_set())
        self.monitor.step();self.assertEqual(self.g['status'],'closed')
        self.client.trade_history.assert_called_once();self.broker.submit.assert_not_called()

    def test_snapshot_freezes_unverified_group_but_projects_verified_open_group(self):
        self.r.store=self.store;self.r.plan=self.plan;self.r.last_error='';self.r.market_meta={}
        self.r.position_report=None;self.r.entry_preflight=None;self.r.binance=self.client
        self.g['valuation']=self.e.valuation(self.g,self.q)
        previous=copy.deepcopy(self.g['valuation']);self.r.quote=quote(self.c,bid=4310,ask=4310.1)
        self.r.reconciled=False
        with patch('server.load_config',return_value=copy.deepcopy(self.c)):
            pending=self.r.snapshot()['state']['groups'][0]
            self.assertEqual(pending['valuation_status'],'unverified');self.assertEqual(pending['valuation'],previous)
            self.r.reconciled=True
            current=self.r.snapshot()['state']['groups'][0]
            self.assertEqual(current['valuation_status'],'estimate');self.assertNotEqual(current['valuation']['net'],previous['net'])
            for q in (None,dict(self.q,key='other-market')):
                self.r.quote=q
                row=self.r.snapshot()['state']['groups'][0]
                self.assertEqual(row['valuation_status'],'unverified');self.assertEqual(row['valuation'],previous)
        self.assertEqual(self.g['valuation'],previous);self.client.positions.assert_not_called();self.broker.submit.assert_not_called()

    def test_append_commit_failure_rolls_back_fills_but_keeps_safety_pause(self):
        token=fingerprint(self.e.state);self.r._external_publish(self.monitor,token,'detected',[],[])
        from external_closes import propose
        proposals,errors=propose(self.e.state,self.c,'one_way',[],self.mt5,self.fills,self.deals,self.client.commissions_usdt)
        with patch.object(self.store,'commit',side_effect=OSError('disk full')):
            with self.assertRaises(OSError):self.r._external_publish(self.monitor,token,'backfill',proposals,errors)
        self.assertEqual(self.external(),[]);self.assertTrue(self.e.state['recovery']);self.assertFalse(self.e.state['enabled'])

    def test_fee_verification_uses_exact_external_fees_and_swap_without_new_external_history(self):
        self.monitor.step()
        self.r.binance=Mock();self.r.binance.trades.return_value=[dict(qty='2',commission='.1')]
        self.r.binance.commissions_usdt.side_effect=self.client.commissions_usdt.side_effect
        self.r.binance.income.return_value=[];self.r.terminal=Mock();self.r.terminal.call.return_value=[self.deals[0]]
        self.r._verify_closed_costs()
        self.assertTrue(self.g['costs_verified']);self.assertAlmostEqual(self.g['valuation']['fees'],.56)
        self.assertAlmostEqual(self.g['mt5_swap_usd'],-.4)
        self.r.binance.trades.assert_called_once_with(self.g['symbol'],'101')
        self.assertEqual(self.r.terminal.call.call_args.args,('history',))

    def test_diagnostics_mark_external_source_without_leaking_deal_or_position_ids(self):
        self.monitor.step();report=build_report(self.e.state,self.store.events())
        rows=[o for o in report['orders'] if o['source']=='external'];self.assertEqual(len(rows),2)
        for o in rows:
            self.assertEqual(o['result']['platform_time_ms'],self.at)
            self.assertNotIn('external_deal_ids',o);self.assertNotIn('ticket',o['result']);self.assertNotIn('position',o)
            self.assertNotIn('dispatch_ms',o)
        self.assertTrue(any(e['kind']=='external_close_backfilled' for e in report['events']))


    def force_mt5(self):
        self.deals[1]['reason']=6
        self.client.positions.return_value=[self.b_position()]
        self.fills=self.fills[:1]

    def test_confirmed_stopout_arms_then_execution_closes_only_remaining_leg(self):
        self.force_mt5();self.r.market_wake=threading.Event()
        self.g['parameters'].update(require_net_profit=True,min_net_profit_usd=10000)
        self.monitor.step()
        self.assertEqual(self.g['status'],'unwinding');self.assertTrue(self.r.reconciled)
        self.assertFalse(self.e.state['recovery']);self.assertFalse(self.e.state['enabled'])
        self.assertTrue(self.r.market_wake.is_set());self.broker.submit.assert_not_called()
        self.assertEqual(self.external()[0]['result']['close_cause']['kind'],'liquidation')
        self.assertEqual(self.store.load()['groups'][0]['status'],'unwinding')
        original=self.broker.submit._mock_wraps
        def submit(order):
            self.assertEqual(self.store.events()[0]['kind'],'order_intent')
            self.assertEqual(order['slippage'],self.g['parameters']['unwind_slippage_usd'])
            return original(order)
        self.broker.submit.side_effect=submit
        self.e.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(self.g['status'],'closed')
        self.assertEqual([(c.args[0]['leg'],c.args[0]['requested']) for c in self.broker.submit.call_args_list],[('binance',2)])
        self.assertFalse(self.e.state['enabled'])
        report=build_report(self.e.state,self.store.events())
        self.assertEqual(report['groups'][0]['reason_code'],'LIQUIDATION')
        self.assertIn('armed_ms',report['groups'][0]['liquidation_recovery'])
        self.assertIn('liquidation_protection_armed',[e['kind'] for e in report['events']])

    def test_manual_stoploss_takeprofit_and_missing_reason_never_arm(self):
        for reason in (0,1,2,3,4,5,None,True,6.0,'6'):
            with self.subTest(reason=reason):
                from close_cause import mt5_cause
                self.assertNotEqual(mt5_cause([dict(reason=reason)])['kind'],'liquidation')
        self.force_mt5();self.deals[1]['reason']=4;self.deals[1]['comment']='so 40%'
        self.monitor.step();self.assertEqual(self.g['status'],'attention')
        self.assertTrue(self.e.state['recovery']);self.broker.submit.assert_not_called()

    def test_old_external_fill_is_enriched_without_duplicate_and_can_arm(self):
        self.force_mt5();self.deals[1].pop('reason')
        self.monitor.step();order=self.external()[0];order['result'].pop('close_cause')
        previous=copy.deepcopy(order);self.deals[1]['reason']=6
        self.monitor.step()
        self.assertEqual(len(self.external()),1);self.assertEqual(self.external()[0]['id'],previous['id'])
        self.assertEqual(order['result']['qty'],previous['result']['qty'])
        self.assertEqual(self.g['status'],'unwinding');self.assertTrue(self.r.reconciled)

    def test_restart_requires_fresh_proof_and_does_not_rearm_entries(self):
        self.force_mt5();self.monitor.step();attempts=self.g['attempts']=2
        self.e.state['recovery']=True;self.r.reconciled=False
        self.monitor.step()
        self.assertEqual(self.g['status'],'unwinding');self.assertTrue(self.r.reconciled)
        self.assertEqual(self.g['attempts'],attempts);self.assertFalse(self.e.state['enabled'])
        self.e.tick(self.c,self.plan,quote(self.c));self.assertEqual(self.g['status'],'closed')

    def test_partial_forced_close_removes_excess_first_then_finishes_group(self):
        self.force_mt5();self.deals[1]['volume']=.01;self.mt5['positions']=[self.mt_position(.01)]
        self.monitor.step();self.assertEqual(self.g['status'],'unwinding')
        self.e.tick(self.c,self.plan,quote(self.c))
        self.assertEqual([(c.args[0]['leg'],c.args[0]['requested']) for c in self.broker.submit.call_args_list],
                         [('binance',1),('mt5',1),('binance',1)])
        self.assertEqual(self.g['status'],'closed')

    def test_unknown_protective_close_is_queried_without_duplicate_submission(self):
        self.force_mt5();self.monitor.step()
        self.broker.submit.side_effect=lambda o:dict(status='unknown',qty=0,price=0)
        self.broker.query.side_effect=lambda o:dict(status='unknown',qty=0,price=0)
        self.e.tick(self.c,self.plan,quote(self.c));self.e.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(self.broker.submit.call_count,1)
        self.assertEqual(self.e.amounts(self.g),dict(binance=2,mt5=0))

    def test_protective_retry_limit_is_not_reset_or_automatically_rearmed(self):
        self.force_mt5();self.monitor.step();self.g['attempts']=self.g['retry_limit']
        self.e.tick(self.c,self.plan,quote(self.c));self.assertEqual(self.g['status'],'attention')
        self.e.state['recovery']=True;self.r.reconciled=False
        self.monitor.step();self.assertEqual(self.g['status'],'attention')
        self.assertFalse(self.r.reconciled);self.broker.submit.assert_not_called()

    def test_stopout_with_unknown_binance_ownership_stays_blocked(self):
        self.force_mt5();self.client.query.side_effect=lambda o:dict(status='unknown',qty=0,price=0)
        self.monitor.step()
        self.assertEqual(self.g['status'],'attention');self.assertFalse(self.r.reconciled)
        self.e.tick(self.c,self.plan,quote(self.c));self.broker.submit.assert_not_called()

    def test_stale_snapshot_and_pending_orders_cannot_authorize_protection(self):
        self.force_mt5();self.monitor.step()
        from external_closes import protective_targets
        proof=dict(mode='one_way',positions=[self.b_position()],open_orders=[],checked_monotonic=time.monotonic()-6)
        self.assertEqual(protective_targets(self.e.state,self.c,proof,self.mt5,[]),[])
        proof.update(checked_monotonic=time.monotonic(),open_orders=[dict(id='pending')])
        self.assertEqual(protective_targets(self.e.state,self.c,proof,self.mt5,[]),[])
        proof.update(open_orders=[],positions=[self.b_position(-1)])
        self.assertEqual(protective_targets(self.e.state,self.c,proof,self.mt5,[]),[])
        proof.update(positions=[self.b_position()])
        self.assertEqual(protective_targets(self.e.state,self.c,proof,self.mt5,['history incomplete']),[])

    def test_arm_commit_failure_keeps_pause_and_never_submits(self):
        self.force_mt5();save=self.e.save
        def fail(kind,data=None):
            if kind=='liquidation_protection_armed': raise OSError('disk unavailable')
            return save(kind,data)
        with patch.object(self.e,'save',side_effect=fail):self.monitor.step()
        self.assertFalse(self.r.reconciled);self.assertTrue(self.e.state['recovery'])
        self.assertFalse(self.e.state['enabled']);self.assertEqual(self.external(),[])
        self.assertNotIn('liquidation_recovery',self.e.state['groups'][0]);self.broker.submit.assert_not_called()

    def test_binance_confirmed_liquidation_links_only_exact_order(self):
        self.mt5['positions']=[self.mt_position()];self.deals=self.deals[:1]
        forced=dict(orderId=102,symbol=self.g['symbol'],side='BUY',positionSide='BOTH',status='FILLED',executedQty='2',avgPrice='4303')
        self.client.force_orders.return_value=[forced]
        self.monitor.step();self.assertEqual(self.g['status'],'unwinding')
        self.e.tick(self.c,self.plan,quote(self.c))
        self.assertEqual([c.args[0]['leg'] for c in self.broker.submit.call_args_list],['mt5'])
        self.assertEqual(self.g['status'],'closed')
        from close_cause import binance_cause
        external=next(o for o in self.external() if o['leg']=='binance')
        for changes in (dict(orderId=103),dict(positionSide='LONG'),dict(executedQty='1'),dict(avgPrice='4304')):
            self.assertEqual(binance_cause(external,[dict(forced,**changes)],'one_way')['kind'],'unknown')

    def test_cause_export_sanitizes_arbitrary_values_and_preserves_numeric_reason(self):
        self.force_mt5();self.monitor.step();order=self.external()[0]
        secret='DO-NOT-EXPORT-ACCOUNT'
        order['result']['close_cause'].update(comment=secret,account=secret,labels=[secret])
        report=build_report(self.e.state,self.store.events())
        text=json.dumps(report,ensure_ascii=False)
        self.assertNotIn(secret,text);self.assertNotIn(self.g['id'],text)
        cause=next(o['result']['close_cause'] for o in report['orders'] if o['source']=='external')
        self.assertEqual(cause['mt5_reasons'],[6]);self.assertEqual(cause['labels'],['强平 Stop Out'])


class TradeHistoryTests(unittest.TestCase):
    def test_force_orders_uses_signed_liquidation_filter_and_rejects_full_pages(self):
        client=Binance('key','secret');client.request=Mock(return_value=[])
        self.assertEqual(client.force_orders('XAUUSDT',1000,2000),[])
        client.request.assert_called_once_with('/fapi/v1/forceOrders',
            dict(symbol='XAUUSDT',autoCloseType='LIQUIDATION',startTime=1000,endTime=2000,limit=100),signed=True)
        client.request.return_value=[{}]*100
        with self.assertRaisesRegex(ValueError,'不完整'):client.force_orders('XAUUSDT',1000,2000)

    def test_native_external_history_uses_order_and_position_ids_not_local_dates_or_manual_magic(self):
        Deal=namedtuple('Deal','ticket order position_id symbol magic')
        opening=Deal(11,1001,900,'XAUUSD',123);manual=Deal(12,1002,900,'XAUUSD',0)
        mt=SimpleNamespace(history_deals_get=Mock(side_effect=[(opening,),(opening,manual)]))
        result=native_external_history(mt,'XAUUSD',[dict(order_ticket='1001',identifier='900')])
        self.assertEqual([d['magic'] for d in result],[123,0])
        self.assertEqual(mt.history_deals_get.call_args_list[0].kwargs,dict(ticket=1001))
        self.assertEqual(mt.history_deals_get.call_args_list[1].kwargs,dict(position=900))

    def test_native_external_history_rejects_wrong_position_identifier(self):
        Deal=namedtuple('Deal','order position_id symbol')
        mt=SimpleNamespace(history_deals_get=Mock(return_value=(Deal(1001,999,'XAUUSD'),)))
        with self.assertRaises(ValueError):native_external_history(mt,'XAUUSD',[dict(order_ticket=1001,identifier=900)])

    def test_native_external_history_can_query_position_when_order_ticket_missing(self):
        Deal=namedtuple('Deal','ticket order position_id symbol magic entry type comment')
        opening=Deal(11,1001,900,'XAUUSD',123,0,0,'strategy-open')
        closing=Deal(12,1002,900,'XAUUSD',0,1,1,'manual close')
        mt=SimpleNamespace(history_deals_get=Mock(side_effect=[(opening,closing)]))
        result=native_external_history(mt,'XAUUSD',[dict(order_ticket=None,identifier=900)])
        self.assertEqual([d['ticket'] for d in result],[11,12])
        self.assertEqual(mt.history_deals_get.call_args_list[0].kwargs,dict(position=900))

    def test_native_external_history_falls_back_when_ticket_filter_is_unavailable(self):
        Deal=namedtuple('Deal','ticket order position_id symbol magic entry type comment')
        opening=Deal(11,1001,900,'XAUUSD',123,0,0,'strategy-open')
        closing=Deal(12,1002,900,'XAUUSD',0,1,1,'manual close')
        mt=SimpleNamespace(history_deals_get=Mock(side_effect=[None,(opening,closing),(opening,closing)]))
        result=native_external_history(mt,'XAUUSD',[dict(order_ticket=1001,identifier=900)])
        self.assertEqual([d['ticket'] for d in result],[11,12])
        self.assertEqual(mt.history_deals_get.call_args_list[1].kwargs,dict(position=900))

    def test_native_external_history_probe_masks_ids_but_keeps_broker_fields(self):
        Deal=namedtuple('Deal','ticket order position_id symbol magic entry type volume price time_msc commission fee swap comment')
        opening=Deal(11,1001,900,'XAUUSD',123,0,0,.01,4045.2,1000,-.02,0,0,'gp-open')
        closing=Deal(12,1002,900,'XAUUSD',0,1,1,.01,4050.1,2000,-.03,-.01,-.2,'manual')
        mt=SimpleNamespace(history_deals_get=Mock(return_value=(opening,closing)))
        probe=native_external_history_probe(mt,'XAUUSD',[dict(order_ticket=1001,identifier=900,created_ms=1000000)])
        self.assertEqual(probe['row_count'],2)
        self.assertEqual(probe['rows'][0]['position_id'],'P1')
        self.assertIn('entry',probe['fields']);self.assertIn('commission',probe['fields'])
        self.assertNotEqual(probe['rows'][0]['ticket'], '11')

    def test_read_only_native_worker_rejects_order_submission_before_native_calls(self):
        mt=SimpleNamespace(initialize=Mock(return_value=True),shutdown=Mock(),symbol_select=Mock(),order_send=Mock(),
                           symbol_info=Mock(return_value=SimpleNamespace(name='XAUUSD')),
                           account_info=lambda:SimpleNamespace(login=42,server='test'),
                           terminal_info=lambda:SimpleNamespace(connected=True))
        commands=[dict(command='init',settings=dict(account='42',server='test',symbol='XAUUSD'),magic=1,read_only=True),
                  dict(command='query',order={'id':'original-intent'}),dict(command='submit',order={}),dict(command='cancel',order={})]
        output=io.StringIO()
        with patch.dict('sys.modules',MetaTrader5=mt),patch('sys.stdin',io.StringIO('\n'.join(json.dumps(c) for c in commands))),patch('sys.stdout',output),patch('trading_brokers.NativeMT5Fills.query',return_value=dict(status='unknown',qty=0,price=0)) as query:
            worker_main()
        results=[json.loads(line) for line in output.getvalue().splitlines()]
        self.assertTrue(results[0]['ok']);self.assertTrue(results[1]['ok']);query.assert_called_once_with({'id':'original-intent'})
        for row in results[2:]:self.assertFalse(row['ok']);self.assertIn('只允许读取',row['error'])
        mt.order_send.assert_not_called()

    def test_full_pages_are_split_with_no_truncation(self):
        b=Binance.__new__(Binance)
        b.request=Mock(side_effect=[[dict(id=i) for i in range(1000)],[dict(id=1)],[dict(id=2)]])
        self.assertEqual(b.trade_history('XAUUSDT',0,10),[dict(id=1),dict(id=2)])
        self.assertEqual([(c.args[1]['startTime'],c.args[1]['endTime']) for c in b.request.call_args_list],[(0,10),(0,5),(6,10)])

    def test_full_same_millisecond_page_is_explicitly_incomplete(self):
        b=Binance.__new__(Binance);b.request=Mock(return_value=[{}]*1000)
        with self.assertRaises(ValueError):b.trade_history('XAUUSDT',10,10)

    def test_history_range_is_bounded_and_never_calls_order_endpoints(self):
        b=Binance.__new__(Binance);b.request=Mock(return_value=[])
        b.trade_history('XAUUSDT',0,8*86400000)
        self.assertEqual(b.request.call_count,2)
        self.assertTrue(all(c.args[0]=='/fapi/v1/userTrades' for c in b.request.call_args_list))
        with self.assertRaises(ValueError):b.trade_history('XAUUSDT',0,181*86400000)


if __name__=='__main__':unittest.main()
