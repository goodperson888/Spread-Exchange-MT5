import copy
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import _test_runtime
import flat_recovery
from external_closes import ExternalCloseMonitor, fingerprint
from execution_diagnostics import build_report
from trading_config import pair_key
from trading_engine import Engine
from trading_store import Store
from server import TradingRuntime
from test_trading_engine import config


class FlatRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.store=Store(Path(self.tmp.name)/'state.sqlite3');self.addCleanup(self.store.close)
        self.c=config();self.c['execution']['mode']='live'
        self.c['pair']={'type':'exchange_mt5','exchange':'lighter'}
        self.c['lighter']={'account_index':123,'api_key_index':3}
        self.c['mt5'].update(adapter='native',account='456',server='Demo')
        self.engine=Engine(self.store,Mock())
        at=int(time.time()*1000)-3*86400000
        self.g=dict(id='old-group',key=pair_key(self.c),status='unwinding',mode='live',
                    pair=self.c['pair'],opened_ms=at,qty=1,lots=.01,contract=100,
                    reason='ENTRY_WINDOW_EXPIRED',parameters={},valuation={'net':0})
        self.o=dict(id='old-order',group=self.g['id'],leg='binance',action='open',
                    requested=1,created_ms=at,result=dict(status='unknown',qty=0,price=0,error_code='ORDER_LOOKUP_EMPTY'))
        now=int(time.time()*1000)
        self.o['reconcile']=dict(background=True,empty_lookups=3,first_empty_ms=now-30000,last_empty_ms=now,
            last_query=dict(valid=True,error_code='ORDER_LOOKUP_EMPTY'))
        self.engine.state.update(groups=[self.g],orders=[self.o],enabled=False,recovery=True)
        self.b=Mock();self.b.recovery_flat_snapshot.return_value=dict(account_index=123,
            flat=True,no_open_orders=True,no_inflight_sends=True)
        self.mt=Mock();self.mt.call.return_value=dict(account=dict(account='456',server='Demo'),spec={'name':self.c['mt5']['symbol']},
                                                    positions=[],orders=[])
        self.r=SimpleNamespace(config=self.c,connected=True,engine=self.engine,binance=self.b,
            terminal=self.mt,pool=None,reconciled=False,position_report=None)
        self.r._flat_recovery_auto=dict(state='manual_confirmation',checks=2,message='自动核验完成',
            fingerprint=fingerprint(self.engine.state),history_key=flat_recovery.history_key(self.engine.state,self.g),
            connection=(self.b,self.mt),key=pair_key(self.c),observed=time.monotonic())

    def preview(self):return flat_recovery.preview(self.r,{'group':self.g['id']})

    def test_explicit_archive_preserves_unknown_and_requires_subsequent_reconciliation(self):
        old=copy.deepcopy(self.o)
        p=self.preview()
        self.assertEqual(self.g['status'],'unwinding')
        self.assertTrue(self.engine.state['recovery'])
        self.assertIsNone(self.store.load()['groups'][0] if self.store.load()['groups'] else None)
        result=flat_recovery.confirm(self.r,{'preview_id':p['preview_id']})
        self.assertIn('持仓对账',result['message'])
        self.assertEqual(self.engine.active(),[]);self.assertEqual(self.o,old)
        self.assertEqual(self.g['valuation'],{});self.assertNotIn('closed_ms',self.g)
        self.assertEqual(self.g['flat_archive']['previous_reason'],'ENTRY_WINDOW_EXPIRED')
        self.assertFalse(self.engine.state['enabled']);self.assertFalse(self.r.reconciled)
        self.assertEqual(self.b.recovery_flat_snapshot.call_count,2)
        self.assertEqual(self.mt.call.call_count,2)
        self.engine.broker.submit.assert_not_called();self.engine.broker.cancel.assert_not_called()
        saved=self.store.load();self.assertEqual(saved['orders'][0],old)
        restarted=Engine(self.store,Mock())
        self.assertEqual(restarted.active(),[]);self.assertFalse(restarted.state['recovery'])
        self.assertEqual(restarted.state['groups'][0]['valuation'],{})
        report=build_report(saved,self.store.events())
        self.assertEqual(report['groups'][0]['flat_archive']['historical_status'],'unknown')
        self.assertEqual(report['orders'][0]['result']['status'],'unknown')
        self.assertTrue(any(e['kind']=='old_unknown_flat_archived' for e in report['events']))
        self.assertNotIn('123',str(report['groups'][0]['flat_archive']))

    def test_any_current_exposure_missing_fields_or_wrong_account_blocks_both_stages(self):
        bad_exchange=[dict(account_index=999,flat=True,no_open_orders=True,no_inflight_sends=True),
            dict(account_index=123,flat=False,no_open_orders=True,no_inflight_sends=True),
            dict(account_index=123,flat=True,no_open_orders=False,no_inflight_sends=True),
            dict(account_index=123,flat=True,no_open_orders=True,no_inflight_sends=False),{}]
        bad_mt=[dict(account=dict(account='999',server='Demo'),positions=[],orders=[]),
            dict(account=dict(account='456',server='Other'),positions=[],orders=[]),
            dict(account=dict(account='456',server='Demo'),positions=[{'lots':.01}],orders=[]),
            dict(account=dict(account='456',server='Demo'),positions=[],orders=[{'ticket':1}]),
            dict(account=dict(account='456',server='Demo'),positions=[])]
        for stage in ('preview','confirm'):
            for platform,bad in [('exchange',x) for x in bad_exchange]+[('mt5',x) for x in bad_mt]:
                with self.subTest(stage=stage,platform=platform,bad=bad):
                    self.b.recovery_flat_snapshot.return_value=dict(account_index=123,flat=True,no_open_orders=True,no_inflight_sends=True)
                    self.mt.call.return_value=dict(account=dict(account='456',server='Demo'),spec={'name':self.c['mt5']['symbol']},positions=[],orders=[])
                    p=self.preview() if stage=='confirm' else None
                    if platform=='exchange':self.b.recovery_flat_snapshot.return_value=bad
                    else:self.mt.call.return_value=bad
                    with self.assertRaises(ValueError):
                        if stage=='confirm':flat_recovery.confirm(self.r,{'preview_id':p['preview_id']})
                        else:self.preview()
                    self.assertEqual(self.g['status'],'unwinding');self.assertTrue(self.engine.state['recovery'])

    def test_eligibility_rejects_live_entries_known_fills_pending_wrong_binding_and_other_groups(self):
        original=copy.deepcopy(self.engine.state)
        mutations=[lambda:setattr(self.r,'connected',False),
            lambda:self.engine.state.update(enabled=True),
            lambda:self.engine.state['groups'][0].update(key='other'),
            lambda:self.engine.state['groups'][0].update(imported=True),
            lambda:self.engine.state['groups'][0].update(status='open'),
            lambda:self.engine.state['groups'].append(dict(self.g,id='other')),
            lambda:self.engine.state['orders'][0].update(created_ms=int(time.time()*1000)),
            lambda:self.engine.state['orders'][0].update(action='close'),
            lambda:self.engine.state['orders'][0].update(leg='mt5'),
            lambda:self.engine.state['orders'][0]['result'].update(status='pending'),
            lambda:self.engine.state['orders'][0]['result'].update(qty=.1),
            lambda:self.engine.state['orders'][0]['result'].update(price=4000),
            lambda:self.engine.state['orders'][0].update(initial_result={'qty':1,'price':4000}),
            lambda:self.engine._entry_deadlines.update({'old-group':time.monotonic()+1})]
        for mutate in mutations:
            self.engine.state=copy.deepcopy(original);self.r.connected=True;self.engine._entry_deadlines.clear()
            mutate()
            with self.assertRaises(ValueError):self.preview()
            self.assertFalse(flat_recovery.availability(self.r)['eligible'])
        self.b.recovery_flat_snapshot.assert_not_called()

    def test_expired_consumed_changed_connection_or_changed_receipt_invalidates_preview(self):
        for change in ('token','expired','connection','receipt'):
            with self.subTest(change=change):
                p=self.preview();body={'preview_id':p['preview_id']}
                if change=='token':body['preview_id']='wrong'
                elif change=='expired':self.r._flat_recovery_preview['expires']=0
                elif change=='connection':self.r.terminal=Mock()
                else:self.o['result']['price']=1
                with self.assertRaises(ValueError):flat_recovery.confirm(self.r,body)
                self.r.terminal=self.mt;self.o['result']['price']=0
                with self.assertRaises(ValueError):flat_recovery.confirm(self.r,body)
        self.assertEqual(self.g['status'],'unwinding')

    def test_disk_failure_keeps_group_blocked_and_unknown(self):
        p=self.preview()
        with patch.object(self.engine,'save',side_effect=OSError('disk full')):
            with self.assertRaises(OSError):flat_recovery.confirm(self.r,{'preview_id':p['preview_id']})
        self.assertEqual(self.engine.active()[0]['status'],'unwinding')
        self.assertTrue(self.engine.state['recovery']);self.assertFalse(self.r.reconciled)
        self.assertNotIn('flat_archive',self.engine.active()[0])

    def test_normal_reconcile_after_archive_unlocks_without_resending_old_request(self):
        p=self.preview();flat_recovery.confirm(self.r,{'preview_id':p['preview_id']})
        r=TradingRuntime.__new__(TradingRuntime)
        r.config=self.c;r.connected=True;r.reconciled=False;r.engine=self.engine
        r.lock=threading.RLock();r.binance=self.b;r.terminal=self.mt
        r.binance.position_mode='one_way'
        r.binance.positions.return_value=[];r.binance.open_orders.return_value=[]
        r.snapshot=Mock(return_value={'checked':True})
        result=r.reconcile()
        self.assertEqual(result,{'checked':True});self.assertTrue(r.reconciled)
        self.assertFalse(self.engine.state['recovery']);self.assertFalse(self.engine.state['enabled'])
        self.assertEqual(self.engine.state['orders'][0]['result']['status'],'unknown')
        self.engine.broker.query.assert_not_called()
        self.engine.broker.submit.assert_not_called()

    def test_manual_archive_is_hidden_and_rejected_until_auto_checks_finish(self):
        ready=copy.copy(self.r._flat_recovery_auto)
        self.r._flat_recovery_auto=None
        self.assertEqual(flat_recovery.availability(self.r)['state'],'checking_positions')
        with self.assertRaisesRegex(ValueError,'自动核对'):self.preview()
        self.b.recovery_flat_snapshot.assert_not_called()
        self.r._flat_recovery_auto=ready
        for failure in ('empty_count','too_fast','network','stale','rate_limit','new_round'):
            previous=copy.deepcopy(self.o)
            with self.subTest(failure=failure):
                if failure=='empty_count':self.o['reconcile']['empty_lookups']=2
                elif failure=='too_fast':self.o['reconcile']['first_empty_ms']=self.o['reconcile']['last_empty_ms']
                elif failure=='network':self.o['reconcile']['last_query']['error_code']='NETWORK'
                elif failure=='rate_limit':self.o['result']['error_code']='LIGHTER_RATE_LIMIT'
                elif failure=='new_round':self.o['reconcile']['first_empty_ms']-=1
                else:self.o['reconcile']['last_empty_ms']-=200000
                self.assertFalse(flat_recovery.availability(self.r)['eligible'])
                with self.assertRaisesRegex(ValueError,'自动核对'):self.preview()
                self.o.clear();self.o.update(previous)

    def test_local_limit_defers_archive_until_a_fresh_lookup_without_losing_recent_checks(self):
        now=int(time.time()*1000)
        rec=self.o['reconcile'];rec.update(started_ms=self.o['created_ms'],next_ms=0,attempts=8)
        self.engine.broker.query.side_effect=[
            dict(status='unknown',qty=0,price=0,error_code='LIGHTER_RATE_LIMIT',retry_after_ms=500),
            dict(status='unknown',qty=0,price=0,error_code='ORDER_LOOKUP_EMPTY')]
        with patch('trading_engine.stamp',return_value=now) as clock:
            self.engine.resolve(self.g)
            self.assertEqual(rec['next_ms'],now+10000)
            self.assertEqual(rec['empty_lookups'],3)
            self.assertEqual(flat_recovery.availability(self.r)['state'],'waiting_budget')
            with self.assertRaisesRegex(ValueError,'自动核对'):self.preview()
            clock.return_value=now+10000
            with patch('flat_recovery.time.time',return_value=(now+10000)/1000):
                self.engine.resolve(self.g)
                self.assertEqual(rec['empty_lookups'],4)
                self.assertTrue(flat_recovery.availability(self.r)['eligible'])
                self.assertNotIn('retry_after_ms',self.o['result'])
        self.engine.broker.submit.assert_not_called()

    def test_confirm_attempts_normal_reconciliation_and_leaves_entries_paused(self):
        r=TradingRuntime.__new__(TradingRuntime);r.__dict__.update(self.r.__dict__)
        r.lock=threading.RLock();r.snapshot=Mock(return_value={})
        r.binance.position_mode='one_way';r.binance.positions.return_value=[];r.binance.open_orders.return_value=[]
        result=r.confirm_flat_recovery({'preview_id':r.preview_flat_recovery({'group':self.g['id']})['preview_id']})
        self.assertIn('对账已自动通过',result['message'])
        self.assertTrue(r.reconciled);self.assertFalse(r.engine.state['enabled'])
        r.binance.positions.assert_called_once();r.engine.broker.submit.assert_not_called()

    def test_reconcile_failure_after_archive_keeps_archive_and_blocks_restart(self):
        r=TradingRuntime.__new__(TradingRuntime);r.__dict__.update(self.r.__dict__)
        r.lock=threading.RLock();r.snapshot=Mock(return_value={})
        r.binance.positions.side_effect=TimeoutError('network')
        result=r.confirm_flat_recovery({'preview_id':r.preview_flat_recovery({'group':self.g['id']})['preview_id']})
        self.assertIn('自动持仓对账未通过',result['message'])
        self.assertFalse(r.reconciled);self.assertFalse(r.engine.state['enabled'])
        self.assertTrue(self.store.load()['groups'][0]['flat_archive']['user_confirmed'])
        r.engine.broker.submit.assert_not_called()

    def test_background_two_flat_probes_unlock_only_confirmation_without_duplicate_order_queries(self):
        r=TradingRuntime.__new__(TradingRuntime);r.__dict__.update(self.r.__dict__)
        r.lock=threading.RLock();r.stop_event=threading.Event();r._flat_recovery_auto=None
        r.external_close_status=None
        monitor=ExternalCloseMonitor(r,self.b,lambda:self.mt,start=False);r.external_monitor=monitor
        with patch('time.monotonic',return_value=100) as clock:
            monitor.step()
            self.assertEqual(flat_recovery.availability(r)['state'],'checking_positions')
            self.assertEqual(r._flat_recovery_auto['checks'],1)
            clock.return_value=110;monitor.step()
            self.assertEqual(self.b.recovery_flat_snapshot.call_count,1)
            clock.return_value=130;monitor.step()
            self.assertTrue(flat_recovery.availability(r)['eligible'])
            self.assertEqual(r._flat_recovery_auto['checks'],2)
            self.assertEqual(self.b.recovery_flat_snapshot.call_count,2)
            self.assertEqual(self.g['status'],'unwinding');self.assertTrue(self.engine.state['recovery'])
            p=flat_recovery.preview(r,{'group':self.g['id']})
            self.assertIn('preview_id',p)
            clock.return_value=160
            self.b.recovery_flat_snapshot.side_effect=ValueError('not flat')
            monitor.step()
            self.assertFalse(flat_recovery.availability(r)['eligible'])
            self.assertEqual(r._flat_recovery_auto['state'],'retrying')
            self.assertEqual(r._flat_recovery_auto['checks'],0)
            with self.assertRaisesRegex(ValueError,'后台核验已失效'):
                flat_recovery.confirm(r,{'preview_id':p['preview_id']})
        self.b.query.assert_not_called();self.engine.broker.query.assert_not_called()
        self.engine.broker.submit.assert_not_called();self.b.submit.assert_not_called()
        self.assertEqual(self.store.load()['orders'][0]['result']['status'],'unknown')

    def test_history_streak_change_during_flat_read_discards_captured_proof(self):
        r=TradingRuntime.__new__(TradingRuntime);r.__dict__.update(self.r.__dict__)
        r.lock=threading.RLock();r.stop_event=threading.Event();r._flat_recovery_auto=None
        r.external_close_status=None
        monitor=ExternalCloseMonitor(r,self.b,lambda:self.mt,start=False);r.external_monitor=monitor
        proof=self.b.recovery_flat_snapshot.return_value
        def changed_history(symbol):
            self.o['reconcile']['first_empty_ms']-=1
            return proof
        with patch('time.monotonic',return_value=100) as clock:
            self.b.recovery_flat_snapshot.side_effect=changed_history
            monitor.step()
            self.assertIsNone(r._flat_recovery_auto)
            self.assertFalse(flat_recovery.availability(r)['eligible'])
            self.b.recovery_flat_snapshot.side_effect=None
            clock.return_value=130;monitor.step()
            self.assertEqual(r._flat_recovery_auto['checks'],1)
            self.assertFalse(flat_recovery.availability(r)['eligible'])
        self.b.query.assert_not_called();self.b.submit.assert_not_called()
