import json
import tempfile
import threading
import unittest
from pathlib import Path

from execution_diagnostics import build_report, export_report, register_connection
from trading_store import Store


class DiagnosticsTests(unittest.TestCase):
    def test_sdk_abort_and_failure_evidence_survives_export_without_private_text(self):
        from execution_evidence import result_evidence
        result=dict(status='done',qty=0,price=0,submitted=False,error_code='DISPATCH_NOT_STARTED',
            dispatch_progress=dict(stage='expired_before_send',blocked_reason='deadline',blocked_ms=3000,private='PRIVATE'),
            sdk_failure=dict(phase='before_send',error_code='TIMEOUT',error_kind='local_validation',
                exception_type='TimeoutError',body='PRIVATE',url='PRIVATE',api_key_index=3))
        clean=result_evidence(result)
        self.assertEqual(clean['dispatch_progress'],dict(stage='expired_before_send',blocked_reason='deadline',blocked_ms=3000))
        self.assertEqual(clean['sdk_failure']['phase'],'before_send')
        order=dict(id='private-order',group='private-group',leg='binance',action='open',requested=1,
            result=result,initial_result=result,reconcile=dict(last_query=result))
        report=build_report(dict(groups=[dict(id='private-group',status='closed')],orders=[order]),[])
        for field in ('result','initial_result'):
            self.assertEqual(report['orders'][0][field]['sdk_failure'],clean['sdk_failure'])
            self.assertFalse(report['orders'][0][field]['submitted'])
        self.assertEqual(report['orders'][0]['reconcile']['last_query']['sdk_failure'],clean['sdk_failure'])
        self.assertNotIn('PRIVATE',json.dumps(report,allow_nan=False))
        for invalid in (-1,True,float('nan'),float('inf'),'PRIVATE'):
            bad=result_evidence(dict(sdk_failure=dict(phase='PRIVATE',exception_type='PRIVATE',http_status=invalid,
                response_code=invalid,error_present=invalid),dispatch_progress=dict(blocked_ms=invalid,blocked_reason='PRIVATE')))
            expected={'response_code':-1} if type(invalid) is int else {'error_present':True} if invalid is True else {}
            self.assertEqual(bad.get('sdk_failure',{}),expected)
            self.assertEqual(bad.get('dispatch_progress',{}),{});self.assertNotIn('PRIVATE',json.dumps(bad))

    def test_pipeline_export_returns_while_runtime_is_locked_and_never_queries_platforms(self):
        import execution_diagnostics as diagnostics
        from pipeline_diagnostics import ObservedRLock,lock_scope
        from market_push import QuotePump
        from test_trading_engine import config
        from unittest.mock import Mock,patch
        lock=ObservedRLock();entered=threading.Event();release=threading.Event()
        def holding():
            with lock_scope(lock,'reconcile'):entered.set();release.wait(2)
        worker=threading.Thread(target=holding);worker.start();self.assertTrue(entered.wait(1))
        exchange=Mock();pump=QuotePump(config(),exchange,Mock(),Mock(),None,None,Mock(),threading.Event())
        self.addCleanup(pump.close)
        try:
            with tempfile.TemporaryDirectory() as directory:
                store=Store(Path(directory)/'state.db')
                try:
                    store.commit(dict(groups=[],orders=[]),'boot',{})
                    with patch.object(diagnostics,'_CURRENT_RUNTIME_LOCK',lock),patch.object(diagnostics,'_CURRENT_QUOTE_PUMP',pump):
                        report=export_report(store.path)
                    self.assertFalse(release.is_set())
                    evidence=report['pipeline_timing']
                    self.assertEqual(evidence['runtime_lock']['holder']['operation'],'reconcile')
                    self.assertIn('rest_history',evidence['quote_intake'])
                    exchange.quote.assert_not_called()
                    self.assertNotIn('PRIVATE',json.dumps(evidence,allow_nan=False))
                finally:store.close()
        finally:release.set();worker.join(2)

    def test_quote_health_export_is_bounded_memory_evidence_without_pair_identity(self):
        from quote_health import PROCESS_QUOTE_HEALTH,invalid_evidence
        PROCESS_QUOTE_HEALTH.reset('live');self.addCleanup(PROCESS_QUOTE_HEALTH.reset,'unknown')
        key='PRIVATE-account|server|symbol'
        q=dict(key=key,mt5=dict(bid=100,ask=101,observed_ms=96000,token='PRIVATE'),
            binance=dict(bid=100,ask=101,observed_ms=100000,api_key='PRIVATE'))
        PROCESS_QUOTE_HEALTH.observe(key,invalid_evidence(q,key,
            dict(max_quote_age_ms=3000,max_clock_skew_ms=2000),100000))
        with tempfile.TemporaryDirectory() as directory:
            store=Store(Path(directory)/'state.db')
            try:
                store.commit(dict(groups=[],orders=[]),'boot',{})
                report=export_report(store.path)
                evidence=report['quote_health'];row=evidence['episodes'][0]
                self.assertEqual(evidence['mode'],'live');self.assertEqual(row['pair'],'P1')
                self.assertEqual(row['latest']['issues'],('B_STALE','LOCAL_SKEW'))
                self.assertEqual(row['latest']['b_age_ms'],4000)
                self.assertNotIn('PRIVATE',json.dumps(report,allow_nan=False))
            finally:store.close()

    def test_rest_wait_diagnostics_include_timing_and_failure_counts_without_private_errors(self):
        from unittest.mock import Mock
        from market_push import QuotePump
        from quote_health import PROCESS_QUOTE_HEALTH
        from test_trading_engine import config
        PROCESS_QUOTE_HEALTH.reset('live');self.addCleanup(PROCESS_QUOTE_HEALTH.reset,'unknown')
        c=config();c['mt5'].update(adapter='native',account='PRIVATE',server='PRIVATE')
        pump=QuotePump(c,Mock(),Mock(),Mock(),None,None,Mock(),threading.Event())
        self.addCleanup(pump.close)
        pump.rest_fallback.error=ValueError('PRIVATE signed request')
        pump.rest_fallback.failures=2;pump.rest_fallback.requests=3
        pump.rest_fallback.request_ms=1250
        pump._wait_exchange(dict(bid=100,ask=101,observed_ms=1000),
                            dict(bid=105,ask=106,observed_ms=1000,api_key='PRIVATE'),5,True)
        with tempfile.TemporaryDirectory() as directory:
            store=Store(Path(directory)/'state.db')
            try:
                store.commit(dict(groups=[],orders=[]),'boot',{})
                report=export_report(store.path)
                row=report['quote_health']['episodes'][0]['latest']
                self.assertEqual(row['stage'],'waiting_exchange')
                self.assertFalse(row['refresh_in_flight'])
                self.assertEqual(row['refresh_request_ms'],1250)
                self.assertEqual(row['refresh_requests'],3);self.assertEqual(row['refresh_failures'],2)
                self.assertEqual(row['refresh_error_code'],'READ_FAILED')
                self.assertNotIn('PRIVATE',json.dumps(report,allow_nan=False))
            finally:store.close()

    def test_gap_exports_socket_activity_real_failure_and_recovery_without_cached_age_confusion(self):
        from unittest.mock import Mock,patch
        from market_push import QuotePump
        from quote_health import PROCESS_QUOTE_HEALTH
        from test_trading_engine import config
        from trading_brokers import ApiError
        PROCESS_QUOTE_HEALTH.reset('live');self.addCleanup(PROCESS_QUOTE_HEALTH.reset,'unknown')
        c=config();c['mt5']['adapter']='native';at=1796303493661
        stream=Mock();stream.status.return_value=dict(state='streaming',route='proxy',reconnects=0,error='PRIVATE')
        stream.activity_snapshot.return_value=dict(book_messages=20,data_messages=21,
            since_last_book_ms=3200,pong_age_ms=1000,decode_ms=.05,book_apply_ms=.1,token='PRIVATE')
        bridge=Mock();bridge.quote.return_value=dict(bid=100,ask=101,time_ms=at,observed_ms=at)
        pump=QuotePump(c,Mock(),stream,Mock(),bridge,None,Mock(),threading.Event())
        self.addCleanup(pump.close)
        error=ApiError('LIGHTER_PUBLIC','PRIVATE query',http_status=503)
        error.request_failure=dict(source='exchange_rest',error_code='TIMEOUT',error_kind='timeout',exception_type='TimeoutError')
        pump.rest_fallback.error=error;pump.rest_fallback.busy=True
        pump.rest_fallback.requests=2;pump.rest_fallback.failures=1;pump.rest_fallback.request_ms=5100
        with patch('market_push.milliseconds',return_value=at):
            pump._wait_exchange(bridge.quote.return_value,dict(bid=98,ask=99,observed_ms=at-60000),5,True)
        stream.quote.return_value=dict(bid=104,ask=105,time_ms=at+100,received_ms=at+100)
        bridge.quote.return_value.update(time_ms=at+100,observed_ms=at+100)
        stream.activity_snapshot.return_value.update(since_last_book_ms=0,book_messages=21)
        with patch('market_push.milliseconds',return_value=at+100):pump.collect(background=True)
        with tempfile.TemporaryDirectory() as directory:
            store=Store(Path(directory)/'state.db')
            try:
                store.commit(dict(groups=[],orders=[]),'boot',{})
                report=export_report(store.path);row=report['quote_health']['episodes'][0]
                evidence=row['latest']
                self.assertEqual(evidence['a_quote_role'],'rest_cache');self.assertEqual(evidence['a_age_ms'],60000)
                self.assertEqual(evidence['exchange_stream']['since_last_book_ms'],3200)
                self.assertEqual(evidence['exchange_stream']['pong_age_ms'],1000)
                self.assertEqual(evidence['refresh_failure']['http_status'],503)
                self.assertEqual(evidence['refresh_cause']['exception_type'],'TimeoutError')
                self.assertEqual(row['recovered_ms'],at+100);self.assertEqual(row['recovery']['a_transport'],'ws_push')
                self.assertNotIn('PRIVATE',json.dumps(report,allow_nan=False))
                pump.exchange.quote.assert_not_called()
            finally:store.close()

    def test_private_order_transport_and_stage_metrics_are_allowlisted(self):
        from types import SimpleNamespace
        from execution_diagnostics import register_order_transport,order_transport_snapshot
        from execution_evidence import result_evidence
        self.addCleanup(register_order_transport,None)
        register_order_transport(SimpleNamespace(status=lambda:dict(state='subscribed',ready=True,
            reconnects=2,last_received_ms=123,terminal_updates=1,rejected_updates=0,
            account='PRIVATE',auth='PRIVATE',error='PRIVATE')))
        evidence=order_transport_snapshot()
        self.assertTrue(evidence['ready']);self.assertEqual(evidence['reconnects'],2)
        self.assertNotIn('PRIVATE',json.dumps(evidence))
        result=result_evidence(dict(confirmation_source='private_push',timings=dict(
            lighter_signer_queue_ms=1,lighter_sign_ms=2,lighter_send_tx_ms=20,
            lighter_sdk_send_ms=25,lighter_send_wait_ms=26,
            lighter_confirmation_wait_ms=4,auth='PRIVATE')))
        self.assertEqual(result['confirmation_source'],'private_push')
        self.assertEqual(len(result['timings']),6);self.assertNotIn('PRIVATE',json.dumps(result))
        for invalid in (-1,True,float('nan'),float('inf'),'PRIVATE'):
            self.assertEqual(result_evidence(dict(timings=dict(lighter_sign_ms=invalid,
                lighter_send_tx_ms=invalid)))['timings'],{})
        self.assertNotIn('confirmation_source',result_evidence(dict(confirmation_source='PRIVATE')))

    def test_pending_connection_clock_and_stage_allowlist(self):
        from unittest.mock import patch
        from execution_diagnostics import connection_snapshot
        self.addCleanup(register_connection,{})
        with patch('execution_diagnostics.time.monotonic',return_value=10):
            register_connection(dict(state='connecting',elapsed_ms=200,stage_elapsed_ms=100,
                stage='FIRST_SAMPLE',exchange='lighter',error_code='RATE_LIMIT',
                timings=[dict(stage='MT5_MARGIN',elapsed_ms=15,account='SECRET'),
                         dict(stage='SECRET',elapsed_ms=20)],api_key='SECRET'))
        with patch('execution_diagnostics.time.monotonic',return_value=12):
            result=connection_snapshot()
        self.assertEqual(result['elapsed_ms'],2200)
        self.assertEqual(result['stage_elapsed_ms'],2100)
        self.assertEqual(result['stage_label'],'写入首笔行情')
        self.assertEqual(result['timings'],[dict(stage='MT5_MARGIN',elapsed_ms=15)])
        self.assertNotIn('SECRET',json.dumps(result))

    def test_connection_outcome_is_allowlisted_and_separate_from_persisted_mode(self):
        self.addCleanup(register_connection,{})
        with tempfile.TemporaryDirectory() as directory:
            store=Store(Path(directory)/'state.db')
            try:
                store.commit(dict(mode='live',groups=[],orders=[]),'boot',{})
                register_connection(dict(state='failed',requested_mode='live',requested_lots=.01,
                    effective_mode='paper',effective_lots=.02,effective_qty=2,connected=True,
                    error_code='QUOTE_TIME_REGRESSION',api_secret='SECRET',message='SECRET',elapsed_ms=float('nan')))
                report=export_report(store.path)
                self.assertEqual(report['runtime']['mode'],'live')
                self.assertEqual(report['connection']['effective_mode'],'paper')
                self.assertEqual(report['connection']['requested_lots'],.01)
                self.assertNotIn('elapsed_ms',report['connection'])
                self.assertNotIn('SECRET',json.dumps(report))
            finally:store.close()

    def test_fee_source_export_uses_memory_only_and_fixed_allowlist(self):
        import exchange_fee_reference
        self.addCleanup(exchange_fee_reference.register,{})
        exchange_fee_reference.register(dict(state='fallback',exchange='lighter',taker_percent=.05,
            attempted_ms=1000,error_code='READ_FAILED',account='PRIVATE',raw_error='PRIVATE'))
        with tempfile.TemporaryDirectory() as directory:
            store=Store(Path(directory)/'state.db')
            try:
                store.commit(dict(groups=[],orders=[]),'boot',{})
                report=export_report(store.path)
                self.assertEqual(report['exchange_fee_reference']['state'],'fallback')
                self.assertEqual(report['exchange_fee_reference']['taker_percent'],.05)
                self.assertNotIn('PRIVATE',json.dumps(report))
            finally:store.close()

    def test_profit_confirmation_export_keeps_only_count_evidence(self):
        state={'groups':[{'id':'private','parameters':{'exit_confirmation_ticks':5,
            'entry_forward_confirmation_ticks':3,'entry_reverse_confirmation_mode':'equal'},
            'exit_decision':{'confirmation':{'count':5,'required':5,'ready':True,'account':'SECRET'}}},
            {'id':'old','parameters':{},'exit_decision':{}}],'orders':[]}
        rows=build_report(state,[])['groups']
        self.assertEqual(rows[0]['exit_decision']['confirmation'],{'count':5,'required':5,'ready':True})
        self.assertEqual(rows[0]['parameters']['entry_forward_confirmation_ticks'],3)
        self.assertEqual(rows[0]['parameters']['entry_reverse_confirmation_mode'],'equal')
        self.assertNotIn('confirmation',rows[1]['exit_decision'])
        self.assertNotIn('exit_confirmation_ticks',rows[1]['parameters'])
        self.assertNotIn('SECRET',json.dumps(rows))

    def test_local_mt5_slippage_rejection_keeps_unsent_evidence_and_redacts_fields(self):
        result=dict(status='done',qty=0,price=0,submitted=False,
            error_code='MT5_SLIPPAGE_PRECHECK',error_kind='local_validation',error='SECRET',
            execution_precheck=dict(bid=3999.9,ask=4000,price=4000,limit=3999,slippage=1,
                point=.01,tick_time_ms=1234,account='SECRET',comment='SECRET',invalid=float('nan')))
        state={'groups':[{'id':'private'}],'orders':[{'id':'order','group':'private',
            'result':result,'initial_result':result}]}
        row=build_report(state,[])['orders'][0]
        for field in ('result','initial_result'):
            evidence=row[field]
            self.assertFalse(evidence['submitted'])
            self.assertEqual(evidence['error_code'],'MT5_SLIPPAGE_PRECHECK')
            self.assertEqual(evidence['error_kind'],'local_validation')
            self.assertEqual(evidence['execution_precheck'],{k:result['execution_precheck'][k]
                for k in ('bid','ask','price','limit','slippage','point','tick_time_ms')})
        self.assertNotIn('SECRET',json.dumps(row,allow_nan=False))

    def test_mt5_execution_request_exports_only_finite_numeric_evidence(self):
        evidence={'price':3720.1,'bid':3720.1,'ask':3720.3,'point':.001,'deviation_points':300,
                  'trade_execution_mode':2,'filling':1,'account':'SECRET','comment':'SECRET','magic':123}
        state={'groups':[{'id':'private'}],'orders':[{'id':'order','group':'private','result':{
            'execution_request':{**evidence,'point':float('nan'),'filling':True}},
            'initial_result':{'execution_request':evidence}}]}
        report=build_report(state,[])
        row=report['orders'][0]
        self.assertEqual(row['result']['execution_request'],{k:evidence[k] for k in ('price','bid','ask','deviation_points','trade_execution_mode')})
        self.assertEqual(row['initial_result']['execution_request']['point'],.001)
        self.assertEqual(row['initial_result']['execution_request']['filling'],1)
        self.assertNotIn('SECRET',json.dumps(report));self.assertNotIn('magic',row['initial_result']['execution_request'])

    def test_stage_timings_export_is_bounded_and_rejects_arbitrary_fields(self):
        state={'groups':[{'id':'private'}],'orders':[{'id':'private-order','group':'private','result':{
            'timings':{'terminal_queue_ms':0,'order_send_ms':875,'private-account':'SECRET',
                       'order_check_ms':float('nan'),'worker_submit_ms':-1,'fill_normalize_ms':True}}}]}
        report=build_report(state,[])
        self.assertEqual(report['orders'][0]['result']['timings'],{'terminal_queue_ms':0,'order_send_ms':875})
        self.assertNotIn('SECRET',json.dumps(report))

    def test_allowlist_excludes_private_fields_and_keeps_execution_evidence(self):
        secret='PRIVATE-DO-NOT-EXPORT'
        state={'key':secret,'config':{'api_secret':secret},'groups':[
            {'id':secret,'mode':'live','status':'closed','key':secret,'account':secret,
             'entry':5.2,'entry_signal':5.7,'parameters':{'api_key':secret,'max_unhedged_ms':1500},
             'costs':{'usdt_usd':1,'account':secret},'reason':secret}],
            'orders':[{'id':secret,'group':secret,'leg':'binance','action':'open',
                'requested':1,'quote_spread':5.5,'actual_spread':5.2,'spread_slippage':-.5,
                'result':{'status':'done','qty':1,'price':4305.5,'ticket':secret,'deal':secret,
                          'position_identifier':secret,'error':secret,'request_ms':20,
                          'retcode':10009,'ack_volume':0,'ack_price':0},
                'quote_context':{'binance':{'bid':4305.5,'api_key':secret,'observed_ms':1000}}}]}
        events=[{'kind':'order_reconciled','time':1200,'data':{'id':secret,'query_ms':15,'error':secret}},
                {'kind':'arbitrary_private_event','data':{'group':secret,'error':secret}}]
        report=build_report(state,events)
        self.assertNotIn(secret,json.dumps(report))
        self.assertEqual(report['orders'][0]['group'],'G1')
        self.assertEqual(report['orders'][0]['spread_slippage'],-.5)
        self.assertEqual(report['orders'][0]['result']['request_ms'],20)
        self.assertEqual(report['orders'][0]['result']['retcode'],10009)
        self.assertEqual(report['orders'][0]['result']['ack_volume'],0)
        self.assertEqual(report['events'][0]['data'],{'order':'O1','query_ms':15})
        self.assertEqual(len(report['events']),1)

    def test_native_connection_failure_exports_fixed_phase_timings_without_private_error(self):
        secret='PRIVATE-DO-NOT-EXPORT'
        report=build_report({'groups':[],'orders':[]},[{'kind':'native_pair_connect','time':123,'data':{
            'state':'failed','stage':'读取双品种首轮报价','started_ms':10,'elapsed_ms':25000,
            'message':secret,'account':secret,'timings':[{'stage':'初始化 MT5 执行会话','elapsed_ms':200,'path':secret},
                {'stage':secret,'elapsed_ms':300}]}}])
        self.assertNotIn(secret,json.dumps(report))
        data=report['events'][0]['data']
        self.assertEqual(data['state'],'failed');self.assertEqual(data['stage'],'读取双品种首轮报价')
        self.assertEqual(data['timings'],[{'stage':'初始化 MT5 执行会话','elapsed_ms':200}])

    def test_group_limit_and_missing_legacy_fields(self):
        report=build_report({'groups':[{'id':str(i)} for i in range(205)],
                             'orders':[{'id':'old','group':'0'},{'id':'new','group':'204'}]},[])
        self.assertEqual(len(report['groups']),200)
        self.assertEqual(len(report['orders']),1)
        self.assertNotIn('request_ms',report['orders'][0]['result'])
        self.assertNotIn('elapsed_ms',report['groups'][0])

    def test_mt5_history_probe_is_exported_without_raw_identifiers(self):
        report=build_report({'groups':[],'orders':[], 'mt5_history_probe':{
            'schema_version':1,'symbol':'XAUUSD','queries':[{'query':'position','status':'empty'}],
            'row_count':1,'fields':['entry','position_id'],
            'rows':[{'position_id':'P1','entry':1,'comment_present':True,'comment_kind':'manual'}]}},[])
        self.assertEqual(report['mt5_history_probe']['rows'][0]['position_id'],'P1')
        self.assertNotIn('ticket',json.dumps(report['mt5_history_probe']))

    def test_exit_rule_audit_exports_only_safe_fields_and_anonymous_group_ids(self):
        secret='PRIVATE-DO-NOT-EXPORT'
        rules={'target_mode':'absolute','exit_spread_usd':1,'require_net_profit':False,
               'min_net_profit_usd':0,'api_secret':secret,'account':secret}
        state={'groups':[{'id':secret,'parameters':rules,'exit_rules_revision':2}]}
        events=[{'kind':'exit_rules_updated','time':123,'data':{'changes':[
            {'group':secret,'revision':2,'before':rules,'after':{**rules,'exit_spread_usd':2},'ticket':secret}]}}]
        report=build_report(state,events)
        self.assertNotIn(secret,json.dumps(report))
        change=report['events'][0]['data']['changes'][0]
        self.assertEqual(change['group'],'G1');self.assertEqual(change['revision'],2)
        self.assertEqual(change['before']['exit_spread_usd'],1)
        self.assertEqual(change['after']['exit_spread_usd'],2)
        self.assertFalse(change['after']['require_net_profit'])

    def test_export_uses_committed_snapshot_without_store_lock_or_writer_wait(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'trading.sqlite3';store=Store(path)
            try:
                store.commit({'groups':[{'id':'committed'}],'orders':[]},'boot')
                # Keep the writer transaction and Store.lock held while a reader exports.
                with store.lock:
                    store.db.execute('BEGIN IMMEDIATE')
                    store.db.execute('UPDATE state SET value=?', (json.dumps({'groups':[]}),))
                    reports=[];errors=[]
                    def read():
                        try: reports.append(export_report(path))
                        except Exception as exc: errors.append(exc)
                    thread=threading.Thread(target=read);thread.start();thread.join(2)
                    self.assertFalse(thread.is_alive())
                    self.assertFalse(errors)
                    self.assertEqual(len(reports[0]['groups']),1)
                    store.db.rollback()
            finally:
                store.close()


if __name__=='__main__':unittest.main()
