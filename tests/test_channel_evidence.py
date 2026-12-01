"""Preserve the actual failure across workers, pause persistence and export."""
import json
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock,patch

import _test_runtime
from channel_evidence import ChannelError,failure_evidence,safe_failure,safe_interruptions
from execution_diagnostics import build_report,transport_snapshot
from lighter_broker import LighterBookTicker
from market_push import QuotePump,milliseconds
from server import TradingRuntime
from trading_brokers import ApiError,PaperBroker
from trading_engine import Engine
from trading_store import Store
from test_trading_engine import config


class ChannelEvidenceTests(unittest.TestCase):
    def test_api_details_survive_wrapping_and_arbitrary_text_never_enters_evidence(self):
        original=ApiError('LIGHTER_PUBLIC','PRIVATE signed URL',http_status=503)
        error=ChannelError(ChannelError(original,'exchange_rest'))
        row=failure_evidence(error)
        self.assertEqual(row,dict(source='exchange_rest',error_code='LIGHTER_PUBLIC',
            error_kind='exchange',exception_type='ApiError',http_status=503))
        self.assertNotIn('PRIVATE',json.dumps(row))
        unknown=ApiError('PRIVATE','PRIVATE',kind='PRIVATE',http_status='PRIVATE')
        self.assertEqual(failure_evidence(unknown)['error_code'],'UNKNOWN')
        self.assertNotIn('PRIVATE',json.dumps(failure_evidence(unknown)))

    def test_failure_and_interruption_exports_reject_malformed_or_private_fields(self):
        for value in (None,[],True,'PRIVATE',{'source':[],'error_code':{},'http_status':True,
                'error_kind':'PRIVATE','exception_type':'PRIVATE','raw_error':'PRIVATE'}):
            self.assertEqual(safe_failure(value),{})
        rows=[dict(time_ms=i,error_code='TIMEOUT',recovered_ms=i+1,token='PRIVATE') for i in range(40)]
        clean=safe_interruptions(rows)
        self.assertEqual(len(clean),32);self.assertEqual(clean[0]['time_ms'],8)
        self.assertNotIn('PRIVATE',json.dumps(clean))
        self.assertEqual(safe_interruptions([dict(time_ms=float('nan')),dict(time_ms=True)]),[])

    def test_rest_failure_survives_worker_and_pause_then_success_without_rearming(self):
        c=config();c['mt5']['adapter']='native'
        at=milliseconds();bridge=Mock();bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream=Mock();stream.quote.return_value=None
        pump=QuotePump(c,Mock(),stream,Mock(),bridge,Mock(),Mock(),threading.Event())
        self.addCleanup(pump.close)
        pump.exchange.quote_rest_interval=5
        pump.rest_fallback.error=ApiError('LIGHTER_PUBLIC','PRIVATE query',http_status=503)
        pump.rest_fallback.busy=True
        # Execute the real worker catch; stop after one failed collection.
        collect=pump.collect
        def once(**kwargs):
            try:collect(**kwargs)
            finally:pump.stopped.set()
        pump.collect=once;pump.run()
        error=pump.read()[2]
        self.assertIsInstance(error,ChannelError)
        self.assertEqual(error.failure['source'],'exchange_rest')
        with tempfile.TemporaryDirectory() as directory, closing(Store(Path(directory)/'journal.db')) as store:
            broker=Mock(wraps=PaperBroker());engine=Engine(store,broker);engine.start(c)
            r=TradingRuntime.__new__(TradingRuntime)
            r.config=c;r.connected=True;r.engine=engine;r.pump=Mock()
            r.pump.read.return_value=(None,1,error)
            r.lock=threading.RLock();r.market_wake=threading.Event();r.market_wake.set()
            r.stop_event=threading.Event();poll=r._poll;calls=[]
            def cycle():
                calls.append(True)
                if len(calls)==2:
                    r.pump.read.return_value=(None,1,'')
                    r.stop_event.set()
                poll()
            r._poll=cycle
            with patch.object(store,'commit',wraps=store.commit) as commit:r._loop()
            self.assertEqual(commit.call_count,1)  # Existing pause transaction only.
            self.assertFalse(engine.state['enabled']);self.assertEqual(r.last_error,'')
            broker.submit.assert_not_called();self.assertEqual(len(calls),2)
            report=build_report(store.load(),store.events())
            pause=report['runtime']['last_pause']
            self.assertEqual(pause['reason_code'],'CHANNEL_ERROR')
            self.assertEqual(pause['cause']['http_status'],503)
            self.assertEqual(pause['cause']['source'],'exchange_rest')
            event=next(e for e in report['events'] if e['kind']=='pause')
            self.assertEqual(event['data']['cause'],pause['cause'])
            self.assertNotIn('PRIVATE',json.dumps(report))

    def test_mt5_fallback_failure_is_distinct_from_exchange_failure(self):
        c=config();c['mt5']['adapter']='native';bridge=Mock();bridge.quote.return_value=None
        pump=QuotePump(c,Mock(),Mock(),Mock(),bridge,Mock(),Mock(),threading.Event())
        self.addCleanup(pump.close)
        pump.mt5_fallback.error=TimeoutError('PRIVATE terminal path');pump.mt5_fallback.busy=True
        with self.assertRaises(ChannelError) as caught:pump.collect(background=True)
        row=failure_evidence(caught.exception)
        self.assertEqual(row['source'],'mt5_fallback');self.assertEqual(row['error_code'],'TIMEOUT')
        pump.exchange.quote.assert_not_called()

    def test_lighter_disconnects_keep_sequence_cause_after_successful_recovery(self):
        stream=LighterBookTicker(92);first=Mock();second=Mock()
        frame=dict(type='subscribed/order_book',channel='order_book:92',
            order_book=dict(offset=1,nonce=10,bids=[dict(price='3500',size='2')],asks=[dict(price='3501',size='3')]))
        gap=dict(frame,type='update/order_book',order_book=dict(frame['order_book'],offset=2,nonce=12,begin_nonce=9))
        first.readlock=threading.Lock();second.readlock=threading.Lock()
        first.recv_data.side_effect=[(1,json.dumps(frame)),(1,json.dumps(gap))]
        second.recv_data.return_value=(1,json.dumps(frame))
        def accepted():
            if stream.reconnects:stream.stop_event.set()
        stream.on_quote=accepted
        with patch('lighter_broker.websocket',Mock(create_connection=Mock(side_effect=[first,second]))), \
             patch.object(stream.stop_event,'wait',return_value=False):stream._run()
        history=transport_snapshot(stream)['interruptions']
        self.assertEqual(len(history),1)
        self.assertEqual(history[0]['error_code'],'BOOK_SEQUENCE_GAP')
        context=history[0]['context']
        self.assertEqual(context['phase'],'book');self.assertEqual(context['expected_nonce'],10)
        self.assertEqual(context['begin_nonce'],9);self.assertEqual(context['received_nonce'],12)
        self.assertGreaterEqual(history[0]['recovered_ms'],history[0]['time_ms'])
        self.assertEqual(stream.status()['state'],'streaming');self.assertEqual(stream.status()['error'],'')
        self.assertEqual(stream.reconnects,1);self.assertIsNotNone(stream.quote())
        first.close.assert_called_once();second.close.assert_called_once()
        self.assertNotIn('interruptions',stream.status())  # No per-quote history copying.

    def test_public_interruption_ring_is_bounded_and_classification_does_not_guess_raw_errors(self):
        stream=LighterBookTicker(92)
        for _ in range(40):stream._record_interruption(TimeoutError('PRIVATE proxy URL'),None)
        rows=transport_snapshot(stream)['interruptions']
        self.assertEqual(len(rows),32);self.assertEqual(rows[-1]['error_code'],'TIMEOUT')
        self.assertNotIn('PRIVATE',json.dumps(rows))
        stream._record_interruption(ValueError('PRIVATE raw payload'),None)
        self.assertEqual(stream.interruption_snapshot()[-1]['error_code'],'UNKNOWN')
        stream._record_interruption(ValueError('PRIVATE'),20558)
        self.assertEqual(stream.interruption_snapshot()[-1]['error_code'],'REGION_RESTRICTED')
        fake=SimpleNamespace(market_id=92,status=lambda:dict(state='streaming'),
            interruption_snapshot=lambda:[dict(time_ms=1,error_code='PRIVATE',url='PRIVATE')])
        self.assertNotIn('PRIVATE',json.dumps(transport_snapshot(fake)))
