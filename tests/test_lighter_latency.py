"""Instrument existing SDK/WS calls without requests, payload capture or retries."""
import asyncio
import json
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock,Mock,patch

import _test_runtime
from lighter_broker import SDKSession,RequestBudget,LighterBookTicker,_OrderTimingMixin,_ORDER_TIMINGS
from test_exchange_venues import intent,spec
from lighter_broker import order_plan


class OriginalSigner:
    ORDER_TYPE_LIMIT=0
    ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL=0
    DEFAULT_IOC_EXPIRY=0

    def __init__(self,clock):
        self.clock=clock;self.sign=Mock(side_effect=self._sign);self.sent=AsyncMock(side_effect=self._send)

    def _sign(self,**kwargs):
        self.clock[0]+=.003
        return 'TEST_SIGNED_PAYLOAD'

    async def _send(self,**kwargs):
        self.clock[0]+=.040
        return dict(code=200)

    def sign_create_order(self,**kwargs):return self.sign(**kwargs)
    async def send_tx(self,**kwargs):return await self.sent(**kwargs)

    async def create_order(self,**kwargs):
        self.clock[0]+=.002
        signed=self.sign_create_order(**kwargs)
        response=await self.send_tx(tx_type=1,tx_info=signed)
        return signed,response,None


class TimedSigner(_OrderTimingMixin,OriginalSigner):pass


class SDKTimingTests(unittest.IsolatedAsyncioTestCase):
    def session(self,clock):
        s=SDKSession.__new__(SDKSession);s.sdk=TimedSigner(clock)
        s.write_lock=asyncio.Lock();s.budget=RequestBudget(clock=lambda:clock[0])
        p=order_plan(intent(),spec());p['deadline']=clock[0]+10
        return s,p

    async def test_sdk_delegates_once_with_identical_arguments_and_numeric_only_evidence(self):
        clock=[100.];s,p=self.session(clock)
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            result=await s.send_locked(p,7)
        self.assertEqual(result,dict(accepted=True,submitted=True))
        s.sdk.sign.assert_called_once_with(market_index=p['market_index'],client_order_index=7,
            base_amount=p['base_amount'],price=p['price'],is_ask=p['is_ask'],order_type=0,
            time_in_force=0,reduce_only=p['reduce_only'],order_expiry=0)
        s.sdk.sent.assert_awaited_once_with(tx_type=1,tx_info='TEST_SIGNED_PAYLOAD')
        self.assertEqual(p['_evidence'],dict(lighter_signer_queue_ms=0,lighter_sign_ms=3,
            lighter_send_tx_ms=40,lighter_sdk_send_ms=45))
        self.assertNotIn('PAYLOAD',json.dumps(p['_evidence']))
        self.assertIsNone(_ORDER_TIMINGS.get());self.assertFalse(s.write_lock.locked())

    async def test_original_errors_propagate_and_context_and_lock_are_released(self):
        for stage in ('sign','sent'):
            with self.subTest(stage=stage):
                clock=[100.];s,p=self.session(clock);failure=ValueError('TEST_ERROR')
                getattr(s.sdk,stage).side_effect=failure
                with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
                    with self.assertRaises(ValueError) as caught:await s.send_locked(p,7)
                self.assertIs(caught.exception,failure)
                self.assertIn('lighter_sdk_send_ms',p['_evidence'])
                self.assertIn('lighter_sign_ms',p['_evidence'])
                if stage=='sign':s.sdk.sent.assert_not_awaited()
                else:s.sdk.sent.assert_awaited_once();self.assertIn('lighter_send_tx_ms',p['_evidence'])
                self.assertIsNone(_ORDER_TIMINGS.get());self.assertFalse(s.write_lock.locked())
                self.assertNotIn('TEST_',json.dumps(p['_evidence']))

    async def test_background_send_context_is_isolated_from_other_sdk_calls_and_orders(self):
        clock=[100.];s,p=self.session(clock);other,q=self.session(clock)
        started=asyncio.Event();finish=asyncio.Event()
        async def send(**kwargs):
            started.set();await finish.wait();clock[0]+=.040;return dict(code=200)
        s.sdk.sent.side_effect=send
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            task=asyncio.create_task(s.send_locked(p,7));await started.wait()
            self.assertIsNone(_ORDER_TIMINGS.get())
            await other.send_locked(q,8)
            self.assertNotIn('lighter_send_tx_ms',p['_evidence'])
            self.assertEqual(q['_evidence']['lighter_send_tx_ms'],40)
            finish.set();await task
            before=dict(p['_evidence']);await s.sdk.send_tx(tx_type=2,tx_info='TEST_CANCEL')
        self.assertEqual(p['_evidence'],before)
        self.assertEqual(q['_evidence']['lighter_sdk_send_ms'],45)
        s.sdk.sign.assert_called_once();self.assertEqual(s.sdk.sent.await_count,2)

    async def test_cancellation_records_elapsed_without_retry_or_swallowing_cancellation(self):
        clock=[100.];s,p=self.session(clock);started=asyncio.Event()
        async def send(**kwargs):started.set();await asyncio.Event().wait()
        s.sdk.sent.side_effect=send
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            task=asyncio.create_task(s.send_locked(p,7));await started.wait()
            clock[0]+=.010;task.cancel()
            with self.assertRaises(asyncio.CancelledError):await task
        self.assertEqual(p['_evidence']['lighter_send_tx_ms'],10)
        self.assertEqual(p['_evidence']['lighter_sdk_send_ms'],15)
        s.sdk.sign.assert_called_once();s.sdk.sent.assert_awaited_once()
        self.assertIsNone(_ORDER_TIMINGS.get());self.assertFalse(s.write_lock.locked())


class PublicReceiveTimingTests(unittest.TestCase):
    def test_mutation_timeout_keeps_original_future_and_reports_timeout(self):
        from concurrent.futures import TimeoutError as FutureTimeout
        from trading_brokers import ApiError
        session=SDKSession.__new__(SDKSession);session.pending=set();session.loop=object()
        future=Mock();future.result.side_effect=FutureTimeout()
        coro=asyncio.sleep(0)
        try:
            with patch('lighter_broker.asyncio.run_coroutine_threadsafe',return_value=future):
                with self.assertRaises(ApiError) as caught:session.call(coro,timeout=.01,mutation=True)
            self.assertEqual(caught.exception.code,'TIMEOUT');self.assertEqual(caught.exception.kind,'timeout')
            self.assertTrue(caught.exception.uncertain);future.cancel.assert_not_called()
        finally:coro.close()

    def test_late_sdk_timings_and_dispatch_stage_survive_later_order_query(self):
        from lighter_broker import Lighter,client_index
        from test_exchange_venues import row
        from execution_evidence import result_evidence
        order=intent();p=order_plan(order,spec());index=client_index(123,order['id'])
        p['_progress']=dict(stage='awaiting_fill',started_ms=1000,sdk_started_ms=1001,
            send_started_ms=1004,send_completed_ms=2500,sdk_completed_ms=2501,terminal_received_ms=6000)
        p['_evidence']=dict(lighter_sign_ms=3,lighter_send_tx_ms=1496,lighter_sdk_send_ms=1500)
        session=SDKSession.__new__(SDKSession);session.order_progress={(p['market_index'],index):p}
        session.call=Mock(return_value=row(client_order_index=index));session.find=Mock(return_value=object())
        broker=Lighter(dict(account_index=123));broker.sdk=Mock(return_value=session);broker.spec=Mock(return_value=spec())
        result=broker.query(order)
        self.assertEqual(result['status'],'done');self.assertEqual(result['timings']['lighter_send_tx_ms'],1496)
        self.assertEqual(result['dispatch_progress']['terminal_received_ms'],6000)
        p['_progress']['private_value']='SECRET';clean=result_evidence(dict(result,dispatch_progress=p['_progress']))
        self.assertNotIn('SECRET',json.dumps(clean));self.assertNotIn('private_value',clean['dispatch_progress'])
        session.call.assert_called_once();session.find.assert_called_once()

    def test_receive_clock_is_captured_before_json_parse_and_keeps_source_identity(self):
        stream=LighterBookTicker(92);clock=[10.];socket=Mock()
        frame=dict(type='subscribed/order_book',channel='order_book:92',timestamp=1000,
            order_book=dict(offset=1,nonce=10,bids=[dict(price='3500',size='2')],asks=[dict(price='3501',size='3')]))
        socket.readlock=threading.Lock();socket.recv_data.return_value=(1,json.dumps(frame))
        original=json.loads
        def decode(raw):clock[0]+=.005;return original(raw)
        stream.on_quote=stream.stop_event.set
        with patch('lighter_broker.websocket',Mock(create_connection=Mock(return_value=socket))), \
             patch('lighter_broker.json.loads',side_effect=decode), \
             patch('lighter_broker.time.perf_counter',side_effect=lambda:clock[0]):stream._run()
        socket.recv_data.assert_called_once_with(control_frame=True);socket.recv.assert_not_called();socket.close.assert_called_once()
        self.assertEqual(stream.value['_push_received_perf_counter'],10)
        self.assertEqual(stream.value['time_ms'],1000)
        self.assertEqual(stream.value['source_sequence'],'1:10')
        self.assertEqual(stream.value['time_basis'],'source')
        self.assertEqual(stream.reconnects,0)
