"""Instrument existing SDK/WS calls without requests, payload capture or retries."""
import asyncio
import json
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock,Mock,patch

import _test_runtime
from lighter_broker import SDKSession,RequestBudget,LighterBookTicker,_OrderTimingMixin,_ORDER_TIMINGS,_ORDER_PLAN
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


class ReservedSigner(OriginalSigner):
    """Model the pinned SDK's nonce reservation and sign/send boundaries offline."""
    def __init__(self,clock):
        super().__init__(clock)
        self.nonce_manager=SimpleNamespace(acknowledge_failure=Mock())
        self.before_sign=0;self.after_sign=0;self.create_calls=0

    async def create_order(self,**kwargs):
        self.create_calls+=1;self.clock[0]+=self.before_sign
        signed=self.sign_create_order(**kwargs,api_key_index=3,nonce=10)
        self.clock[0]+=self.after_sign
        response=await self.send_tx(tx_type=1,tx_info=signed)
        return signed,response,None


class ReservedTimedSigner(_OrderTimingMixin,ReservedSigner):pass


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
        self.assertIsNone(_ORDER_TIMINGS.get());self.assertIsNone(_ORDER_PLAN.get())
        self.assertFalse(s.write_lock.locked());self.assertNotIn('_unsent_result',p)

    async def test_signing_past_deadline_never_enters_transport_and_releases_nonce_once(self):
        clock=[100.];s,p=self.session(clock);s.sdk=ReservedTimedSigner(clock)
        def slow_sign(**kwargs):clock[0]+=16;return 'PRIVATE_SIGNED_PAYLOAD'
        s.sdk.sign.side_effect=slow_sign;p['deadline']=100.01
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            result=await s.send_locked(p,7)
        self.assertEqual((result['status'],result['qty'],result['submitted']),('done',0,False))
        self.assertEqual(result['error_code'],'DISPATCH_NOT_STARTED')
        self.assertEqual(p['_progress']['blocked_reason'],'deadline')
        self.assertNotIn('send_started_ms',p['_progress']);self.assertEqual(p['_evidence']['lighter_sign_ms'],16000)
        s.sdk.sent.assert_not_awaited();s.sdk.nonce_manager.acknowledge_failure.assert_called_once_with(3)
        self.assertIsNone(_ORDER_TIMINGS.get());self.assertIsNone(_ORDER_PLAN.get())
        self.assertFalse(s.write_lock.locked());self.assertNotIn('PRIVATE',json.dumps(result))

    async def test_expiry_during_nonce_wait_or_between_signature_and_send_blocks_transport(self):
        for boundary in ('before_sign','after_sign'):
            with self.subTest(boundary=boundary):
                clock=[100.];s,p=self.session(clock);s.sdk=ReservedTimedSigner(clock)
                setattr(s.sdk,boundary,16);p['deadline']=100.01
                with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
                    result=await s.send_locked(p,7)
                self.assertFalse(result['submitted']);s.sdk.sent.assert_not_awaited()
                self.assertEqual(s.sdk.create_calls,1)
                s.sdk.nonce_manager.acknowledge_failure.assert_called_once_with(3)
                self.assertEqual(s.sdk.sign.call_count,0 if boundary=='before_sign' else 1)

    async def test_expired_quote_blocks_send_while_original_execution_window_is_still_open(self):
        clock=[100.];s,p=self.session(clock);s.sdk=ReservedTimedSigner(clock)
        p['quote_deadline']=100.001
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            result=await s.send_locked(p,7)
        self.assertEqual(result['error_code'],'STALE_EXECUTION_QUOTE')
        self.assertEqual(p['_progress']['blocked_reason'],'quote_expired')
        self.assertLess(clock[0],p['deadline']);s.sdk.sent.assert_not_awaited()
        s.sdk.nonce_manager.acknowledge_failure.assert_called_once_with(3)

    async def test_nonce_cleanup_failure_blocks_next_send_without_leaking_error(self):
        clock=[100.];s,p=self.session(clock);s.sdk=ReservedTimedSigner(clock)
        s.sdk.after_sign=16;s.sdk.nonce_manager.acknowledge_failure.side_effect=RuntimeError('PRIVATE_KEY')
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            result=await s.send_locked(p,7)
            q=order_plan(intent(id='next-order'),spec());q['deadline']=clock[0]+10
            blocked=await s.send_locked(q,8)
        self.assertFalse(result['submitted']);self.assertFalse(blocked['submitted'])
        self.assertEqual(p['_sdk_failure']['phase'],'nonce_recovery')
        self.assertEqual(q['_progress']['blocked_reason'],'nonce_recovery')
        self.assertEqual(s.sdk.create_calls,1);s.sdk.sent.assert_not_awaited()
        self.assertNotIn('PRIVATE',json.dumps(s.progress(92,7)))

    async def test_send_started_in_time_remains_submitted_when_response_arrives_after_deadline(self):
        clock=[100.];s,p=self.session(clock);s.sdk=ReservedTimedSigner(clock);p['deadline']=100.01
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            result=await s.send_locked(p,7)
        self.assertTrue(result['submitted']);self.assertTrue(result['accepted']);self.assertGreater(clock[0],p['deadline'])
        self.assertNotIn('_unsent_result',p);s.sdk.sent.assert_awaited_once()
        s.sdk.nonce_manager.acknowledge_failure.assert_not_called()

    async def test_sdk_http_failure_keeps_fixed_phase_type_status_and_never_marks_unsent(self):
        clock=[100.];s,p=self.session(clock);s.sdk=ReservedTimedSigner(clock)
        BadRequestException=type('BadRequestException',(Exception,),{})
        error=BadRequestException('PRIVATE_RESPONSE_BODY');error.status=400;s.sdk.sent.side_effect=error
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            with self.assertRaises(BadRequestException):await s.send_locked(p,7)
        self.assertEqual(p['_sdk_failure'],dict(phase='sending',error_code='UNKNOWN',error_kind='exchange',
            exception_type='BadRequestException',http_status=400))
        self.assertNotIn('_unsent_result',p);s.sdk.nonce_manager.acknowledge_failure.assert_not_called()
        self.assertNotIn('PRIVATE',json.dumps(p['_sdk_failure']))

    async def test_sdk_rejected_response_retains_only_code_and_error_presence(self):
        clock=[100.];s,p=self.session(clock)
        s.sdk.create_order=AsyncMock(return_value=('PRIVATE_PAYLOAD',dict(code=21111,message='PRIVATE'), 'PRIVATE_ERROR'))
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            result=await s.send_locked(p,7)
        self.assertTrue(result['submitted']);self.assertFalse(result['accepted'])
        self.assertEqual(p['_sdk_failure']['response_code'],21111);self.assertTrue(p['_sdk_failure']['error_present'])
        self.assertNotIn('PRIVATE',json.dumps(p['_sdk_failure']))

    async def test_sdk_decorator_return_does_not_replace_typed_send_failure_with_generic_response(self):
        clock=[100.];s,p=self.session(clock)
        BadRequestException=type('BadRequestException',(Exception,),{})
        error=BadRequestException('PRIVATE_ERROR');error.status=400;s.sdk.sent.side_effect=error
        async def decorated(**kwargs):
            try:return await OriginalSigner.create_order(s.sdk,**kwargs)
            except BadRequestException:return None,None,'PRIVATE_TRIMMED_ERROR'
        s.sdk.create_order=decorated
        with patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:clock[0])):
            result=await s.send_locked(p,7)
        self.assertTrue(result['submitted']);self.assertFalse(result['accepted'])
        self.assertEqual(p['_sdk_failure']['phase'],'sending')
        self.assertEqual(p['_sdk_failure']['exception_type'],'BadRequestException')
        self.assertEqual(p['_sdk_failure']['http_status'],400)
        self.assertNotIn('PRIVATE',json.dumps(p['_sdk_failure']))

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
        self.assertIsNone(_ORDER_PLAN.get());self.assertNotIn('_unsent_result',p)
        self.assertEqual(p['_sdk_failure']['phase'],'sending')
        self.assertEqual(p['_sdk_failure']['exception_type'],'CancelledError')


class PublicReceiveTimingTests(unittest.TestCase):
    def test_open_quote_deadline_uses_original_local_observation_without_extending_age(self):
        with patch('lighter_broker.wall_time',return_value=1), \
             patch('lighter_broker.time',SimpleNamespace(monotonic=lambda:100.)):
            order=intent(quote_context=dict(binance=dict(observed_ms=990),mt5=dict(observed_ms=980)),max_depth_age_ms=50)
            self.assertAlmostEqual(order_plan(order,spec())['quote_deadline'],100.03)
            order['quote_context']=dict(binance=dict(observed_ms=2000))
            self.assertAlmostEqual(order_plan(order,spec())['quote_deadline'],100.05)
            order['action']='close';self.assertNotIn('quote_deadline',order_plan(order,spec()))

    def test_late_proven_unsent_resolves_original_id_without_platform_query_or_resend(self):
        from lighter_broker import Lighter,client_index
        order=intent();p=order_plan(order,spec());index=client_index(123,order['id'])
        session=SDKSession.__new__(SDKSession);session.order_progress={(92,index):p}
        session.call=Mock();session.find=Mock();session.send=Mock()
        broker=Lighter(dict(account_index=123));broker.sdk=Mock(return_value=session);broker.spec=Mock(return_value=spec())
        self.assertIsNone(session.unsent(92,index))
        SDKSession._not_sent(p);p['_progress']=dict(stage='expired_before_send',blocked_reason='deadline',blocked_ms=3000)
        result=broker.query(order)
        self.assertEqual((result['status'],result['qty'],result['submitted']),('done',0,False))
        self.assertEqual(result['dispatch_progress']['blocked_reason'],'deadline')
        session.call.assert_not_called();session.find.assert_not_called();session.send.assert_not_called()
        self.assertIsNone(session.unsent(92,index+1))

    def test_missing_platform_order_without_local_abort_stays_unknown(self):
        from lighter_broker import Lighter,client_index
        order=intent();index=client_index(123,order['id']);p=order_plan(order,spec())
        session=SDKSession.__new__(SDKSession);session.order_progress={(92,index):p}
        session.call=Mock(return_value=None);session.find=Mock(return_value=object())
        broker=Lighter(dict(account_index=123));broker.sdk=Mock(return_value=session);broker.spec=Mock(return_value=spec())
        result=broker.query(order)
        self.assertEqual(result['status'],'unknown');self.assertNotIn('submitted',result)
        session.call.assert_called_once();session.find.assert_called_once_with(92,index,{},background=False)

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
