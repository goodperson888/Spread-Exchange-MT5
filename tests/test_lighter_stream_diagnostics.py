"""Exercise the pinned WS client's real control-frame and data-message paths offline."""
import json
import unittest
from unittest.mock import Mock,patch

import _test_runtime
from channel_evidence import safe_interruptions,safe_stream_context
from execution_diagnostics import transport_snapshot
from lighter_broker import LighterBookTicker
from trading_brokers import websocket


def snapshot():
    return dict(type='subscribed/order_book',channel='order_book:92',
        order_book=dict(offset=1,nonce=10,bids=[dict(price='3500',size='2')],asks=[dict(price='3501',size='3')]))


@unittest.skipIf(websocket is None,'websocket-client not installed')
class LighterStreamDiagnosticsTests(unittest.TestCase):
    def test_slow_receive_and_callback_are_separate_and_gap_timeline_is_exported(self):
        clock=[10.];first=snapshot();second=snapshot()
        second.update(type='update/order_book');second['order_book'].update(offset=2,nonce=11,begin_nonce=10)
        ws=self.socket([(1,json.dumps(first)),(1,json.dumps(second))]);receive=ws.recv_frame.side_effect
        def delayed_receive():clock[0]+=3;return receive()
        ws.recv_frame.side_effect=delayed_receive
        stream=LighterBookTicker(92);calls=[]
        def callback():
            clock[0]+=.4;calls.append(1)
            if len(calls)==2:stream.stop_event.set()
        stream.on_quote=callback
        with patch('lighter_broker.time.perf_counter',side_effect=lambda:clock[0]), \
             patch('lighter_broker.websocket.create_connection',return_value=ws):
            stream._run();result=transport_snapshot(stream)
        timing=result['receive_timing']
        self.assertEqual(timing['timings']['receive']['max_ms'],3000)
        self.assertEqual(timing['timings']['callback']['max_ms'],400)
        self.assertTrue(any(r['kind']=='message_gap' and r['elapsed_ms']==3400 for r in timing['events']))
        self.assertEqual(result['activity']['book_messages'],2)
        self.assertEqual(result['activity']['same_price_streak'],1)
        self.assertEqual(result['activity']['book_nonce'],11)
        self.assertNotIn('PRIVATE',json.dumps(result,allow_nan=False))

    def socket(self,frames):
        ws=websocket.WebSocket(enable_multithread=True);ws.connected=True
        def closed(*args,**kwargs):ws.connected=False
        ws.send=Mock();ws.ping=Mock();ws.pong=Mock();ws.close=Mock();ws.settimeout=Mock()
        ws.send_close=Mock(side_effect=closed)
        source=iter(frames)
        def receive():
            self.assertTrue(ws.readlock.locked())
            value=next(source)
            if isinstance(value,Exception):raise value
            opcode,body=value
            return websocket.ABNF.create_frame(body,opcode)
        ws.recv_frame=Mock(side_effect=receive)
        return ws

    def failed(self,frames):
        stream=LighterBookTicker(92);ws=self.socket(frames)
        with patch('lighter_broker.websocket.create_connection',return_value=ws), \
             patch.object(stream.stop_event,'wait',return_value=True):stream._run()
        rows=transport_snapshot(stream)['interruptions']
        self.assertEqual(len(rows),1);self.assertIsNone(stream.quote())
        self.assertNotIn('PRIVATE',json.dumps(rows,allow_nan=False))
        ws.close.assert_called_once()
        return rows[0],stream,ws

    def test_close_control_frame_is_not_json_failure_and_recovers_with_fresh_snapshot(self):
        close_payload=(1000).to_bytes(2,'big')+b'PRIVATE server reason'
        first=self.socket([(1,json.dumps(snapshot())),(9,b'PRIVATE ping'),(8,close_payload)])
        second=self.socket([(1,json.dumps(snapshot()))]);stream=LighterBookTicker(92)
        def accepted():
            if stream.reconnects:stream.stop_event.set()
        stream.on_quote=accepted
        with patch('lighter_broker.websocket.create_connection',side_effect=[first,second]), \
             patch.object(stream.stop_event,'wait',return_value=False):stream._run()
        row=transport_snapshot(stream)['interruptions'][0];context=row['context']
        self.assertEqual(row['error_code'],'REMOTE_CLOSE')
        self.assertEqual(context['opcode'],8);self.assertEqual(context['close_code'],1000)
        self.assertEqual(context['close_reason_length'],len(close_payload)-2)
        self.assertEqual(context['phase'],'receive');self.assertFalse(context['socket_connected'])
        self.assertEqual(context['book_messages'],1);self.assertEqual(context['data_messages'],1)
        self.assertEqual(context['app_pings'],0)
        first.pong.assert_called_once_with(b'PRIVATE ping');first.send_close.assert_called_once()
        self.assertGreaterEqual(row['recovered_ms'],row['time_ms'])
        self.assertNotIn('PRIVATE',json.dumps(row));self.assertEqual(stream.status()['state'],'streaming')
        self.assertEqual(stream.reconnects,1);self.assertIsNotNone(stream.quote())

    def test_empty_text_data_is_distinct_from_close_frame(self):
        row,_,_=self.failed([(1,b'')]);context=row['context']
        self.assertEqual(row['error_code'],'EMPTY_MESSAGE');self.assertEqual(context['phase'],'decode')
        self.assertEqual(context['opcode'],1);self.assertTrue(context['payload_empty'])
        self.assertEqual(context['payload_length'],0);self.assertNotIn('close_code',context)

    def test_invalid_json_keeps_only_shape_length_and_error_position(self):
        for payload,shape in [(b'<html>PRIVATE</html>','markup_like'),(b'{"PRIVATE":','object_like'),
                              (b'  \r\n ','whitespace_prefix')]:
            with self.subTest(shape=shape):
                row,_,_=self.failed([(1,payload)]);context=row['context']
                self.assertEqual(row['error_code'],'INVALID_RESPONSE')
                self.assertEqual(row['exception_type'],'JSONDecodeError')
                self.assertEqual(context['phase'],'decode');self.assertEqual(context['payload_shape'],shape)
                self.assertEqual(context['payload_length'],len(payload))
                self.assertIn('json_error_position',context);self.assertIn('json_error_column',context)

    def test_invalid_text_utf8_is_rejected_by_the_library_before_data_is_returned(self):
        row,_,_=self.failed([(1,b'\xffPRIVATE')]);context=row['context']
        self.assertEqual(row['exception_type'],'WebSocketPayloadException')
        self.assertEqual(row['error_code'],'INVALID_RESPONSE');self.assertEqual(context['phase'],'receive')
        self.assertNotIn('opcode',context);self.assertNotIn('payload_length',context)
        self.assertNotIn('decode_error_start',context)

    def test_binary_json_utf8_failure_has_byte_position_and_keeps_raw_bytes_private(self):
        row,_,_=self.failed([(2,b'\xffPRIVATE')]);context=row['context']
        self.assertEqual(row['exception_type'],'UnicodeDecodeError')
        self.assertEqual(row['error_code'],'INVALID_RESPONSE');self.assertEqual(context['decode_error_start'],0)
        self.assertEqual(context['decode_error_end'],1)

    def test_valid_json_with_wrong_root_type_has_separate_diagnosis(self):
        row,_,_=self.failed([(2,b'[{"PRIVATE":1}]')]);context=row['context']
        self.assertEqual(row['error_code'],'MESSAGE_NOT_OBJECT')
        self.assertEqual(context['phase'],'validate_message');self.assertEqual(context['json_type'],'array')

    def test_receive_timeout_does_not_blame_or_export_the_previous_message(self):
        row,_,_=self.failed([(1,json.dumps(snapshot())),TimeoutError('PRIVATE proxy URL')]);context=row['context']
        self.assertEqual(row['error_code'],'TIMEOUT');self.assertEqual(context['phase'],'receive')
        self.assertEqual(context['book_messages'],1);self.assertIn('since_last_book_ms',context)
        self.assertNotIn('payload_length',context);self.assertNotIn('opcode',context)
        self.assertNotIn('message_type',context);self.assertNotIn('message_gap_ms',context)

    def test_handshake_failure_has_http_status_without_body_url_or_headers(self):
        stream=LighterBookTicker(92)
        error=websocket.WebSocketBadStatusException('PRIVATE URL',status_code=403,resp_body=b'PRIVATE body')
        with patch('lighter_broker.websocket.create_connection',side_effect=error), \
             patch.object(stream.stop_event,'wait',return_value=True):stream._run()
        row=transport_snapshot(stream)['interruptions'][0]
        self.assertEqual(row['context']['phase'],'connect');self.assertEqual(row['http_status'],403)
        self.assertNotIn('payload_length',row['context']);self.assertNotIn('PRIVATE',json.dumps(row))

    def test_application_ping_still_gets_one_pong_and_is_not_a_book_quote(self):
        row,_,ws=self.failed([(1,b'{"type":"ping"}'),TimeoutError('PRIVATE')])
        self.assertEqual(ws.send.call_count,2)
        self.assertEqual(json.loads(ws.send.call_args.args[0]),{'type':'pong'})
        self.assertEqual(row['context']['app_pings'],1);self.assertEqual(row['context']['book_messages'],0)

    def test_idle_socket_keeps_alive_past_two_minutes_without_refreshing_book_or_notifying_strategy(self):
        clock=[0.];stream=LighterBookTicker(92);ws=self.socket([]);responded=0
        notifications=Mock();stream.on_quote=notifications
        def receive():
            nonlocal responded
            if ws.recv_frame.call_count==1:
                return websocket.ABNF.create_frame(json.dumps(snapshot()),1)
            if ws.ping.call_count>responded:
                responded=ws.ping.call_count;clock[0]+=.01
                return websocket.ABNF.create_frame(ws.ping.call_args.args[0],10)
            clock[0]+=5
            if clock[0]>=135:stream.stop_event.set()
            raise websocket.WebSocketTimeoutException('PRIVATE')
        ws.recv_frame=Mock(side_effect=receive)
        with patch('lighter_broker.websocket.create_connection',return_value=ws), \
             patch('lighter_broker.time.perf_counter',side_effect=lambda:clock[0]), \
             patch('lighter_broker.time.time',side_effect=lambda:1000+clock[0]):stream._run()
        self.assertEqual(stream.reconnects,0);self.assertEqual(stream.interruption_snapshot(),[])
        self.assertEqual(ws.ping.call_count,6);self.assertEqual(responded,6)
        notifications.assert_called_once();self.assertEqual(stream.value['received_ms'],1000000)
        self.assertEqual(stream.value['source_sequence'],'1:10');self.assertIsNone(stream.quote(max_age_ms=3000))
        evidence=transport_snapshot(stream)['heartbeat']
        self.assertEqual(evidence['client_pings'],6);self.assertEqual(evidence['control_pongs'],6)
        self.assertAlmostEqual(evidence['heartbeat_rtt_ms'],10)
        with patch('lighter_broker.time.perf_counter',return_value=135.06):activity=transport_snapshot(stream)['activity']
        self.assertEqual(activity['book_messages'],1);self.assertEqual(activity['data_messages'],1)
        self.assertEqual(activity['client_pings'],6);self.assertEqual(activity['last_message_type'],'control_pong')
        self.assertEqual(activity['since_last_book_ms'],135060)
        self.assertLess(activity['pong_age_ms'],20000)
        self.assertEqual(stream.value['received_ms'],1000000)  # Heartbeats never renew a quote.

    def test_book_activity_measures_real_recovery_gap_and_does_not_export_private_content(self):
        stream=LighterBookTicker(92);first=snapshot()
        with patch('lighter_broker.time.time',return_value=1796303493):stream.handle(first,received_counter=100)
        update=snapshot();update['type']='update/order_book'
        update['order_book'].update(offset=2,nonce=11,begin_nonce=10)
        stream.handle(update,received_counter=103.5)
        with patch('lighter_broker.time.perf_counter',return_value=104):activity=transport_snapshot(stream)['activity']
        self.assertEqual(activity['book_messages'],2);self.assertEqual(activity['book_gap_ms'],3500)
        self.assertEqual(activity['max_book_gap_ms'],3500);self.assertEqual(activity['since_last_book_ms'],500)
        self.assertGreater(activity['last_book_ms'],1e12)

    def test_missing_or_unmatched_pong_reconnects_even_while_book_messages_continue(self):
        for unmatched in (False,True):
            with self.subTest(unmatched=unmatched):
                clock=[0.];stream=LighterBookTicker(92);ws=self.socket([]);nonce=9
                def receive():
                    nonlocal nonce
                    clock[0]+=5;nonce+=1
                    if unmatched and nonce==15:return websocket.ABNF.create_frame(b'PRIVATE wrong pong',10)
                    row=snapshot();row['order_book'].update(offset=nonce,nonce=nonce)
                    return websocket.ABNF.create_frame(json.dumps(row),1)
                ws.recv_frame=Mock(side_effect=receive)
                with patch('lighter_broker.websocket.create_connection',return_value=ws), \
                     patch('lighter_broker.time.perf_counter',side_effect=lambda:clock[0]), \
                     patch.object(stream.stop_event,'wait',return_value=True):stream._run()
                self.assertEqual(stream.reconnects,1);self.assertIsNone(stream.quote())
                row=transport_snapshot(stream)['interruptions'][0]
                self.assertEqual(row['error_code'],'HEARTBEAT_TIMEOUT');self.assertEqual(row['context']['phase'],'heartbeat')
                self.assertEqual(row['context']['client_pings'],1);self.assertGreater(row['context']['book_messages'],1)
                self.assertGreaterEqual(row['context']['pending_ping_ms'],20000)
                self.assertNotIn('payload_length',row['context']);self.assertNotIn('PRIVATE',json.dumps(row))

    def test_close_reason_exports_only_fixed_timeout_category(self):
        row,_,_=self.failed([(8,(1000).to_bytes(2,'big')+b'PRIVATE read timeout')])
        self.assertEqual(row['context']['close_reason_category'],'timeout')

    def test_fragmented_text_is_still_assembled_before_json_decode(self):
        stream=LighterBookTicker(92);wire=json.dumps(snapshot()).encode()
        ws=self.socket([])
        ws.recv_frame=Mock(side_effect=[websocket.ABNF(fin=0,opcode=1,data=wire[:10]),
                                        websocket.ABNF(fin=1,opcode=0,data=wire[10:])])
        stream.on_quote=stream.stop_event.set
        with patch('lighter_broker.websocket.create_connection',return_value=ws):stream._run()
        self.assertEqual(stream.reconnects,0);self.assertEqual(stream.interruption_snapshot(),[])
        self.assertEqual(stream.quote()['source_sequence'],'1:10')

    def test_intentional_shutdown_does_not_add_a_network_failure(self):
        stream=LighterBookTicker(92);ws=self.socket([])
        def stopping():
            stream.stop_event.set()
            raise ConnectionError('PRIVATE intentional close')
        ws.recv_frame=Mock(side_effect=stopping)
        with patch('lighter_broker.websocket.create_connection',return_value=ws):stream._run()
        self.assertEqual(stream.interruption_snapshot(),[])


class StreamContextPrivacyTests(unittest.TestCase):
    def test_export_rechecks_enum_types_ranges_and_drops_raw_content(self):
        raw=dict(phase='receive',opcode=8,close_code=1000,payload_empty=False,
            socket_connected=True,expected_nonce=123,data_messages=1,
            payload='PRIVATE',close_reason='PRIVATE',url='PRIVATE',headers={'Authorization':'PRIVATE'},
            exception='PRIVATE',message_type='PRIVATE',json_type=[],payload_type={},
            json_error_position=True,os_error='PRIVATE',payload_length=-1,
            connection_elapsed_ms=float('nan'),since_last_book_ms=float('inf'))
        expected=dict(phase='receive',opcode=8,close_code=1000,payload_empty=False,
            socket_connected=True,expected_nonce=123,data_messages=1)
        self.assertEqual(safe_stream_context(raw),expected)
        row=safe_interruptions([dict(time_ms=1,error_code='REMOTE_CLOSE',context=raw)])[0]
        self.assertEqual(row['context'],expected);self.assertNotIn('PRIVATE',json.dumps(row))
        self.assertEqual(safe_stream_context(None),{})
