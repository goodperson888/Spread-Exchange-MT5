import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import _test_runtime
from market_push import QuotePump, QuoteEvents, TickFreshness, milliseconds
from native_pair import NativePairPump
from mt5_pool import PoolPump
from mt5_pool_config import candidates
from quote_fallback import BackgroundRead
from execution_latency import LatencyStats
from test_trading_engine import config
from test_pair_combinations import native_config
from test_mt5_pool import config as pool_config


def eventually(check, timeout=2):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        if check():return True
        threading.Event().wait(.002)
    return False


class BackgroundReadTests(unittest.TestCase):
    def test_denied_schedule_keeps_cache_and_request_history_is_bounded_and_sanitized(self):
        wake=threading.Event();loader=Mock(side_effect=[ValueError('PRIVATE URL'),*range(40)])
        source=BackgroundRead(loader,wake,'test-private-name',retry_seconds=0,source='exchange_rest')
        self.addCleanup(source.close);source.value='cached'
        for _ in range(10):self.assertEqual(source.read(0,allowed=False),('cached',None))
        loader.assert_not_called()
        for _ in range(40):
            wake.clear();source.read(0);self.assertTrue(wake.wait(1))
        rows=source.history_snapshot();self.assertEqual(len(rows),32)
        self.assertEqual(source.status(0)['requests'],40)
        self.assertGreaterEqual(rows[-1]['worker_queue_ms'],0)
        self.assertGreaterEqual(rows[-1]['completed_ms'],rows[-1]['worker_started_ms'])
        import json
        self.assertNotIn('PRIVATE',json.dumps(rows));self.assertNotIn('test-private-name',json.dumps(rows))

    def test_status_is_memory_only_and_records_refresh_wait_and_request_time(self):
        entered=threading.Event();release=threading.Event();wake=threading.Event();clock=[100.]
        def load():entered.set();release.wait(2);return {'bid':1}
        loader=Mock(side_effect=load);source=BackgroundRead(loader,wake,'test-status')
        self.addCleanup(source.close);self.addCleanup(release.set)
        with patch('quote_fallback.time.monotonic',side_effect=lambda:clock[0]):
            self.assertEqual(source.status(5)['requests'],0);loader.assert_not_called()
            source.read(5);self.assertTrue(entered.wait(1));clock[0]=101.25
            status=source.status(5)
            self.assertTrue(status['in_flight']);self.assertEqual(status['elapsed_ms'],1250)
            self.assertEqual(status['requests'],1)
            for _ in range(10):source.status(5)
            loader.assert_called_once();release.set();self.assertTrue(wake.wait(1))
            status=source.status(5)
            self.assertFalse(status['in_flight']);self.assertEqual(status['request_ms'],1250)
            self.assertEqual(status['retry_ms'],5000)

    def test_slow_read_is_single_flight_and_close_discards_late_result(self):
        entered=threading.Event();release=threading.Event();finished=threading.Event();wake=threading.Event()
        def load():
            entered.set();release.wait(2);finished.set();return 'late'
        loader=Mock(side_effect=load);source=BackgroundRead(loader,wake,'test-fallback')
        self.addCleanup(source.close);self.addCleanup(release.set)
        self.assertEqual(source.read(0),(None,None));self.assertTrue(entered.wait(1))
        for _ in range(100):self.assertEqual(source.read(0),(None,None))
        loader.assert_called_once()
        source.close();release.set();self.assertTrue(finished.wait(1))
        self.assertTrue(eventually(lambda:not source.thread.is_alive()))
        self.assertIsNone(source.value);self.assertFalse(wake.is_set())

    def test_error_retry_is_bounded_and_recovers_without_replacing_source(self):
        wake=threading.Event();loader=Mock(side_effect=[ValueError('offline'),{'bid':1}])
        source=BackgroundRead(loader,wake,'test-retry');self.addCleanup(source.close)
        with patch('quote_fallback.time.monotonic',return_value=100):
            source.read(.05);self.assertTrue(wake.wait(1));wake.clear()
            value,error=source.read(.05)
            self.assertIsNone(value);self.assertIsInstance(error,ValueError)
            loader.assert_called_once()
        with patch('quote_fallback.time.monotonic',return_value=101):
            source.read(.05);self.assertTrue(wake.wait(1))
            self.assertEqual(source.read(.05),({'bid':1},None))
        self.assertEqual(loader.call_count,2)


class IntakeTests(unittest.TestCase):
    def exchange_pump(self):
        c=config();c['mt5']['adapter']='native';c['execution']['poll_ms']=5000
        at=milliseconds();bridge=Mock();bridge.quote.return_value=None
        stream=Mock();stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at)
        terminal=Mock();wake=threading.Event();events=QuoteEvents();history=Mock()
        pump=QuotePump(c,Mock(),stream,terminal,bridge,Mock(),history,wake,quote_events=events)
        self.addCleanup(pump.close)
        return pump,bridge,stream,terminal,wake,events,history

    def block(self,mock,result):
        entered=threading.Event();release=threading.Event()
        def delayed(*args,**kwargs):entered.set();release.wait(3);return result
        mock.side_effect=delayed;self.addCleanup(release.set)
        return entered,release

    def test_lighter_recovery_refreshes_before_old_five_second_cooldown_without_touching_ws(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.exchange.name='Lighter';pump.exchange.quote_rest_interval=5
        pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
        at=milliseconds();clock=time.monotonic()
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-1100,received_ms=at-1100)
        pump.rest_fallback.completed=clock-1.1;pump.rest_fallback.request_ms=1000
        entered,release=self.block(pump.exchange.quote,dict(bid=4307,ask=4307.2,time_ms=at,received_ms=at))
        budget=dict(used=12,read_limit=46,backoff_ms=0)
        with patch('lighter_broker.REQUEST_BUDGET.status',return_value=budget):
            pump.collect(background=True);self.assertTrue(entered.wait(1))
            for _ in range(30):pump.collect(background=True)
        self.assertEqual(pump.read()[0]['binance']['bid'],4306)
        self.assertTrue(pump.read()[0]['valid']);pump.exchange.quote.assert_called_once()
        self.assertEqual(pump.refresh_policy['interval_ms'],1000)
        self.assertEqual(pump.refresh_policy['lead_ms'],1100)
        self.assertFalse(release.is_set());terminal.call.assert_not_called();history.assert_not_called()

    def test_lighter_prepares_for_next_mt5_tick_before_existing_pair_loses_alignment(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.exchange.name='Lighter';pump.exchange.quote_rest_interval=5
        pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
        at=milliseconds();pump.rest_fallback.request_ms=610
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at-400,observed_ms=at-400)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-1250,received_ms=at-1250)
        entered,release=self.block(pump.exchange.quote,dict(bid=4307,ask=4307.2,time_ms=at+610,received_ms=at+610))
        budget=dict(used=38,read_limit=46,backoff_ms=0)
        with patch('lighter_broker.REQUEST_BUDGET.status',return_value=budget),patch('market_push.milliseconds',return_value=at) as clock:
            # The current pair is only 850 ms apart, but a new MT5 tick can
            # exceed the 2 s limit in 750 ms, before a reactive read can finish.
            pump.collect(background=True);self.assertTrue(entered.wait(1))
            self.assertTrue(pump.refresh_policy['urgent']);self.assertTrue(pump.read()[0]['valid'])
            clock.return_value=at+610;release.set();self.assertTrue(eventually(lambda:not pump.rest_fallback.busy))
            pump.collect(background=True);self.assertEqual(pump.read()[0]['binance']['bid'],4306)
            clock.return_value=at+850;bridge.quote.return_value.update(time_ms=at+850,observed_ms=at+850)
            pump.collect(background=True);q=pump.read()[0]
            self.assertTrue(q['valid']);self.assertEqual(q['binance_transport'],'REST 回退')
            self.assertEqual(q['binance']['observed_ms'],at+610)
            self.assertFalse(pump.health_pending);pump.exchange.quote.assert_called_once()

    def test_quiet_pair_prefetches_without_renewing_old_tick_and_uses_same_price_snapshot(self):
        pump,bridge,stream,*_=self.exchange_pump();pump.exchange.name='Lighter';pump.exchange.quote_rest_interval=5
        pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
        at=milliseconds()
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at-1400,observed_ms=at-1400)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-1300,received_ms=at-1300)
        pump.exchange.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at,received_ms=at)
        with patch('lighter_broker.REQUEST_BUDGET.status',return_value=dict(used=1,read_limit=46,backoff_ms=0)),patch('market_push.milliseconds',return_value=at) as clock:
            pump.collect(background=True);self.assertTrue(eventually(lambda:not pump.rest_fallback.busy))
            self.assertEqual(pump.read()[0]['binance']['observed_ms'],at-1300)
            clock.return_value=at+850;bridge.quote.return_value.update(time_ms=at+850,observed_ms=at+850)
            pump.collect(background=True);q=pump.read()[0]
            self.assertTrue(q['valid']);self.assertEqual(q['binance_transport'],'REST 回退')
            self.assertEqual(q['binance']['observed_ms'],at);pump.exchange.quote.assert_called_once()

    def test_lighter_slow_read_does_not_spend_recovery_slots_too_early_or_hide_expiry(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.exchange.name='Lighter';pump.exchange.quote_rest_interval=5
        pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
        at=milliseconds();pump.rest_fallback.request_ms=1250
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-900,received_ms=at-900)
        entered,release=self.block(pump.exchange.quote,dict(bid=4307,ask=4307.2,time_ms=at+1500))
        budget=dict(used=38,read_limit=46,backoff_ms=0)
        with patch('lighter_broker.REQUEST_BUDGET.status',return_value=budget),patch('market_push.milliseconds',return_value=at) as clock:
            pump.collect(background=True);pump.exchange.quote.assert_not_called()
            self.assertEqual(pump.refresh_policy['reserved_reads'],12)
            clock.return_value=at+350;pump.collect(background=True);self.assertTrue(entered.wait(1))
            clock.return_value=at+1200;bridge.quote.return_value.update(time_ms=at+1200,observed_ms=at+1200)
            pump.collect(background=True);q=pump.read()[0]
            self.assertFalse(q['valid']);self.assertIn('LOCAL_SKEW',q['quote_health']['issues'])
            self.assertEqual(q['binance']['observed_ms'],at-900);pump.exchange.quote.assert_called_once()

    def test_depth_tracks_only_matching_rest_quote_and_yields_to_newer_ws(self):
        from lighter_broker import Lighter
        pump,bridge,stream,*_=self.exchange_pump();pump.exchange=Lighter({})
        now=milliseconds();pump.exchange.depth=Mock(return_value=dict(bids=[[105,2],[104,3]],asks=[[106,4]],time_ms=now))
        market=pump.exchange.quote(pump.config['symbol'])
        pump.latest=dict(binance_transport='REST 回退',binance=dict(market,observed_ms=now))
        stream.depth_snapshot.return_value=dict(received_ms=now-2100)
        with patch('market_push.milliseconds',return_value=now):
            self.assertEqual(pump.depth_snapshot()['bids'],((105,2),(104,3)))
            pump.latest['binance']['bid']=101;self.assertIsNone(pump.depth_snapshot())
            pump.latest['binance']['bid']=105
        with patch('market_push.milliseconds',return_value=now+60000):self.assertIsNone(pump.depth_snapshot())
        stream.depth_snapshot.return_value=dict(received_ms=now+1)
        self.assertEqual(pump.depth_snapshot(),stream.depth_snapshot.return_value)
        pump.exchange.depth.assert_called_once()

    def test_lighter_reserves_budget_and_backoff_blocks_dispatch_but_not_healthy_ws(self):
        for used,backoff,reason in [(40,0,'RESERVE'),(46,0,'RESERVE'),(1,60000,'BACKOFF')]:
            with self.subTest(reason=reason,used=used):
                pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
                pump.exchange.name='Lighter';pump.exchange.quote_rest_interval=5;at=milliseconds()
                pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
                bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
                stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-1600,received_ms=at-1600)
                with patch('lighter_broker.REQUEST_BUDGET.status',return_value=dict(used=used,read_limit=46,backoff_ms=backoff)):
                    pump.collect(background=True)
                    self.assertTrue(pump.read()[0]['valid'])
                    self.assertEqual(pump.refresh_policy['reason'],reason)
                    stream.quote.return_value=None;pump.collect(background=True)
                health=pump.waiting_snapshot()['quote_health']
                self.assertFalse(health['refresh_policy']['allowed'])
                self.assertEqual(health['refresh_policy']['reason'],reason)
                self.assertIsNone(pump.read()[0]);pump.exchange.quote.assert_not_called()

    def test_healthy_lighter_ticks_schedule_no_rest_reads(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.exchange.name='Lighter';pump.exchange.quote_rest_interval=5
        at=milliseconds();bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        for n in range(30):
            stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at+n,received_ms=at+n)
            pump.collect(background=True)
        pump.exchange.quote.assert_not_called()

    def test_invalid_lighter_alignment_can_use_recovery_slots_without_refreshing_old_quote(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.exchange.name='Lighter';pump.exchange.quote_rest_interval=5;at=milliseconds()
        pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-2100,received_ms=at-2100)
        entered,release=self.block(pump.exchange.quote,dict(bid=4307,ask=4307.2,time_ms=at,received_ms=at))
        with patch('lighter_broker.REQUEST_BUDGET.status',return_value=dict(used=34,read_limit=46,backoff_ms=0)):
            pump.collect(background=True);self.assertTrue(entered.wait(1))
            self.assertFalse(pump.read()[0]['valid']);self.assertEqual(pump.read()[0]['binance']['observed_ms'],at-2100)
            self.assertEqual(pump.refresh_policy['reserved_reads'],6)
            self.assertEqual(pump.refresh_policy['reason'],'RECOVERY_PRIORITY')
            release.set();self.assertTrue(eventually(lambda:not pump.rest_fallback.busy));pump.collect(background=True)
        self.assertTrue(pump.read()[0]['valid']);self.assertEqual(pump.read()[0]['binance']['bid'],4307)
        pump.exchange.quote.assert_called_once();terminal.call.assert_not_called()

    def test_alignment_prefetch_is_early_single_flight_and_never_replaces_usable_ws(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
        pump.exchange.quote_rest_interval=5;at=milliseconds()
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-1600,received_ms=at-1600)
        entered,release=self.block(pump.exchange.quote,dict(bid=4307,ask=4307.2,time_ms=at,received_ms=at))
        with patch('market_push.milliseconds',return_value=at):
            pump.collect(background=True);self.assertTrue(entered.wait(1))
            self.assertTrue(pump.read()[0]['valid']);self.assertEqual(pump.read()[0]['binance']['bid'],4306)
            for _ in range(10):pump.collect(background=True)
        pump.exchange.quote.assert_called_once();self.assertFalse(release.is_set())
        release.set();self.assertTrue(eventually(lambda:not pump.rest_fallback.busy))
        with patch('market_push.milliseconds',return_value=at):pump.collect(background=True)
        self.assertEqual(pump.read()[0]['binance']['bid'],4306)
        self.assertEqual(pump.refresh_trigger,'ALIGNMENT_HEADROOM')
        # WS is still younger than the age limit, but has failed alignment.
        bridge.quote.return_value.update(time_ms=at+700,observed_ms=at+700)
        with patch('market_push.milliseconds',return_value=at+700):pump.collect(background=True)
        self.assertTrue(pump.read()[0]['valid']);self.assertEqual(pump.read()[0]['binance']['bid'],4307)
        self.assertEqual(pump.read()[0]['binance_transport'],'REST 回退')
        pump.exchange.quote.assert_called_once();terminal.call.assert_not_called();history.assert_not_called()
        # A new WS update takes precedence over the already completed REST.
        stream.quote.return_value=dict(bid=4308,ask=4308.2,time_ms=at+700,received_ms=at+700)
        with patch('market_push.milliseconds',return_value=at+700):pump.collect(background=True)
        self.assertEqual(pump.read()[0]['binance']['bid'],4308)

    def test_prefetch_failure_does_not_invalidate_ws_and_old_cache_is_not_used(self):
        from trading_brokers import ApiError
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.config['strategy'].update(max_quote_age_ms=3000,max_clock_skew_ms=2000)
        pump.exchange.quote_rest_interval=5;at=milliseconds()
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at-1600,received_ms=at-1600)
        pump.exchange.quote.side_effect=ApiError('LIGHTER_RATE_LIMIT','PRIVATE')
        with patch('market_push.milliseconds',return_value=at):pump.collect(background=True)
        self.assertTrue(eventually(lambda:not pump.rest_fallback.busy))
        with patch('market_push.milliseconds',return_value=at):pump.collect(background=True)
        self.assertTrue(pump.read()[0]['valid']);self.assertEqual(pump.read()[2],'')
        pump.rest_fallback.value=dict(bid=4200,ask=4201,time_ms=at-60000,observed_ms=at-60000)
        bridge.quote.return_value.update(time_ms=at+700,observed_ms=at+700)
        with patch('market_push.milliseconds',return_value=at+700):pump.collect(background=True)
        q=pump.read()[0];self.assertFalse(q['valid']);self.assertEqual(q['binance']['bid'],4306)
        self.assertEqual(q['quote_health']['refresh_failure']['error_code'],'LIGHTER_RATE_LIMIT')
        self.assertEqual(q['quote_health']['refresh_requests'],1);pump.exchange.quote.assert_called_once()

    def test_mt5_alignment_failure_and_fresh_ws_never_trigger_exchange_prefetch(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        at=milliseconds();pump.exchange.quote_rest_interval=5
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=at,received_ms=at)
        with patch('market_push.milliseconds',return_value=at):pump.collect(background=True)
        stream.quote.return_value.update(time_ms=at+2500,received_ms=at+2500)
        with patch('market_push.milliseconds',return_value=at+2500):pump.collect(background=True)
        self.assertFalse(pump.read()[0]['valid']);pump.exchange.quote.assert_not_called()

    def test_old_rest_cache_is_a_gap_not_a_strategy_quote_and_push_recovers_without_waiting(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        pump.exchange.quote_rest_interval=5
        at=milliseconds();bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        pump.collect(background=True);original=pump.read()[0];version=pump.read()[1]
        stale=dict(bid=4206,ask=4206.2,time_ms=at-60000,observed_ms=at-60000)
        pump.rest_fallback.value=stale;pump.rest_fallback.completed=time.monotonic()-60
        stream.quote.return_value=None
        entered,release=self.block(pump.exchange.quote,dict(bid=4207,ask=4207.2,time_ms=at))
        pump.collect(background=True);self.assertTrue(entered.wait(1))
        self.assertIsNone(pump.read()[0]);self.assertEqual(pump.read()[1],version)
        self.assertIs(pump.latest,original)
        marker=pump.waiting_snapshot()
        self.assertEqual(marker['kind'],'quote_wait');self.assertNotIn('entry',marker);self.assertNotIn('exit',marker)
        self.assertEqual(marker['quote_health']['stage'],'waiting_exchange')
        self.assertIn('A_STALE',marker['quote_health']['issues'])
        self.assertGreaterEqual(marker['quote_health']['a_age_ms'],60000)
        self.assertTrue(marker['refresh']['in_flight'])
        sequence=events.sequence
        for _ in range(10):pump.collect(background=True)
        self.assertEqual(events.sequence,sequence);pump.exchange.quote.assert_called_once()
        self.assertEqual(stale['observed_ms'],at-60000)
        stream.quote.return_value=dict(bid=4308,ask=4308.2,time_ms=milliseconds())
        pump.collect(background=True)
        self.assertIsNone(pump.waiting_snapshot());self.assertEqual(pump.read()[0]['binance']['bid'],4308)
        self.assertFalse(release.is_set());pump.exchange.quote.assert_called_once()
        # A short wait survives the existing coalescer without another write.
        sample=pump._take_sample();self.assertEqual(sample['gap_before'],marker)
        self.assertNotIn('gap_before',pump.read()[0]);history.assert_not_called()
        self.assertIsNone(pump._take_sample())

    def test_initial_fallback_wait_and_completed_rest_resume_without_blocking_or_extra_read(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump();pump.exchange.quote_rest_interval=5
        at=milliseconds();bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=None
        entered,release=self.block(pump.exchange.quote,dict(bid=4306,ask=4306.2,time_ms=at,received_ms=at))
        pump.collect(background=True);self.assertTrue(entered.wait(1))
        self.assertIsNone(pump.read()[0]);self.assertNotIn('a_age_ms',pump.waiting_snapshot()['quote_health'])
        self.assertGreater(events.sequence,0)
        release.set();self.assertTrue(eventually(lambda:not pump.rest_fallback.busy))
        pump.collect(background=True)
        self.assertTrue(pump.read()[0]['valid']);self.assertEqual(pump.read()[0]['binance_transport'],'REST 回退')
        self.assertIsNone(pump.waiting_snapshot());pump.exchange.quote.assert_called_once()

    def test_exchange_push_bypasses_slow_terminal_read_and_late_poll_cannot_overwrite(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        entered,release=self.block(terminal.call,{'quote':dict(bid=4200,ask=4200.2,time_ms=milliseconds()-100)})
        pump.start();self.assertTrue(entered.wait(1))
        at=milliseconds();bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at,
                                                        transport='EA Socket 推送')
        pump.changed.set();self.assertTrue(wake.wait(1))
        self.assertFalse(release.is_set());self.assertEqual(pump.read()[0]['mt5']['bid'],4300)
        self.assertGreater(events.sequence,0);terminal.call.assert_called_once()
        release.set();self.assertTrue(eventually(lambda:not pump.mt5_fallback.busy))
        self.assertEqual(pump.read()[0]['mt5']['bid'],4300)

    def test_websocket_recovery_bypasses_slow_rest_read(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        at=milliseconds();bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        stream.quote.return_value=None
        entered,release=self.block(pump.exchange.quote,dict(bid=4206,ask=4206.2,time_ms=at))
        pump.start();self.assertTrue(entered.wait(1))
        stream.quote.return_value=dict(bid=4306,ask=4306.2,time_ms=milliseconds())
        pump.changed.set();self.assertTrue(wake.wait(1))
        self.assertTrue(eventually(lambda:pump.read()[0] is not None))
        self.assertEqual(pump.read()[0]['binance']['bid'],4306)
        self.assertFalse(release.is_set());pump.exchange.quote.assert_called_once()
        release.set();self.assertTrue(eventually(lambda:not pump.rest_fallback.busy))
        self.assertEqual(pump.read()[0]['binance']['bid'],4306)

    def test_slow_history_does_not_block_next_quote_or_chart_event(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        at=milliseconds();bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at)
        entered,release=self.block(history,None)
        pump.start();self.assertTrue(entered.wait(1));first=pump.read()[1];wake.clear()
        stream.quote.return_value=dict(bid=4307,ask=4307.2,time_ms=milliseconds())
        stream.on_quote();self.assertTrue(wake.wait(1))
        self.assertGreater(pump.read()[1],first);self.assertEqual(pump.read()[0]['binance']['bid'],4307)
        self.assertGreaterEqual(events.sequence,2);self.assertFalse(release.is_set())

    def test_async_poll_completion_does_not_refresh_unchanged_quote(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        at=milliseconds();terminal.call.return_value={'quote':dict(bid=4300,ask=4300.2,time_ms=at-7200000)}
        pump.collect(background=True);self.assertTrue(pump.changed.wait(1))
        pump.collect(background=True);first=pump.read()[0]['mt5']['observed_ms']
        pump.changed.clear();pump.mt5_fallback.completed=None
        pump.collect(background=True);self.assertTrue(pump.changed.wait(1))
        stream.quote.return_value=dict(bid=4307,ask=4307.2,time_ms=milliseconds())
        pump.collect(background=True)
        self.assertEqual(pump.read()[0]['mt5']['observed_ms'],first)
        self.assertEqual(terminal.call.call_count,2)

    def test_late_poll_superseded_by_push_is_discarded_without_channel_error(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        at=milliseconds()
        entered,release=self.block(terminal.call,{'quote':dict(bid=4200,ask=4200.2,time_ms=at-100)})
        pump.start();self.assertTrue(entered.wait(1))
        bridge.quote.return_value=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at,transport='EA Socket 推送')
        pump.changed.set();self.assertTrue(wake.wait(1))
        release.set();self.assertTrue(eventually(lambda:not pump.mt5_fallback.busy))
        self.assertIsNone(pump.mt5_fallback.error);self.assertIsNone(pump.mt5_fallback.value)
        bridge.quote.return_value=None
        pump.collect(background=True)
        self.assertEqual(pump.read()[0]['mt5']['bid'],4300);self.assertEqual(pump.read()[2],'')

    def test_previously_cached_poll_cannot_regress_a_newer_execution_observation(self):
        pump,bridge,stream,terminal,wake,events,history=self.exchange_pump()
        at=milliseconds();old=dict(bid=4200,ask=4200.2,time_ms=at-100)
        terminal.call.return_value={'quote':old}
        pump.collect(background=True);self.assertTrue(pump.changed.wait(1))
        pump.collect(background=True);first=pump.read()[1]
        pump.mt5_freshness.observe(dict(bid=4300,ask=4300.2,time_ms=at),pump.config['mt5'])
        stream.quote.return_value=dict(bid=4307,ask=4307.2,time_ms=at)
        pump.collect(background=True)
        self.assertEqual(pump.read()[1],first);self.assertEqual(pump.read()[2],'')

    def test_native_pair_push_bypasses_slow_pair_poll_and_requires_both_books(self):
        c=native_config();c['execution']['mt5_quote_poll_ms']=500
        bridge=Mock();books={};bridge.quote.side_effect=lambda settings,age:books.get(settings['symbol'])
        r=SimpleNamespace(config=c,push_bridge=bridge,mt5_freshness=TickFreshness(),store=Mock(),
                          quote_events=QuoteEvents(),market_wake=threading.Event())
        terminal=Mock();pump=NativePairPump(r,terminal);self.addCleanup(pump.close)
        names=(c['pair']['short_symbol'],c['mt5']['symbol']);at=milliseconds()
        old={name:dict(bid=4200,ask=4200.2,time_ms=at-100) for name in names}
        entered,release=self.block(terminal.call,old)
        pump.start();self.assertTrue(entered.wait(1))
        books[names[0]]=dict(bid=4306,ask=4306.2,time_ms=at,observed_ms=at,transport='EA Socket 推送')
        pump.refresh(background=True)
        self.assertIsNone(pump.read()[0])  # Never invent the missing second book.
        books[names[1]]=dict(bid=4300,ask=4300.2,time_ms=at,observed_ms=at,transport='EA Socket 推送')
        pump.changed.set();self.assertTrue(r.market_wake.wait(1))
        self.assertEqual(pump.read()[0]['mt5']['bid'],4300);self.assertFalse(release.is_set())
        terminal.call.assert_called_once()
        release.set();self.assertTrue(eventually(lambda:not pump.fallback.busy))
        self.assertEqual(pump.read()[0]['mt5']['bid'],4300)

    def test_pool_push_bypasses_each_inflight_poll_without_changing_pair_identity(self):
        c=pool_config(2);bridge=Mock();books={}
        bridge.quote.side_effect=lambda settings,age:books.get(settings['account'])
        r=SimpleNamespace(push_bridge=bridge,market_wake=threading.Event(),quote_events=QuoteEvents(),store=Mock())
        contexts={edge:SimpleNamespace(config=fixed) for edge,fixed in candidates(c).items()}
        owner=SimpleNamespace(runtime=r,config=c,endpoints=c['mt5_pool']['endpoints'],contexts=contexts,
                              edges_by_key={},chart_key='t1~t2')
        pump=PoolPump(owner);self.addCleanup(pump.close);reader=Mock();at=milliseconds()
        entered,release=self.block(reader.call,{'quote':dict(bid=4200,ask=4200.2,time_ms=at-100)})
        with patch('mt5_pool.Terminal',return_value=reader):
            pump.start();self.assertTrue(entered.wait(1))
            for i,e in enumerate(owner.endpoints):
                books[e['account']]=dict(bid=4306-i*6,ask=4306.2-i*6,time_ms=at,observed_ms=at,
                                        transport='EA Socket 推送')
                pump.quote_wakes[e['id']].set()
            self.assertTrue(eventually(lambda:pump.read()[0] is not None));q=pump.read()[0]
            self.assertEqual(q['mt5']['bid'],4300);self.assertEqual(q['binance']['bid'],4306)
            self.assertFalse(release.is_set());release.set()
            self.assertTrue(eventually(lambda:all(not f.busy for f in pump.fallbacks.values())))
            self.assertEqual(pump.read()[0]['mt5']['bid'],4300)
            pump.close()


if __name__=='__main__':unittest.main()
