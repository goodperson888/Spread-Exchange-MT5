"""Replay settled funding and an IOC partial fill with an indivisible MT5 lot."""
import copy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock

import _test_runtime
from close_quantities import legal_reduction
from execution_diagnostics import build_report
from lighter_broker import Lighter
from liquidity_guard import close_preview
from trading_brokers import PaperBroker
from trading_engine import Engine
from trading_store import Store
from test_trading_engine import config,quote


class FundingBoundaryTests(unittest.TestCase):
    def test_trade_history_accepts_seconds_and_milliseconds_with_exact_window_filter(self):
        client=Lighter(dict(account_index=123));client.spec=Mock(return_value=dict(market_id=92))
        session=Mock();session.call.side_effect=lambda value:value
        start=1796110340517;end=start+3600000
        base=dict(market_id=92,ask_account_id=123,bid_account_id=42,is_maker_ask=False,
            ask_id=998,bid_id=3,size='1',price='3500',taker_fee=0,integrator_taker_fee=0)
        session.pages.return_value=[dict(base,trade_id=i,timestamp=at) for i,at in enumerate(
            (start//1000,start//1000+1,end,end+1))]
        client.sdk=Mock(return_value=session)
        rows=client.trade_history('XAU',start,end)
        self.assertEqual([r['id'] for r in rows],['1','2'])
        self.assertEqual([r['time'] for r in rows],[(start//1000+1)*1000,end])
        self.assertEqual(client.trades('XAU','998')[1]['time'],(start//1000+1)*1000)

    def test_seconds_window_and_signed_payments_are_normalized_to_exact_milliseconds(self):
        client=Lighter({});client.spec=Mock(return_value=dict(market_id=92))
        session=Mock();session.call.side_effect=lambda value:value
        start=1796110340517;end=start+3600000
        session.pages.return_value=[dict(market_id=92,timestamp=start//1000,change='99'),
            dict(market_id=92,timestamp=start//1000+3600,change='.51'),
            dict(market_id=92,timestamp=end+1,change='99'),
            dict(market_id=92,timestamp=start+1000,change='-.07')]
        client.sdk=Mock(return_value=session)
        rows=client.income('XAU',start,end)
        self.assertEqual([r['income'] for r in rows],[.51,-.07])
        self.assertEqual(rows[0]['time'],(start//1000+3600)*1000)
        session.pages.assert_called_once_with('position_funding',dict(market_ids=[92],side='short',
            start_timestamp=start//1000,end_timestamp=end//1000+1,limit=100),'position_fundings')

    def test_lighter_long_funding_queries_the_long_side(self):
        client=Lighter({});client.spec=Mock(return_value=dict(market_id=92))
        session=Mock();session.call.return_value=[];client.sdk=Mock(return_value=session)
        client.income('PAXG',1796110340517,1796114000000,side='long')
        self.assertEqual(session.pages.call_args.args[1]['side'],'long')

    def test_mismatched_market_and_nonfinite_changes_cannot_look_like_zero_funding(self):
        for row in (dict(market_id=1,timestamp=1796110400,change='.51'),
                    dict(market_id=92,timestamp=1796110400,change='NaN')):
            client=Lighter({});client.spec=Mock(return_value=dict(market_id=92))
            session=Mock();session.call.side_effect=lambda value:value;session.pages.return_value=[row]
            client.sdk=Mock(return_value=session)
            with self.assertRaises(ValueError):client.income('XAU',1796110340517,1796114000000)


class LegalCloseTests(unittest.TestCase):
    def test_legal_step_and_leftover_are_both_respected_without_growing_ownership(self):
        for args,expected in [((.8669,1,1,1),1),((1.8669,3,1,1),1),
                ((.4,1,.1,.1),.4),((.6,1,.5,.1),.5),((.8669,.999999999999,1,1),1)]:
            with self.subTest(args=args):self.assertEqual(legal_reduction(*args),expected)
        with self.assertRaises(ValueError):legal_reduction(2,1,1,1)

    def test_partial_lighter_close_never_sends_point008669_lots_to_mt5(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        directory=temporary.name
        store=Store(Path(directory)/'journal.db');self.addCleanup(store.close)
        c=config();c['execution']['mode']='live';c['execution']['close_retry_limit']=3
        broker=PaperBroker();engine=Engine(store,broker);engine.start(c)
        p=dict(qty=1,lots=.01,contract=100);engine.tick(c,p,quote(c));g=engine.active()[0]
        engine.mt5_close_rules=dict(symbol=g['mt5_symbol'],minimum=1.,step=1.)
        sent=[]
        def submit(order):
            saved=store.load()
            self.assertTrue(any(x['id']==order['id'] for x in saved['orders']))
            sent.append(copy.deepcopy(order));count=sum(x['leg']==order['leg'] for x in sent)
            if count==1:
                return dict(status='done',qty=0 if order['leg']=='mt5' else .8669,
                    price=0 if order['leg']=='mt5' else order['reference'],submitted=order['leg']!='mt5')
            if order['leg']=='mt5':self.assertEqual(order['requested']/100,.01)
            return PaperBroker.submit(broker,order)
        broker.submit=submit;engine.request_close(g['id'])
        for _ in range(3):engine.close_group(g,quote(c))
        self.assertEqual(g['status'],'closed');self.assertEqual(engine.amounts(g),dict(mt5=0,binance=0))
        self.assertEqual([o['requested'] for o in sent if o['leg']=='mt5'],[1,1])
        self.assertAlmostEqual([o['requested'] for o in sent if o['leg']=='binance'][-1],.1331)
        adjusted=next(o for o in build_report(engine.state,store.events())['orders'] if o.get('quantity_adjustment'))
        self.assertAlmostEqual(adjusted['quantity_adjustment']['requested'],.8669)
        self.assertEqual(adjusted['quantity_adjustment']['adjusted'],1)


class ClosePreviewTests(unittest.TestCase):
    def test_local_book_shows_raw_and_usage_capacity_with_freshness_and_protection(self):
        c=config();q=quote(c);now=q['time_ms']
        g=dict(status='open',parameters=dict(c['strategy'],liquidity_max_usage_percent=80,
            max_slippage_usd=.5,unwind_slippage_usd=2),costs=dict(usdt_usd=1))
        book=dict(received_ms=now,bids=[(4304,1)],asks=[(4304.1,.4),(4304.4,.2),(4305,2)])
        q['mt5']['observed_ms']=now
        r=close_preview(g,q,book,dict(mt5=1,binance=1),now)
        self.assertEqual(r['state'],'insufficient');self.assertAlmostEqual(r['available'],.6)
        self.assertAlmostEqual(r['allowed'],.48);self.assertEqual(r['slippage_usd'],.5)
        r=close_preview(g,q,book,dict(mt5=0,binance=1),now)
        self.assertEqual(r['state'],'ready');self.assertAlmostEqual(r['available'],2.6)
        self.assertEqual(r['slippage_usd'],2);self.assertIn('vwap',r)
        self.assertEqual(close_preview(g,q,book,dict(mt5=1,binance=1),now+60000)['state'],'unavailable')
        self.assertEqual(close_preview(g,q,book,dict(mt5=1,binance=0),now)['state'],'flat')


if __name__=='__main__':unittest.main()
