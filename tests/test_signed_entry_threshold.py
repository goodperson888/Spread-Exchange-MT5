"""Signed exchange bases save and trade with the same threshold semantics."""
import tempfile
import unittest
from pathlib import Path

import _test_runtime
import server
from trading_brokers import PaperBroker
from trading_config import validate
from trading_engine import Engine
from trading_store import Store
from test_trading_engine import config, quote


def exchange_config(exchange):
    c = config()
    c['pair'] = dict(id='signed-'+exchange, type='exchange_mt5', exchange=exchange)
    c['symbol'] = 'PAXG' if exchange == 'lighter' else 'PAXGUSDT'
    c['strategy']['entry_spread_usd'] = -15
    return c


class SignedEntryThresholdTests(unittest.TestCase):
    def test_both_exchange_configs_accept_signed_entry_bounds(self):
        for exchange in ('binance', 'lighter'):
            for value in (-100000, -15, 0, 100000):
                with self.subTest(exchange=exchange, value=value):
                    c = exchange_config(exchange)
                    c['strategy']['entry_spread_usd'] = value
                    validate(c)
                    self.assertEqual(server.validate_config(c), [])

    def test_out_of_range_and_nonfinite_thresholds_still_fail(self):
        for value in (-100001, 100001, float('nan'), float('inf'), True):
            with self.subTest(value=value):
                c = exchange_config('lighter')
                c['strategy']['entry_spread_usd'] = value
                with self.assertRaises(ValueError): validate(c)
                self.assertTrue(server.validate_config(c))

    def test_negative_threshold_does_not_allow_negative_cost_or_protection_limits(self):
        for field in ('take_contraction_usd', 'max_slippage_usd', 'unwind_slippage_usd',
                      'entry_spread_slippage_usd', 'grid_spacing_usd', 'entry_deviation_usd'):
            with self.subTest(field=field):
                c = exchange_config('lighter')
                c['strategy'][field] = -1
                with self.assertRaises(ValueError): validate(c)
                self.assertTrue(server.validate_config(c))

    def test_negative_entry_triggers_above_bound_and_closes_after_further_contraction(self):
        for exchange in ('binance', 'lighter'):
            with self.subTest(exchange=exchange), tempfile.TemporaryDirectory() as directory:
                c = exchange_config(exchange)
                validate(c)
                store = Store(Path(directory)/'trading.db')
                try:
                    e = Engine(store, PaperBroker())
                    plan = dict(lots=.02, qty=2, contract=100)
                    q = quote(c, bid=4000, ask=4000.1, mt_bid=4016, mt_ask=4016.2)
                    e.depth_provider = lambda: dict(received_ms=q['time_ms'],
                        bids=[(q['binance']['bid'], 10)], asks=[(q['binance']['ask'], 10)])
                    e.start(c)
                    e.tick(c, plan, q)
                    self.assertEqual(e.state['orders'], [])
                    q = quote(c, bid=4001.2, ask=4001.3, mt_bid=4016, mt_ask=4016.2)
                    e.tick(c, plan, q)
                    g = e.active()[0]
                    self.assertEqual(g['status'], 'open')
                    self.assertEqual(g.get('direction', 'forward'), 'forward')
                    self.assertEqual(g['entry_threshold'], -15)
                    self.assertAlmostEqual(g['entry'], -15)
                    self.assertEqual(len(e.state['orders']), 2)
                    self.assertTrue(all(o['action'] == 'open' for o in e.state['orders']))
                    q = quote(c, bid=3998.2, ask=3998.3, mt_bid=4016, mt_ask=4016.2)
                    e.tick(c, plan, q)
                    self.assertEqual(g['status'], 'closed')
                    self.assertEqual(g['reason'], '逐组止盈')
                    self.assertGreater(g['valuation']['net'], 0)
                    self.assertEqual(len(e.state['orders']), 4)
                finally:
                    store.close()
