import copy
import io
import json
import tempfile
import time
import unittest
import unittest.mock
from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from trading_brokers import Binance, PaperBroker, LiveBroker
from trading_config import pair_key, validate
from trading_engine import Engine
from trading_store import Store


ROOT = Path(__file__).resolve().parents[1]


def config():
    c = json.loads((ROOT / 'config.example.json').read_text())
    c['mt5'].update(adapter='paper', symbol='XAUUSD.paper', account='PAPER', server='local')
    c['strategy'].update(entry_spread_usd=5, take_contraction_usd=2, cooldown_seconds=1, max_total_lots=.1)
    # Shared fixtures exercise the legacy execution contract. Completion tests
    # explicitly enable the new, separately configurable recovery policy.
    c['strategy']['entry_completion_enabled']=False
    c['costs']['binance_taker_percent'] = 0
    return c


def quote(c, bid=4306, ask=4306.1, mt_bid=4300, mt_ask=4300.3):
    now = int(time.time() * 1000)
    return dict(key=pair_key(c), time_ms=now, binance=dict(bid=bid, ask=ask, time_ms=now),
                mt5=dict(bid=mt_bid, ask=mt_ask, time_ms=now), entry=bid-mt_ask, exit=ask-mt_bid)


class UnknownBroker(PaperBroker):
    def submit(self, order):
        return dict(status='unknown', qty=0, price=0, error='network timeout')

    def query(self, order):
        return dict(status='unknown', qty=0, price=0, error='not yet queryable')


class ReconcileThenFillBroker(PaperBroker):
    def __init__(self, query_result=None):
        self.query_result=query_result or dict(status='done',qty=2,price=4306)
        self.submitted=[];self.queries=0

    def submit(self, order):
        self.submitted.append(copy.deepcopy(order))
        if order['leg']=='binance' and order['action']=='open':
            return dict(status='unknown',qty=0,price=0,error='network timeout')
        return super().submit(order)

    def query(self, order):
        self.queries+=1
        return dict(self.query_result)


class ReconcileStillUnknownBroker(ReconcileThenFillBroker):
    def query(self, order):
        self.queries+=1
        return dict(status='unknown',qty=0,price=0,error='not yet queryable')


class RejectMt5CloseBroker(PaperBroker):
    def submit(self, order):
        if order['leg'] == 'mt5' and order['action'] == 'close':
            return dict(status='done', qty=0, price=0, error='rejected')
        return super().submit(order)


class RejectBinanceOpenBroker(PaperBroker):
    def __init__(self):
        super().__init__()
        self.submitted=[]

    def submit(self, order):
        self.submitted.append(copy.deepcopy(order))
        if order['leg'] == 'binance' and order['action'] == 'open':
            return dict(status='done', qty=0, price=0, error='rejected')
        return super().submit(order)


class RejectMt5OpenBroker(PaperBroker):
    def __init__(self):
        super().__init__()
        self.submitted=[]

    def submit(self, order):
        self.submitted.append(copy.deepcopy(order))
        if order['leg'] == 'mt5' and order['action'] == 'open':
            return dict(status='done', qty=0, price=0, error='rejected')
        return super().submit(order)


class EngineTests(unittest.TestCase):
    def test_verified_terminal_cancel_skips_duplicate_query_but_rejects_bad_evidence(self):
        for change,reused in (({},True),({'qty':3},False),({'ticket':'different'},False),
                              ({'cancel_terminal_verified':False},False),({'qty':.2},False)):
            with self.subTest(change=change):
                broker=PaperBroker();engine=Engine(self.store,broker)
                engine.state.update(groups=[],orders=[],enabled=True)
                g={'id':'g','status':'opening'}
                o={'id':'o','group':'g','leg':'binance','action':'open','requested':2,
                   'result':dict(status='pending',qty=.5,price=4306,ticket='same')}
                engine.state['groups']=[g];engine.state['orders']=[o]
                broker.cancel=unittest.mock.Mock(return_value=dict(dict(status='done',qty=2,price=4306,
                    ticket='same',cancel_terminal_verified=True),**change))
                broker.query=unittest.mock.Mock(return_value=dict(status='unknown',qty=0,price=0))
                engine.resolve(g)
                self.assertEqual(broker.query.call_count,0 if reused else 1)
                self.assertEqual(o['result']['status'],'done' if reused else 'pending')
                if reused:self.assertEqual(o['result']['confirmation_source'],'cancel_terminal')

    def test_unknown_first_leg_reconciles_and_continues_within_exposure_window(self):
        broker=ReconcileThenFillBroker();engine=Engine(self.store,broker);engine.start(self.c)
        engine.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(engine.active()[0]['status'],'opening')
        with unittest.mock.patch('trading_engine.stamp',return_value=int(time.time()*1000)+200):
            engine.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(engine.active()[0]['status'],'open')
        self.assertEqual([o['leg'] for o in broker.submitted],['binance','mt5'])
        self.assertEqual(broker.queries,1)

    def test_unknown_reconcile_uses_backoff_instead_of_querying_every_tick(self):
        broker=ReconcileStillUnknownBroker();engine=Engine(self.store,broker);engine.start(self.c)
        engine.tick(self.c,self.plan,quote(self.c))
        with unittest.mock.patch('trading_engine.stamp',return_value=int(time.time()*1000)+200):
            engine.tick(self.c,self.plan,quote(self.c))
            engine.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(broker.queries,1)
        # The next retry is deliberately delayed; the order remains protected
        # and no second leg is submitted while its state is unknown.
        self.assertEqual(engine.active()[0]['status'],'opening')
        self.assertEqual([o['leg'] for o in broker.submitted],['binance'])

    def test_preflight_log_throttles_without_pausing_or_sending(self):
        engine=Engine(self.store,PaperBroker());engine.start(self.c)
        engine.entry_preflight=lambda q,t: False
        engine.entry_preflight_detail={'state':'checking','reason':'开仓预检中：正在校时'}
        def logs(): return [e for e in self.store.events() if e['kind']=='entry_preflight_blocked']
        with unittest.mock.patch('trading_engine.time.monotonic',return_value=100):
            for _ in range(20): engine.open(self.c,self.plan,quote(self.c))
        self.assertEqual(len(logs()),1)
        self.assertEqual(logs()[0]['data']['reason'],'开仓预检中：正在校时')
        self.assertTrue(engine.state['enabled']);self.assertEqual(engine.state['orders'],[])
        with unittest.mock.patch('trading_engine.time.monotonic',return_value=116):
            engine.open(self.c,self.plan,quote(self.c))
        self.assertEqual(len(logs()),2)
        engine.entry_preflight_detail={'state':'failed','reason':'账户检查失败'}
        with unittest.mock.patch('trading_engine.time.monotonic',return_value=117):
            engine.open(self.c,self.plan,quote(self.c))
        self.assertEqual(len(logs()),3)
        engine.entry_preflight=lambda q,t: True
        engine.open(self.c,self.plan,quote(self.c))
        self.assertEqual(engine.active()[0]['status'],'open')
        self.assertIsNone(engine._preflight_log)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.temp.name) / 'state.sqlite3')
        self.c = config()
        validate(self.c)
        self.plan = dict(lots=.02, qty=2, contract=100)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def depth_broker(self, failed=False):
        exchange=Binance(production=True)
        exchange.depth=unittest.mock.Mock(
            side_effect=TimeoutError('depth timeout') if failed else None,
            return_value={'bids':[(4306., .1)],'asks':[(4306.1, 10.)]})
        exchange.request=unittest.mock.Mock(side_effect=AssertionError('must not send Binance order'))
        terminal=unittest.mock.Mock()
        terminal.call.side_effect=lambda cmd, order: PaperBroker().submit(order)
        broker=LiveBroker(self.c,exchange,terminal,{'filters':{'PRICE_FILTER':{'tickSize':'0.1'}}})
        return broker,exchange,terminal

    def test_depth_skip_keeps_running_and_retries_after_cooldown(self):
        broker,exchange,terminal=self.depth_broker()
        engine=Engine(self.store,broker);engine.start(self.c)
        engine.tick(self.c,self.plan,quote(self.c))
        self.assertTrue(engine.state['enabled'])
        self.assertEqual(engine.active(),[])
        self.assertTrue(engine.state['groups'][0]['entry_skipped'])
        terminal.call.assert_not_called();exchange.request.assert_not_called()
        engine.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(exchange.depth.call_count,1)
        engine.state['last_open_ms']=0
        # A later opportunity can open without clicking Start again.
        # Make this an actual new source tick even on sub-millisecond test runs.
        later=quote(self.c)
        for leg in ('binance','mt5'):
            later[leg]['source_time_ms']=later[leg]['time_ms']+10
        engine.broker=PaperBroker()
        engine.tick(self.c,self.plan,later)
        self.assertEqual(len(engine.active()),1)
        self.assertEqual(engine.active()[0]['status'],'open')

    def test_depth_read_failure_before_submission_is_safe_to_skip(self):
        broker,exchange,terminal=self.depth_broker(failed=True)
        engine=Engine(self.store,broker);engine.start(self.c)
        engine.tick(self.c,self.plan,quote(self.c))
        self.assertTrue(engine.state['enabled'])
        self.assertEqual(engine.active(),[])
        self.assertEqual(engine.state['orders'][0]['result']['status'],'done')
        terminal.call.assert_not_called();exchange.request.assert_not_called()

    def test_depth_block_after_mt5_fill_pauses_and_unwinds(self):
        self.c['execution']['entry_leg']='mt5'
        for failed in (False,True):
            with self.subTest(depth_read_failed=failed):
                broker,exchange,terminal=self.depth_broker(failed)
                engine=Engine(self.store,broker);engine.start(self.c)
                engine.state['last_open_ms']=0
                engine.tick(self.c,self.plan,quote(self.c))
                self.assertFalse(engine.state['enabled'])
                self.assertEqual(engine.active(),[])
                self.assertEqual([call.kwargs['order']['action'] for call in terminal.call.call_args_list],['open','close'])
                exchange.request.assert_not_called()

    def test_paper_pair_opens_then_closes_on_contraction(self):
        engine = Engine(self.store, PaperBroker())
        engine.start(self.c)
        engine.tick(self.c, self.plan, quote(self.c))
        g = engine.active()[0]
        self.assertEqual(g['status'], 'open')
        self.assertEqual(engine.amounts(g), {'binance': 2, 'mt5': 2})
        engine.tick(self.c, self.plan, quote(self.c, bid=4302.9, ask=4303))
        self.assertEqual(engine.active(), [])
        closed = engine.state['groups'][0]
        self.assertEqual(closed['status'], 'closed')
        self.assertAlmostEqual(closed['exit'], 3)
        self.assertGreater(closed['valuation']['net'], 0)
        self.assertIn('binance_funding', closed['valuation'])
        self.assertIn('mt5_swap', closed['valuation'])
        self.assertEqual(closed['valuation']['remaining'], {'binance': 0, 'mt5': 0})

    def test_live_execution_never_waits_for_binance_fee_history(self):
        exchange=unittest.mock.Mock()
        exchange.submit.side_effect=lambda order,spec:PaperBroker().submit(order)
        exchange.trades.side_effect=AssertionError('fee history must not block hedging')
        terminal=unittest.mock.Mock()
        terminal.call.side_effect=lambda cmd,order:PaperBroker().submit(order)
        broker=LiveBroker(self.c,exchange,terminal,{})
        engine=Engine(self.store,broker);engine.start(self.c)
        engine.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(engine.active()[0]['status'],'open')
        self.assertEqual([(o['leg'],o['action']) for o in engine.state['orders']],
                         [('binance','open'),('mt5','open')])
        exchange.query.return_value=dict(status='done',qty=2,price=4306,ticket='123')
        self.assertEqual(broker.query(engine.state['orders'][0])['qty'],2)
        exchange.trades.assert_not_called();exchange.commissions_usdt.assert_not_called()

    def test_grid_adds_only_after_each_spread_interval(self):
        self.c['strategy'].update(grid_enabled=True, grid_spacing_usd=2, grid_max_adds=2, max_groups=3)
        validate(self.c)
        engine = Engine(self.store, PaperBroker())
        engine.start(self.c)
        engine.tick(self.c, self.plan, quote(self.c, bid=4305.3, ask=4305.4))
        self.assertEqual([g['grid_index'] for g in engine.active()], [0])
        engine.state['last_open_ms']=0
        engine.tick(self.c, self.plan, quote(self.c, bid=4306.9, ask=4307.0))
        self.assertEqual(len(engine.active()), 1)
        engine.state['last_open_ms']=0
        engine.tick(self.c, self.plan, quote(self.c, bid=4307.4, ask=4307.5))
        self.assertEqual([g['grid_index'] for g in engine.active()], [0, 1])
        engine.state['last_open_ms']=0
        engine.tick(self.c, self.plan, quote(self.c, bid=4309.4, ask=4309.5))
        self.assertEqual([g['grid_index'] for g in engine.active()], [0, 1, 2])

    def test_unknown_first_leg_pauses_without_resubmission(self):
        engine = Engine(self.store, UnknownBroker())
        engine.start(self.c)
        engine.tick(self.c, self.plan, quote(self.c))
        self.assertFalse(engine.state['enabled'])
        self.assertEqual(len(engine.state['orders']), 1)
        engine.tick(self.c, self.plan, quote(self.c))
        self.assertEqual(len(engine.state['orders']), 1)
        self.assertIn('状态未知', engine.state['alarm'])

    def test_changed_key_rejects_quote(self):
        engine = Engine(self.store, PaperBroker())
        engine.start(self.c)
        q = quote(self.c)
        q['key'] = 'other'
        engine.tick(self.c, self.plan, q)
        self.assertEqual(engine.state['orders'], [])

    def test_dynamic_usdt_index_does_not_change_account_pair_key(self):
        changed = copy.deepcopy(self.c)
        changed['costs']['usdt_usd'] = .997
        self.assertEqual(pair_key(self.c), pair_key(changed))

    def test_mt5_rejection_after_parallel_close_leaves_only_mt5_to_reduce(self):
        engine = Engine(self.store, RejectMt5CloseBroker())
        engine.start(self.c)
        engine.tick(self.c, self.plan, quote(self.c))
        group = engine.active()[0]
        engine.request_close(group['id'])
        engine.tick(self.c, self.plan, quote(self.c))
        self.assertEqual(engine.amounts(group), {'binance': 0, 'mt5': 2})
        binance_closes = [o for o in engine.state['orders']
                          if o['leg'] == 'binance' and o['action'] == 'close']
        self.assertEqual(len(binance_closes),1)
        self.assertFalse(engine.state['enabled'])
        engine.tick(self.c,self.plan,quote(self.c))
        self.assertEqual(len([o for o in engine.state['orders'] if o['leg']=='binance' and o['action']=='close']),1)
        mt5_closes=[o for o in engine.state['orders'] if o['leg']=='mt5' and o['action']=='close']
        self.assertEqual(mt5_closes[-1]['slippage_mode'],'protective')

    def test_second_leg_rejection_immediately_unwinds_mt5(self):
        self.c['execution']['entry_leg']='mt5'
        broker = RejectBinanceOpenBroker()
        engine = Engine(self.store, broker)
        engine.start(self.c)
        engine.tick(self.c, self.plan, quote(self.c))
        self.assertEqual(engine.active(), [])
        group = engine.state['groups'][0]
        self.assertEqual(group['status'], 'closed')
        self.assertEqual(engine.amounts(group), {'binance': 0, 'mt5': 0})
        mt5_close = next(o for o in broker.submitted if o['leg']=='mt5' and o['action']=='close')
        self.assertEqual(mt5_close['slippage'], self.c['strategy']['unwind_slippage_usd'])
        self.assertIn('保护性平仓', group['reason'])

    def test_binance_first_rejection_does_not_open_mt5(self):
        broker = RejectBinanceOpenBroker()
        engine = Engine(self.store, broker)
        engine.start(self.c)
        engine.tick(self.c, self.plan, quote(self.c))
        group = engine.state['groups'][0]
        self.assertEqual(group['status'], 'closed')
        self.assertEqual(engine.amounts(group), {'binance': 0, 'mt5': 0})
        self.assertEqual([(o['leg'], o['action']) for o in broker.submitted], [('binance', 'open')])
        self.assertFalse(engine.state['enabled'])

    def test_binance_first_mt5_failure_buys_back_binance(self):
        broker = RejectMt5OpenBroker()
        engine = Engine(self.store, broker)
        engine.start(self.c)
        engine.tick(self.c, self.plan, quote(self.c))
        group = engine.state['groups'][0]
        self.assertEqual(group['status'], 'closed')
        self.assertEqual(engine.amounts(group), {'binance': 0, 'mt5': 0})
        self.assertEqual([(o['leg'], o['action']) for o in broker.submitted],
                         [('binance', 'open'), ('mt5', 'open'), ('binance', 'close')])
        self.assertEqual(broker.submitted[-1]['slippage'], self.c['strategy']['unwind_slippage_usd'])


class BinanceCostTests(unittest.TestCase):
    @staticmethod
    def account_request(account, dual=False, configuration=None):
        def request(path, params=None, method='GET', signed=False):
            if path.endswith('/accountConfig'):
                return configuration if configuration is not None else {k:account[k] for k in ('canTrade','multiAssetsMargin') if k in account}
            if path.endswith('/account'): return account
            if path.endswith('/dual'): return {'dualSidePosition':dual}
            if path.endswith('/time'): return {'serverTime':int(time.time()*1000)}
            raise AssertionError(path)
        return request

    def test_v3_without_permission_fields_uses_account_configuration(self):
        account={'assets':[{'asset':'USDT','walletBalance':'100','availableBalance':'90'}]}
        broker=Binance(production=True)
        broker.request=self.account_request(account, configuration={'canTrade':True,'multiAssetsMargin':False})
        self.assertTrue(broker.preflight({'enable_futures':True})['can_trade'])

    def test_missing_permission_is_unknown_not_false(self):
        broker=Binance(production=True)
        for flag in (None, 'false', 0):
            broker.request=self.account_request({}, configuration={'canTrade':flag})
            with self.assertRaisesRegex(ValueError,'未返回有效 canTrade'):
                broker.preflight({'enable_futures':True})

    def test_multi_asset_mode_allows_usdt_only_and_reports_usdt_balance(self):
        account={'canTrade':True,'multiAssetsMargin':True,'availableBalance':'900',
                 'totalWalletBalance':'1000','assets':[
                     {'asset':'USDT','walletBalance':'120','availableBalance':'95',
                      'crossWalletBalance':'120','unrealizedProfit':'0'},
                     {'asset':'USDC','walletBalance':'0','availableBalance':'900',
                      'crossWalletBalance':'0','unrealizedProfit':'0'}]}
        broker=Binance(production=True);broker.request=self.account_request(account)
        result=broker.preflight()
        self.assertEqual(result['asset_mode'],'multi')
        self.assertEqual(result['wallet'],120.)
        self.assertEqual(result['available'],95.)
        self.assertEqual(result['non_usdt_assets'],[])

    def test_multi_asset_mode_rejects_non_usdt_collateral_or_pnl(self):
        for field,value in (('walletBalance','1'),('crossWalletBalance','-1'),
                            ('unrealizedProfit','0.01'),('crossUnPnl','0.01'),('initialMargin','0.01')):
            other={'asset':'USDC','walletBalance':'0','crossWalletBalance':'0','unrealizedProfit':'0'}
            other[field]=value
            account={'canTrade':True,'multiAssetsMargin':True,'assets':[
                {'asset':'USDT','walletBalance':'100','availableBalance':'90'},other]}
            broker=Binance(production=True);broker.request=self.account_request(account)
            with self.assertRaisesRegex(ValueError,'USDC'): broker.preflight()

    def test_preflight_separates_trade_permission_and_position_mode_errors(self):
        account={'canTrade':False,'multiAssetsMargin':False,'assets':[
            {'asset':'USDT','walletBalance':'100','availableBalance':'90'}]}
        broker=Binance(production=True);broker.request=self.account_request(account)
        with self.assertRaisesRegex(ValueError,'enableFutures=false'):
            broker.preflight({'enable_futures':False})
        with self.assertRaisesRegex(ValueError,'enableFutures=true.*canTrade=false'):
            broker.preflight({'enable_futures':True})
        account['canTrade']=True
        broker.request=self.account_request(account,dual=True)
        self.assertEqual(broker.preflight()['position_mode'],'hedge')

    def test_hedge_mode_order_uses_position_side_without_reduce_only(self):
        broker=Binance(production=True)
        broker.position_mode='hedge'
        seen={}
        def request(path, params=None, method='GET', signed=False):
            seen.update(params or {})
            return {'status':'FILLED','executedQty':'1','avgPrice':'100','orderId':123}
        broker.request=request
        spec={'filters':{'PRICE_FILTER':{'tickSize':'0.1'}}}
        result=broker.submit({'action':'open','symbol':'XAUUSDT','requested':1,'limit':100,
                              'id':'gphedge123','position_side':'SHORT'},spec)
        self.assertEqual(result['status'],'done')
        self.assertEqual(seen['positionSide'],'SHORT')
        self.assertNotIn('reduceOnly',seen)

    def test_binance_depth_guard_blocks_when_slippage_range_is_thin(self):
        broker=Binance(production=True)
        broker.position_mode='hedge'
        broker.depth=lambda symbol, limit=20: {'bids':[(100.0, .4)], 'asks':[(100.2, 10.0)]}
        broker.request=lambda *args, **kwargs: self.fail('盘口深度不足时不应发送订单')
        result=broker.submit({'action':'open','symbol':'XAUUSDT','requested':1,'limit':99.5,
                              'id':'gp-depth123','position_side':'SHORT','depth_guard':True},
                             {'filters':{'PRICE_FILTER':{'tickSize':'0.1'}}})
        self.assertEqual(result['error_code'],'DEPTH_INSUFFICIENT')
        self.assertEqual(result['qty'],0)

    def test_public_ip_uses_configured_opener_and_validates_response(self):
        broker = Binance(production=True, proxy_url='http://127.0.0.1:7890')
        broker.opener.open = unittest.mock.Mock(return_value=io.BytesIO(b'{"ip":"203.0.113.8"}'))
        self.assertEqual(broker.public_ip(), '203.0.113.8')
        request = broker.opener.open.call_args.args[0]
        self.assertEqual(request.full_url, 'https://api.ipify.org?format=json')

    def test_asset_index_and_account_commission_are_normalized(self):
        broker = Binance(production=True, key='k', secret='s')
        def request(path, params=None, method='GET', signed=False):
            if path.endswith('assetIndex'):
                return {'index':'0.9992','time':123}
            return {'makerCommissionRate':'0.0001','takerCommissionRate':'0.00045'}
        broker.request = request
        self.assertEqual(broker.usdt_usd()['value'], .9992)
        self.assertEqual(broker.commission_rate('XAUUSDT')['taker'], .045)

    def test_non_usdt_commission_is_converted(self):
        broker = Binance(production=True)
        broker.quote = lambda symbol: {'bid':600,'ask':602}
        fee = broker.commissions_usdt([
            {'commission':'1.5','commissionAsset':'USDT'},
            {'commission':'0.01','commissionAsset':'BNB'},
        ])
        self.assertAlmostEqual(fee, 7.51)


if __name__ == '__main__':
    unittest.main()

class BinancePermissionErrorTests(unittest.TestCase):
    def test_agreement_required_explains_next_steps_without_retry_or_order(self):
        from urllib.error import HTTPError
        from trading_brokers import ApiError
        broker = Binance(production=True, key='test-key', secret='test-secret')
        rejection = HTTPError('https://fapi.binance.com/fapi/v1/order/test', 400,
                              'Bad Request', {}, io.BytesIO(b'{"code":-4411,"msg":"Please sign TradFi-Perps agreement contract fapi."}'))
        broker.opener.open = unittest.mock.Mock(side_effect=rejection)
        with self.assertRaises(ApiError) as error:
            broker.request('/fapi/v1/order/test', {'symbol': 'XAUUSDT'}, 'POST', True)
        self.assertEqual(error.exception.code, -4411)
        self.assertFalse(error.exception.uncertain)
        message = str(error.exception)
        for hint in ('API Key 所属账户', 'XAUUSDT', 'TradFi', '无需为此实际下单', '下一次预检', '币安客服'):
            self.assertIn(hint, message)
        for sensitive in ('test-key', 'test-secret', 'signature=', 'timestamp='):
            self.assertNotIn(sensitive, message)
        broker.opener.open.assert_called_once()
        self.assertEqual(broker.opener.open.call_args.args[0].method, 'POST')
        self.assertEqual(broker.opener.open.call_args.args[0].full_url.split('?')[0],
                         'https://fapi.binance.com/fapi/v1/order/test')

    def test_rejected_key_explains_possible_causes_without_retry(self):
        from urllib.error import HTTPError
        from trading_brokers import ApiError
        broker = Binance(production=True, key='test-key', secret='test-secret')
        rejection = HTTPError('https://fapi.binance.com/fapi/v3/account', 401,
                              'Unauthorized', {}, io.BytesIO(b'{"code":-2015}'))
        broker.opener.open = unittest.mock.Mock(side_effect=rejection)
        with self.assertRaises(ApiError) as error:
            broker.request('/fapi/v3/account', signed=True)
        self.assertEqual(error.exception.code, -2015)
        self.assertFalse(error.exception.uncertain)
        message = str(error.exception)
        for hint in ('未指明具体是哪一项', 'API 管理', '允许合约', '获取币安出口 IP', '白名单'):
            self.assertIn(hint, message)
        self.assertNotIn('test-key', message)
        self.assertNotIn('test-secret', message)
        broker.opener.open.assert_called_once()

    def test_known_missing_futures_permission_precedes_account_rejection(self):
        broker = Binance(production=True, key='test-key', secret='test-secret')
        broker.sync = unittest.mock.Mock()
        broker.request = unittest.mock.Mock(side_effect=AssertionError('Must stop before account request'))
        with self.assertRaisesRegex(ValueError, 'enableFutures=false') as error:
            broker.preflight({'enable_futures': False, 'enable_reading': True, 'ip_restricted': True})
        self.assertIn('允许合约', str(error.exception))
        self.assertIn('保存', str(error.exception))
        broker.sync.assert_not_called()
        broker.request.assert_not_called()


class BinanceTimestampRetryTests(unittest.TestCase):
    def test_clock_sync_does_not_use_recv_window_as_rtt_limit(self):
        broker = Binance(production=True, recv_window_ms=1000)
        broker.request = lambda *args, **kwargs: {'serverTime': 1_700_000_000_000}
        with unittest.mock.patch('trading_brokers.time.monotonic', side_effect=[10.0, 10.6]), \
             unittest.mock.patch('trading_brokers.time.time', return_value=1_700_000_000.0):
            broker.sync()
        self.assertEqual(broker.sync_rtt_ms, 600)

    def test_timestamp_retry_is_bounded_and_preserves_order_and_window(self):
        from urllib.error import HTTPError
        from urllib.parse import parse_qs, urlsplit
        from trading_brokers import ApiError
        broker = Binance(production=True, key='test-key', secret='test-secret', recv_window_ms=5000)
        def rejection():
            return HTTPError('https://fapi.binance.com/fapi/v1/order',400,'bad timestamp',{},io.BytesIO(b'{"code":-1021}'))
        broker.opener.open = unittest.mock.Mock(side_effect=[rejection(), io.BytesIO(json.dumps({'serverTime': int(time.time()*1000)}).encode()), rejection()])
        params={'symbol':'XAUUSDT','newClientOrderId':'gp-test'}
        with self.assertRaises(ApiError) as error:
            broker.request('/fapi/v1/order',params,'POST',True)
        self.assertEqual(error.exception.code,-1021)
        self.assertFalse(error.exception.uncertain)
        self.assertIn('请求时间校验失败',str(error.exception))
        calls=broker.opener.open.call_args_list
        self.assertEqual(len(calls),3)
        for index in (0,2):
            request=calls[index].args[0]
            query=parse_qs(urlsplit(request.full_url).query)
            self.assertEqual(query['recvWindow'],['5000'])
            self.assertEqual(query['newClientOrderId'],['gp-test'])
            self.assertEqual(request.method,'POST')
        self.assertEqual(params,{'symbol':'XAUUSDT','newClientOrderId':'gp-test'})

    def test_uncertain_network_result_never_retries_submission(self):
        from trading_brokers import ApiError
        broker=Binance(production=True,key='test-key',secret='test-secret')
        broker.opener.open=unittest.mock.Mock(side_effect=TimeoutError())
        with self.assertRaises(ApiError) as error:
            broker.request('/fapi/v1/order',{'newClientOrderId':'gp-test'},'POST',True)
        self.assertTrue(error.exception.uncertain)
        broker.opener.open.assert_called_once()
