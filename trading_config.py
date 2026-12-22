"""Validated configuration and executable equal-ounce order sizes."""
import math
import re
import time
from decimal import Decimal
from urllib.parse import urlsplit
from liquidation_risk import validate_alerts
from pair_instruments import native_pair, short_symbol, pool_pair
from entry_confirmation import DEFAULTS as CONFIRMATION_DEFAULTS
from liquidity_guard import DEFAULTS as LIQUIDITY_DEFAULTS
from entry_completion import DEFAULTS as COMPLETION_DEFAULTS

REBATE_FIELDS=('binance_rebate_percent','mt5_rebate_percent')


def rebate_rates(costs):
    rates={key:costs.get(key,0) for key in REBATE_FIELDS}
    if any(isinstance(v,bool) or not isinstance(v,(int,float)) or not math.isfinite(v) or not 0<=v<=100
           for v in rates.values()):
        raise ValueError('手续费返佣比例必须为 0～100 的百分数；30 表示返还手续费的 30%')
    return rates


def validate_proxy_url(value):
    """Accept an optional credential-free HTTP proxy URL."""
    value = str(value or '').strip()
    if not value:
        return ''
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        raise ValueError('币安代理地址无效') from None
    if (parsed.scheme.lower() != 'http' or not parsed.hostname or not port or
            parsed.path not in ('', '/') or parsed.query or parsed.fragment or
            parsed.username is not None or parsed.password is not None):
        raise ValueError('币安代理请填写无账号密码的 HTTP 地址，例如 http://127.0.0.1:7890')
    return value


def validate(c):
    for k,v in CONFIRMATION_DEFAULTS.items(): c['strategy'].setdefault(k,v)
    s=c['strategy']
    s.setdefault('control_mode','auto')
    s.setdefault('direction_mode','forward')
    s.setdefault('entry_lower_usd',-5)
    if s['control_mode'] not in ('auto','manual_entry','manual'):
        raise ValueError('交易控制模式无效')
    mode=s['direction_mode'];lower=s['entry_lower_usd']
    if mode not in ('forward','reverse','auto'): raise ValueError('组合买卖模式无效')
    if isinstance(lower,bool) or not isinstance(lower,(int,float)) or not math.isfinite(lower) or not -100000<=lower<=100000:
        raise ValueError('买入 A／卖出 B 的开仓下限必须在 -100000～100000 之间')
    if mode=='auto' and lower>s['entry_spread_usd']:
        raise ValueError('自动选择买卖组合时，下限不能大于上限；允许相等、零和负数')
    for k,v in LIQUIDITY_DEFAULTS.items(): s.setdefault(k,v)
    for k,v in COMPLETION_DEFAULTS.items(): s.setdefault(k,v)
    if type(s['exit_confirmation_ticks']) is not int or not 1<=s['exit_confirmation_ticks']<=1000:
        raise ValueError('止盈连续新报价次数必须为 1～1000 的整数')
    for direction in ('forward','reverse'):
        if s[f'entry_{direction}_confirmation_mode'] not in ('equal','at_or_better'):
            raise ValueError('连续报价确认方式必须为等于或达到／优于设定值')
        count=s[f'entry_{direction}_confirmation_ticks']
        if type(count) is not int or not 1<=count<=1000:
            raise ValueError('连续新报价次数必须为 1～1000 的整数')
    if type(s['entry_confirmation_decimals']) is not int or not 0<=s['entry_confirmation_decimals']<=8:
        raise ValueError('价差比较小数位必须为 0～8 的整数')
    c['execution'].setdefault('entry_dispatch', 'auto')
    c['execution'].setdefault('mt5_quote_poll_ms', 50)
    import index_hedge
    index_hedge.validate(c)
    if pool_pair(c):
        from mt5_pool_config import candidates
        for fixed in candidates(c).values(): validate(fixed)
        if c['strategy'].get('grid_enabled'): raise ValueError('多终端择优暂不支持网格加仓，请关闭网格')
        if c['strategy']['exit_mode']!='group': raise ValueError('多终端择优请使用逐组退出，各组绑定原终端')
        return
    s, e, costs = c['strategy'], c['execution'], c['costs']
    # Keep older in-memory configs and saved combination profiles compatible.
    s.setdefault('dynamic_reference_enabled', False)
    s.setdefault('reference_window_minutes', 240)
    s.setdefault('entry_deviation_usd', 1)
    s.setdefault('rollover_guard_enabled', False)
    s.setdefault('rollover_utc_hour', 22)
    s.setdefault('rollover_utc_minute', 0)
    s.setdefault('rollover_guard_minutes', 30)
    s.setdefault('entry_spread_guard_enabled', False)
    s.setdefault('entry_spread_slippage_usd', s.get('max_slippage_usd', 0.5))
    validate_alerts(c.get('risk_alerts', {}))
    validate_proxy_url(c.get('binance', {}).get('proxy_url', ''))
    from exchange_venues import venue
    provider=venue(c)
    if provider=='lighter':
        lighter=c.get('lighter',{})
        validate_proxy_url(lighter.get('proxy_url',''))
        account=lighter.get('account_index')
        if account is not None and (type(account) is not int or not 0<=account<2**48): raise ValueError('Lighter 账户索引必须为非负整数')
        key_index=lighter.get('api_key_index',3)
        if type(key_index) is not int or not 2<=key_index<=254: raise ValueError('Lighter API Key 索引必须为 2～254')
        key=lighter.get('api_private_key','')
        if key and (not isinstance(key,str) or not re.fullmatch(r'(?:0x)?[0-9a-fA-F]{80}',key)): raise ValueError('Lighter API 私钥需为 80 位十六进制，不是公钥或钱包私钥')
    if not native_pair(c) and not re.fullmatch(r'[A-Z0-9]{2,24}' if provider=='lighter' else r'[A-Z0-9]{5,24}', c['symbol']):
        raise ValueError('币安合约名称无效，请填写平台实际名称，例如 XAUUSDT')
    if native_pair(c):
        mode=s.get('direction_mode','forward');lower=s.get('entry_lower_usd',-5)
        if mode not in ('forward','reverse','auto'): raise ValueError('MT5 组合方向模式无效')
        if isinstance(lower,bool) or not isinstance(lower,(int,float)) or not math.isfinite(lower) or not -100000<=lower<=100000:
            raise ValueError('反向开仓下限必须在 -100000～100000 之间')
        if mode=='auto' and lower>s['entry_spread_usd']:
            raise ValueError(f"自动选择两种买卖组合的下限不能大于上限：当前下限 {lower:g} > 上限 {s['entry_spread_usd']:g}。允许相等、零和负数；两项同时到价且空仓时等待报价区分。保存失败，当前生效参数未改变。")
        a,b=short_symbol(c),c['mt5']['symbol']
        if not all(isinstance(x,str) and re.fullmatch(r'[\w.#+/-]{1,40}',x) for x in (a,b)) or (a==b and not c.get('pair',{}).get('endpoints')):
            raise ValueError('请填写两个不同的 MT5 完整品种名')
        if c['mt5']['adapter'] not in ('native','paper'):
            raise ValueError('同一 MT5 双品种需要 Windows 原生终端；MCP 暂不支持双品种执行')
        for field in ('mt5_short_commission_per_lot_side','mt5_short_swap_per_lot_day','mt5_short_rebate_percent'):
            value=costs.get(field,0)
            if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value) or (field!='mt5_short_swap_per_lot_day' and value<0) or (field.endswith('percent') and value>100):
                raise ValueError('MT5 品种 A 的费用及返佣参数无效')
    if e['mode'] not in ('paper', 'live') or e['quote_source'] != 'market':
        raise ValueError('运行模式或行情来源无效')
    if e.get('entry_leg') not in ('binance', 'mt5'):
        raise ValueError('入场优先腿必须选择币安或 MT5')
    if e['entry_dispatch'] not in ('auto', 'serial', 'parallel'):
        raise ValueError('开仓派发方式必须为自动、串行或双腿并发')
    if c['mt5']['adapter'] not in ('paper', 'mcp', 'native'):
        raise ValueError('MT5 适配器无效')
    if e['mode'] == 'live' and (e['quote_source'] != 'market' or c['mt5']['adapter'] != 'native'):
        raise ValueError('实盘必须使用真实行情及 Windows MT5 终端')
    if s['exit_mode'] not in ('group', 'basket') or s['target_mode'] not in ('contraction', 'absolute'):
        raise ValueError('退出方式无效')
    for k in ('require_net_profit', 'group_loss_enabled', 'total_loss_enabled', 'grid_enabled',
              'dynamic_reference_enabled', 'rollover_guard_enabled', 'liquidity_guard_enabled', 'entry_completion_enabled'):
        if type(s[k]) is not bool:
            raise ValueError(k+' 必须是开关')
    if type(s['entry_spread_guard_enabled']) is not bool:
        raise ValueError('entry_spread_guard_enabled 必须是开关')
    bounds = {
        'mt5_lots': (0.000001, 10000), 'max_groups': (1, 50), 'cooldown_seconds': (1, 86400),
        'max_total_lots': (0.000001, 10000), 'entry_spread_usd': (-100000, 100000),
        'grid_spacing_usd': (0.000001, 100000), 'grid_max_adds': (0, 49),
        'take_contraction_usd': (0.000001, 100000), 'exit_spread_usd': (-100000, 100000),
        'min_net_profit_usd': (0, 1e9), 'group_max_loss_usd': (0.01, 1e9), 'total_max_loss_usd': (0.01, 1e9),
        'max_hold_minutes': (0, 525600), 'max_quote_age_ms': (100, 10000),
        'reference_window_minutes': (1, 43200), 'entry_deviation_usd': (0, 100000),
        'rollover_utc_hour': (0, 23), 'rollover_utc_minute': (0, 59),
        'rollover_guard_minutes': (0, 720),
        'max_clock_skew_ms': (0, 5000), 'max_unhedged_ms': (100, 30000), 'max_slippage_usd': (0.01, 1000),
        'entry_recovery_ms': (0, 30000), 'entry_completion_slippage_usd': (0, 1000),
        'unwind_slippage_usd': (0.01, 1000),
        'entry_spread_slippage_usd': (0.01, 1000),
        'liquidity_max_usage_percent': (1, 100), 'liquidity_buffer_usd': (0, 1000),
    }
    for k, (lo, hi) in bounds.items():
        v = s[k]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or not lo <= v <= hi:
            raise ValueError(f'{k} 必须在 {lo}～{hi} 范围内')
    if (int(s['max_groups']) != s['max_groups'] or int(s['grid_max_adds']) != s['grid_max_adds']
            or s['mt5_lots'] > s['max_total_lots']):
        raise ValueError('组数必须是整数，每组手数不能超过总手数上限')
    if s['unwind_slippage_usd'] < s['max_slippage_usd']:
        raise ValueError('保护性平仓滑点不能小于普通最大滑点')
    if s['grid_enabled'] and int(s['max_groups']) < 1 + int(s['grid_max_adds']):
        raise ValueError('启用网格时，最大持仓组数必须至少为 1 + 网格补仓次数')
    for k, lo, hi in [('poll_ms', 250, 5000), ('mt5_quote_poll_ms', 10, 1000),
                     ('magic', 1, 2147483647), ('close_retry_limit', 1, 5)]:
        v=e[k]
        if type(v) is not int or not lo <= v <= hi:
            raise ValueError(k+' 不在有效整数范围')
    for k in ('usdt_usd_auto','binance_fee_auto','mt5_fee_auto','mt5_short_fee_auto'):
        if type(costs.get(k,False) if k.startswith('mt5_') else costs.get(k)) is not bool:
            raise ValueError(k+' 必须是开关')
    for k, v in costs.items():
        if k in ('usdt_usd_auto','binance_fee_auto','mt5_fee_auto','mt5_short_fee_auto'): continue
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            raise ValueError('费用参数必须为有限数字')
    if not .5 <= costs['usdt_usd'] <= 1.5 or not 0 <= costs['binance_taker_percent'] <= 5:
        raise ValueError('汇率或币安手续费率无效')
    if not 0 <= costs['mt5_commission_per_lot_side'] <= 10000:
        raise ValueError('MT5 佣金参数无效')
    rebate_rates(costs)


def rollover_status(strategy, now=None):
    """Return the next explicitly configured broker rollover window in UTC."""
    enabled=bool(strategy.get('rollover_guard_enabled', False))
    hour=int(strategy.get('rollover_utc_hour', 22)); minute=int(strategy.get('rollover_utc_minute', 0))
    guard=max(0,int(strategy.get('rollover_guard_minutes', 30)))
    now=float(time.time() if now is None else now)
    import datetime
    current=datetime.datetime.fromtimestamp(now,datetime.timezone.utc)
    target=current.replace(hour=hour,minute=minute,second=0,microsecond=0)
    if target.timestamp()<=now: target+=datetime.timedelta(days=1)
    seconds=max(0.0,target.timestamp()-now)
    return dict(enabled=enabled,rollover_utc=f'{hour:02d}:{minute:02d}',guard_minutes=guard,
                next_ms=int(target.timestamp()*1000),seconds=round(seconds,3),
                blocked=enabled and seconds<=guard*60,
                message=(f'距离下次经纪商结算约 {int(seconds//60)} 分钟；保护窗口内暂停新开仓'
                         if enabled and seconds<=guard*60 else
                         f'下次经纪商结算时间 UTC {hour:02d}:{minute:02d}，剩余约 {int(seconds//60)} 分钟'
                         if enabled else '未启用结算前保护；MT5 实际结算时间需按经纪商设置填写'))


def pair_key(c, *, configured=False):
    if pool_pair(c) or c.get('pair',{}).get('endpoints'):
        import hashlib,json
        from mt5_pool_config import clean_pool,endpoint_ref
        rows=clean_pool(c['mt5_pool'])['endpoints'] if pool_pair(c) else list(c['pair']['endpoints'].values())
        identity=[(e['id'],endpoint_ref(e)['identity']) for e in sorted(rows,key=lambda e:e['id'])]
        digest=hashlib.sha256(json.dumps(identity).encode()).hexdigest()[:24]
        return '|'.join(('mt5_pool' if pool_pair(c) else 'mt5_edge',c['execution']['mode'],str(c['execution']['magic']),c['pair']['id'],digest))
    if native_pair(c):
        import index_hedge
        mode=index_hedge.lot_mode(c)
        prefix=''
        if mode=='manual':
            # Keep raw config comparisons possible before the terminal is available.
            a,b=(Decimal(str(c['strategy'][k])).normalize() for k in ('mt5_lots','pair_lots_b'))
            prefix=f"manual:{a}:{b}:{'pending' if configured else c.get('_pair_factor','pending')}|"
        elif mode=='factor':
            prefix='index:'+str(Decimal(str(index_hedge.factor(c))).normalize())+'|'
        return prefix+'mt5_mt5|'+ '|'.join(str(x) for x in (c['execution']['mode'],c['mt5']['adapter'],
            c['mt5'].get('terminal_path'),c['mt5'].get('account'),c['mt5'].get('server'),
            short_symbol(c),c['mt5']['symbol'],c['execution']['magic'],c.get('pair',{}).get('id','legacy')))
    from exchange_venues import venue
    prefix=''
    if venue(c)=='lighter':
        settings=c.get('lighter',{})
        prefix=f"lighter|{settings.get('account_index')}|{settings.get('api_key_index',3)}|"
    return prefix+'|'.join(str(x) for x in (c['execution']['mode'], c['execution']['quote_source'], c['symbol'],
        c['mt5']['adapter'], c['mt5'].get('terminal_path'), c['mt5'].get('account'), c['mt5'].get('server'),
        c['mt5']['symbol'], c['execution']['magic']))


def plan(c, mt5, exchange, price):
    lots = Decimal(str(c['strategy']['mt5_lots']))
    def fits(n, minimum, maximum, step):
        lo, hi, step = map(lambda x: Decimal(str(x)), (minimum, maximum, step))
        return step > 0 and lo <= n <= hi and n % step == 0
    if not fits(lots, mt5['volume_min'], mt5['volume_max'], mt5['volume_step']):
        raise ValueError('MT5 手数不符合实际合约规格')
    qty = lots * Decimal(str(mt5['contract_size_oz']))
    from exchange_venues import metadata
    info=metadata(c)
    if exchange['status'] != 'TRADING' or exchange.get('baseAsset') not in ('XAU', 'PAXG') or exchange.get('quoteAsset') != info['currency']:
        raise ValueError('请选择对应交易所可交易的黄金永续合约；不自动替换其他品种')
    for key in ('LOT_SIZE', 'MARKET_LOT_SIZE'):
        f=exchange['filters'].get(key)
        if not f or not fits(qty, f['minQty'], f['maxQty'], f['stepSize']):
            raise ValueError('等黄金数量不符合交易所数量规则，请调整 MT5 手数')
    f=exchange['filters'].get('MIN_NOTIONAL', {})
    if qty*Decimal(str(price)) < Decimal(str(f.get('notional', f.get('minNotional', 0)))):
        raise ValueError('交易所名义金额低于最小下单金额')
    return {'lots':float(lots), 'qty':float(qty), 'contract':mt5['contract_size_oz']}
