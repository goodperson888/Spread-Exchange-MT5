"""Bounded, local second-leg assessment using the first leg's actual fill."""
import math
from liquidity_guard import sweep, safe_evidence as depth_evidence
from pair_instruments import native_pair, order_sells, reverse_pair

DEFAULTS = dict(entry_completion_enabled=True, entry_recovery_ms=5000,
                entry_completion_slippage_usd=0.5)
LABELS = dict(COMPLETION_READY='首腿实际成交与第二腿报价通过补齐检查',
              COMPLETION_PRICE='配对价差恶化超过补齐允许范围',
              COMPLETION_DEPTH='第二腿保护价内盘口不足或无效',
              COMPLETION_COST='预计费用或最低净收益检查未通过',
              COMPLETION_QUOTE='第二腿报价不可用',
              COMPLETION_EXPIRED='补齐恢复窗口已结束',
              COMPLETION_INTERRUPTED='开仓流程已中断，禁止补发第二腿')


def finite(v):
    return type(v) in (int, float) and math.isfinite(v)


def safe(value):
    if not isinstance(value, dict): return {}
    fields=('checked_ms elapsed_ms normal_window_ms recovery_ms total_window_ms remaining_ms '
            'signal_spread minimum_spread estimated_spread worst_spread adverse_usd allowed_adverse_usd '
            'first_price first_fx second_reference second_price second_limit second_fx '
            'estimated_fees estimated_rebate expected_gross expected_net minimum_net buffer_usd actual_spread actual_adverse_usd').split()
    out={k:value[k] for k in fields if finite(value.get(k))}
    if type(value.get('ready')) is bool: out['ready']=value['ready']
    if value.get('code') in LABELS: out['code']=value['code']
    if value.get('action') in ('complete','protective_close','wait'): out['action']=value['action']
    for k in ('first_leg','second_leg'):
        if value.get(k) in ('binance','mt5'): out[k]=value[k]
    if isinstance(value.get('depth'),dict): out['depth']=depth_evidence(value['depth'])
    return out


def assess(g, first, q, now, book=None):
    from commission_reference import fee_rate
    s,c=g['parameters'],g['costs'];native=native_pair(g)
    leg=first['leg'];other='mt5' if leg=='binance' else 'binance'
    out=dict(checked_ms=now,ready=False,code='COMPLETION_QUOTE',first_leg=leg,second_leg=other)
    try:
        fx=1. if native else q.get('usdt_usd',c['usdt_usd'])
        first_fx=1. if native or leg=='mt5' else first.get('fx',c['usdt_usd'])
        second_fx=1. if native or other=='mt5' else fx
        if leg=='mt5': first_fx*=g.get('index_factor',1)
        if other=='mt5': second_fx*=g.get('index_factor',1)
        price=first['result']['price'];sell=order_sells(g,other,'open')
        ref=q[other]['bid' if sell else 'ask'];signal=g.get('entry_signal',g['entry'])
        adverse=s['entry_completion_slippage_usd'];floor=signal-adverse
        if not all(finite(v) for v in (fx,first_fx,second_fx,price,ref,signal,adverse)) or min(fx,first_fx,second_fx,price,ref)<=0:
            return out
        fixed=(1 if order_sells(g,leg,'open') else -1)*price*first_fx
        sign=1 if sell else -1
        estimate=fixed+sign*ref*second_fx
        normal_limit=ref+(-1 if sell else 1)*s['max_slippage_usd']/second_fx
        boundary=(floor-fixed)/(sign*second_fx)
        limit=max(normal_limit,boundary) if sell else min(normal_limit,boundary)
        out.update(signal_spread=signal,minimum_spread=floor,estimated_spread=estimate,
                   adverse_usd=signal-estimate,allowed_adverse_usd=adverse,
                   first_price=price,first_fx=first_fx,second_reference=ref,second_price=ref,
                   second_limit=limit,second_fx=second_fx,code='COMPLETION_PRICE')
        if estimate+1e-8<floor: return out
        second_price=ref
        if not native and other=='binance' and g.get('pair',{}).get('exchange')=='lighter' and s.get('liquidity_guard_enabled',False):
            out['code']='COMPLETION_DEPTH'
            if not book or not finite(book.get('received_ms')) or not 0<=now-book['received_ms']<=s['max_quote_age_ms']:
                return out
            mt_at=q['mt5'].get('observed_ms',q['mt5'].get('time_ms',0))
            if abs(book['received_ms']-mt_at)>s['max_clock_skew_ms']: return out
            bid=max(p for p,n in book['bids'] if n>0);ask=min(p for p,n in book['asks'] if n>0)
            if bid>ask: return out
            fill=sweep(book,'sell' if sell else 'buy',g['qty'],limit,s.get('liquidity_max_usage_percent',80))
            out['depth']=dict(fill,action='open',checked_ms=now,book_received_ms=book['received_ms'],
                book_age_ms=now-book['received_ms'],code='LIQUIDITY_READY' if fill['ready'] else 'LIQUIDITY_DEPTH')
            if not fill['ready']: return out
            second_price=fill['vwap'];limit=fill['worst']
            out['depth']['limit']=limit
        estimate=fixed+sign*second_price*second_fx
        out.update(second_price=second_price,second_limit=limit,estimated_spread=estimate,
                   worst_spread=fixed+sign*limit*second_fx,adverse_usd=signal-estimate,code='COMPLETION_COST')
        # Forecast locked round-trip costs; prefer a returned opening fee.
        fees={}
        for side in ('binance','mt5'):
            if native or side=='mt5':
                opening=g.get('leg_lots',{}).get(side,g['lots'])*fee_rate(g,side,'open')
                closing=g.get('leg_lots',{}).get(side,g['lots'])*fee_rate(g,side,'close')
            else:
                opening_price=price if leg==side else second_price
                opening_fx=first_fx if leg==side else second_fx
                closing_price=q[side]['ask' if order_sells(g,side,'open') else 'bid']
                opening=opening_price*g['qty']*opening_fx*c['binance_taker_percent']/100
                closing=closing_price*g['qty']*fx*c['binance_taker_percent']/100
            if side==leg and finite(first['result'].get('fee')):
                opening=first['result']['fee']*(1 if native else first_fx)
            fees[side]=opening+closing
        rebate=sum(max(0,fees[side])*c.get(('mt5_short_rebate_percent' if native else 'binance_rebate_percent') if side=='binance' else 'mt5_rebate_percent',0)/100 for side in fees)
        if native:
            values=g['leg_contracts']
            if g.get('conversion'):
                values={leg:v['mid'] for leg,v in (q.get('conversion') or g['conversion'])['legs'].items()}
            a,b=(g.get('leg_lots',{}).get(k,g['lots'])*values[k] for k in ('binance','mt5'))
            scale=a if math.isclose(a*g.get('index_factor',1),b,rel_tol=1e-9,abs_tol=1e-10) else None
        else: scale=g['qty']
        cost_guard=not native and g.get('pair',{}).get('exchange')=='lighter' and s.get('liquidity_guard_enabled',False)
        buffer=s.get('liquidity_buffer_usd',.1)*g['qty'] if cost_guard else 0.
        target=estimate-(-s['exit_spread_usd'] if reverse_pair(g) else s['exit_spread_usd']) if s['target_mode']=='absolute' else s['take_contraction_usd']
        out.update(estimated_fees=sum(fees.values()),estimated_rebate=rebate,minimum_net=s.get('min_net_profit_usd',0),buffer_usd=buffer)
        if scale is not None:
            out.update(expected_gross=target*scale,expected_net=target*scale-sum(fees.values())+rebate-buffer)
        # Preserve the existing Lighter entry-cost guard. On other routes,
        # require_net_profit is an EXIT condition, not permission to churn an
        # already filled first leg just because the nominal target is small.
        if cost_guard and (scale is None or out['expected_net']+1e-8<out['minimum_net']):
            return out
        out.update(ready=True,code='COMPLETION_READY',action='complete')
        return safe(out)
    except (KeyError,TypeError,ValueError,OverflowError,ZeroDivisionError):
        return safe(out)
