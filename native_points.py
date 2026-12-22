"""MT5 profit conversion for same-terminal pairs. Never change contract quantities."""
import math
import re
import time
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR


MAX_AGE_MS = 15000


def positive(x):
    return type(x) in (float, int) and math.isfinite(x) and x > 0


def converted_points(api, info, account, tick):
    """Measure USD per lot per 1.0 price change, allowing asymmetric FX bid/ask."""
    currency = info.currency_profit
    if account.currency != 'USD' or not re.fullmatch('[A-Z]{3}', currency or '') or currency == 'USD':
        raise ValueError('跨币种试算要求 USD 账户与有效的盈亏币种')
    error = f'{info.name} {currency} → USD 点值校验失败，请检查终端换算行情及合约盈亏公式'
    if not all(positive(x) for x in (tick.bid, tick.ask, info.volume_min, info.volume_max, info.volume_step,
                                     info.trade_contract_size)) or tick.bid > tick.ask:
        raise ValueError(error)
    step = Decimal(str(info.volume_step))
    units = (Decimal(str(max(1., info.volume_min))) / step).to_integral_value(rounding=ROUND_CEILING)
    lots = float(min(units, (Decimal(str(info.volume_max))/step).to_integral_value(rounding=ROUND_FLOOR))*step)
    if lots < info.volume_min: raise ValueError(error)
    # Use two moves and both sides. Avoid cent-rounding noise on tiny minimum lots.
    tick_size = getattr(info, 'trade_tick_size', None) or getattr(info, 'point', None) or .00001
    if not positive(tick_size): raise ValueError(error)
    delta = max(1, round(tick.bid * .01 / tick_size)) * tick_size
    if 2*delta >= tick.bid: raise ValueError(error)
    values = {'gain': [], 'loss': []}
    for side, sign, opening in ((api.ORDER_TYPE_BUY, 1, tick.ask), (api.ORDER_TYPE_SELL, -1, tick.bid)):
        for move in (delta, -delta, 2*delta, -2*delta):
            amount = api.order_calc_profit(side, info.name, lots, opening, opening+move)
            if type(amount) not in (int,float) or not math.isfinite(amount) or amount*sign*move <= 0 or abs(amount)<1:
                raise ValueError(error)
            values['gain' if amount>0 else 'loss'].append((abs(amount), lots*abs(move)))
    result = {}
    for key, rows in values.items():
        slope = sum(x for x,_ in rows) / sum(y for _,y in rows)
        if not positive(slope) or any(abs(x-slope*y) > .01 + .0005*x for x,y in rows): raise ValueError(error)
        result[key] = slope
    if not math.isclose(result['gain'],result['loss'],rel_tol=.02): raise ValueError(error)
    result['mid'] = (result['gain']+result['loss'])/2
    return result


def points(spec):
    if spec.get('currency_profit') == 'USD':
        value = spec['contract_size_oz']
        return dict(mid=value, gain=value, loss=value)
    data = spec.get('usd_points', {})
    if not spec.get('linear_usd_verified') or not all(positive(data.get(k)) for k in ('mid','gain','loss')):
        raise ValueError(f"{spec['name']} 未核验 {spec.get('currency_profit')} → USD 点值")
    return data


def snapshot(specs):
    return dict(checked_ms=int(time.time()*1000), legs={k:points(s) for k,s in specs.items()})


def stale(data, now):
    return not data or not 0 <= now-data['checked_ms'] <= MAX_AGE_MS
