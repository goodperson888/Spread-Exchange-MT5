"""Single-terminal lot sizing and optional US index overlays. Observations never generate entry signals."""
import math
import re
from collections import deque
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

DEFAULTS = dict(index_enabled=False, index_factor=1, index_zone='Asia/Shanghai',
                index_start='00:00', index_end='00:00', index_low=30, index_high=70,
                index_trail_start=0, index_trail_gap=0, index_daily_limit=0, index_daily_action='pause')


def family(name):
    m = re.search(r'(?:US|DJI?|DOW)[._-]?30(?![0-9])|(?:US|SPX?|SP)[._-]?500(?![0-9])|(?:US|NAS|NASDAQ)[._-]?100(?![0-9])', str(name), re.I)
    return re.search(r'[0-9]+', m[0])[0] if m else None


SIZING_FIELDS = ('pair_lot_mode', 'pair_lots_b', 'index_factor')
PROFILE_FIELDS = (*DEFAULTS, 'pair_lot_mode', 'pair_lots_b')


def single_terminal(c):
    p = c.get('pair', {})
    return p.get('type') == 'mt5_mt5' and not p.get('endpoints') and p.get('mode') != 'pool'


def eligible(c):
    p = c.get('pair', {})
    return (single_terminal(c)
            and bool(family(p.get('short_symbol')) and family(c['mt5']['symbol'])))


def enabled(c):
    return c.get('strategy', {}).get('index_enabled') is True and eligible(c)


def lot_mode(c):
    # Before independent sizing, enabling index monitoring also enabled K.
    return c.get('strategy', {}).get('pair_lot_mode', 'factor' if enabled(c) else 'equal')


def sizing_key(c):
    mode, s = lot_mode(c), c['strategy']
    return (mode, s.get('mt5_lots'), s.get('pair_lots_b') if mode == 'manual' else
            s.get('index_factor') if mode == 'factor' else None, enabled(c))


def factor(c):
    mode = lot_mode(c)
    if mode == 'manual':
        # Only the runtime can resolve K, after both linear USD contracts pass.
        if '_pair_factor' not in c: raise ValueError('请先连接 MT5，核验两个品种的每点价值')
        return c['_pair_factor']
    return c['strategy']['index_factor'] if mode == 'factor' else 1


def check_number(value, name):
    if type(value) not in (int, float) or not .000001 <= value <= 10000:
        raise ValueError(name+'须在 0.000001 到 10000 之间')


def validate(c):
    s = c['strategy']
    if type(s.get('index_enabled', False)) is not bool:
        raise ValueError('指数配比必须是开关')
    mode = lot_mode(c)
    if mode not in ('equal', 'manual', 'factor'): raise ValueError('双腿手数配比方式无效')
    if mode != 'equal' and not single_terminal(c): raise ValueError('自定义配比仅适用于同一 MT5 双品种')
    if mode == 'manual': check_number(s.get('pair_lots_b'), '品种 B 手数')
    if mode == 'factor': check_number(s.get('index_factor', 1 if 'pair_lot_mode' not in s else None), '价差系数 K')
    if not s.get('index_enabled'): return
    if not eligible(c): raise ValueError('指数配比仅适用于同一 MT5 的两个美股指数品种')
    for key, default in DEFAULTS.items(): s.setdefault(key, default)
    for key in ('index_low','index_high','index_trail_start','index_trail_gap','index_daily_limit'):
        x = s[key]
        if type(x) not in (int,float) or not math.isfinite(x) or not 0 <= x <= 1e9:
            raise ValueError('指数参数无效：'+key)
    if not s['index_low'] < s['index_high'] <= 100: raise ValueError('指数观察分区应满足 0 ≤ 低位 < 高位 ≤ 100')
    if s['index_zone'] not in ('Asia/Shanghai','America/New_York'): raise ValueError('指数时区无效')
    ZoneInfo(s['index_zone'])
    for k in ('index_start','index_end'):
        if not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]',str(s[k])): raise ValueError('指数交易时段须为 HH:MM')
    if s['index_daily_action'] not in ('pause','close'): raise ValueError('指数日亏处理方式无效')
    start,gap = s['index_trail_start'],s['index_trail_gap']
    if (start or gap) and not 0 < gap < start: raise ValueError('移动止盈须满足 0 < 回撤金额 < 启动金额，均为 0 时关闭')


def lots_for(c, specs, base):
    mode = lot_mode(c)
    if mode == 'equal': return dict(binance=base, mt5=base)
    if mode == 'manual': return dict(binance=base, mt5=Decimal(str(c['strategy']['pair_lots_b'])))
    from native_points import points
    a,b = (Decimal(str(points(specs[k])['mid'])) for k in ('binance','mt5'))
    if not all(v.is_finite() and v>0 for v in (a,b)): raise ValueError('两腿每点价值无效')
    return dict(binance=base, mt5=base*Decimal(str(factor(c)))*a/b)


def target(g, leg):
    return g.get('leg_lots', {}).get(leg, g['qty'])


def ratio(g):
    return target(g,'mt5') / target(g,'binance') if g.get('leg_lots') else 1


def local(s, ms):
    return datetime.fromtimestamp(ms/1000, ZoneInfo(s['index_zone']))


def in_session(s, now):
    t = now.strftime('%H:%M')
    a,b = s['index_start'],s['index_end']
    return a <= t < b if a < b else t >= a or t < b


class Monitor:
    def __init__(self):
        self.day = None
        self.last = None
        self.samples = deque(maxlen=3662)

    def observe(self, c, q):
        s,ts = c['strategy'],q['time_ms']
        now = local(s,ts)
        day = now.date().isoformat()
        signature = (day,)+tuple((q[k].get('source_time_ms',q[k].get('time_ms')),q[k]['bid'],q[k]['ask']) for k in ('binance','mt5'))
        if signature == self.last: return self.stats
        mid = (q['entry']+q['exit'])/2
        a,b = ((q[k]['bid']+q[k]['ask'])/2 for k in ('binance','mt5'))
        if day != self.day:
            self.day = day
            self.low = self.high = mid
            self.mean = 0.
            self.count = 0
            self.samples.clear()
        self.low,self.high = min(self.low,mid),max(self.high,mid)
        self.count += 1
        self.mean += (mid-self.mean)/self.count
        width = self.high-self.low
        position = (mid-self.low)*100/width if width else None
        stats = dict(day=day, zone=s['index_zone'], session=in_session(s,now), factor=factor(c),
                     mid=mid, low=self.low, high=self.high, mean=self.mean, width=width,
                     position=position, count=self.count, since_ms=self.samples[0][0] if self.samples else ts,
                     band='待计算' if position is None else '低位' if position<=s['index_low'] else '高位' if position>=s['index_high'] else '中段',
                     friction=q['exit']-q['entry'])
        if not self.samples or ts//1000 > self.samples[-1][0]//1000:
            self.samples.append((ts,a,b,mid))
        # Binary lookup by timestamp. A gap must not masquerade as a return.
        from bisect import bisect_right
        for minutes in (5,15,60):
            at = ts-minutes*60000
            i = bisect_right(self.samples,(at,math.inf))-1
            if i>=0 and 0<=at-self.samples[i][0]<=5000:
                _,old_a,old_b,old_mid = self.samples[i]
                stats['strength_'+str(minutes)] = (a/old_a-b/old_b)*100
                stats['momentum_'+str(minutes)] = mid-old_mid
        self.last,self.stats = signature,stats
        return stats


def risk(engine, c, key, ms, q=None, *, update=False):
    """Use local calendar days. Include the full mark of carried positions."""
    s = c['strategy']
    now = local(s,ms)
    day = now.date().isoformat()
    midnight = now.replace(hour=0,minute=0,second=0,microsecond=0).timestamp()*1000
    scope = key.split('|',1)[1] if key.startswith(('index:', 'manual:')) else key
    state = engine.state
    realized = floating = 0.
    members = []
    for g in state['groups']:
        k = g.get('key') or ''
        if (k.split('|',1)[1] if k.startswith(('index:', 'manual:')) else k) != scope: continue
        if g['status']=='closed':
            if midnight <= (g.get('closed_ms') or 0) <= ms:
                realized += g.get('valuation',{}).get('net',0)
        elif k==key:
            v = engine.valuation(g,q) if q else g.get('valuation',{})
            floating += v.get('net',0)
            if g['status']=='open': members.append(g)
    limit = s['index_daily_limit']
    hit = bool(limit and realized+floating <= -limit)
    locked = state.get('index_stops',{}).get(scope)==day
    if update and hit and not locked:
        state.setdefault('index_stops',{})[scope]=day
        engine.pause('指数当日亏损已达上限，今日暂停新开仓')
    stopped = hit or locked
    out = dict(day=day, realized=realized, floating=floating, total=realized+floating,
               stopped=stopped, session=in_session(s,now), close=stopped and s['index_daily_action']=='close')
    if members and len(members)==len(engine.active()) and s['index_trail_start'] and s.get('control_mode')!='manual':
        ids = sorted(g['id'] for g in members)
        trail = state.get('index_trail',{})
        if trail.get('members')!=ids: trail = {}
        if update and floating > trail.get('peak',-math.inf):
            trail = dict(members=ids,peak=floating)
            state['index_trail']=trail
            engine.save('index_peak',trail)
        if trail:
            out['peak']=trail['peak']
            if trail['peak']>=s['index_trail_start']:
                out['floor']=trail['peak']-s['index_trail_gap']
                out['trailing_exit']=floating<=out['floor']
    return out


def blocked(report):
    if report.get('stopped'): return '指数当日亏损已达上限，今日暂停新开仓'
    if not report.get('session',True): return '当前不在指数新开仓时段'
    return ''
