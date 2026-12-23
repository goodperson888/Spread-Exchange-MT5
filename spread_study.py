"""Per-market spread studies. Only completed, paired local minutes train the bands."""
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import re
import sqlite3
import threading

MINUTE = 60000
REPLAY = 360
# These are starting points, not fitted trading rules.
PRESETS = {
    'exchange': ('交易所 × MT5', 'quantile', 1440, '两侧分开取分位，结合盘口深度和往返费用。'),
    'venues': ('跨终端同品种', 'touch', 240, '分别寻找反复触及的高低区，排除连续停留。'),
    'basis': ('期现配对', 'trend', 1440, '以滚动趋势为中心，减少长期基差漂移的影响。'),
    'index': ('指数对冲', 'z', 240, '按当前组合配比计算标准差偏离，请先核对手数和点值。'),
    'general': ('其他双品种', 'quantile', 240, '未识别为特定场景，按双边报价分布观察。'),
}


def recommend(pair):
    a,b=(str(pair.get(k,'')).upper() for k in ('short_symbol','long_symbol'))
    if pair.get('type')!='mt5_mt5':return 'exchange'
    if all(re.search(r'(?:US(?:30|100|500|2000)|NAS100|SPX500|DJ30)',v) for v in (a,b)):return 'index'
    gold=lambda v: 'XAU' in v or 'GOLD' in v
    future=lambda v: bool(re.search(r'^(?:#?M?GC)(?:$|[.#_-]|[FGHJKMNQUVXZ]?[0-9])',v)) or 'FUT' in v
    if (gold(a) and future(b)) or (gold(b) and future(a)):return 'basis'
    if pair.get('endpoints') and (a==b or gold(a) and gold(b)):return 'venues'
    return 'general'


def defaults(name):
    _,method,minutes,_=PRESETS[name]
    return dict(preset=name,method=method,minutes=minutes,upper=95,lower=5,z=2,
                mode='reference',pullback=0,horizon=30,reserve=0)


def validate(rule):
    if not isinstance(rule,dict) or set(rule)!=set(defaults('general')):
        raise ValueError('请完整填写指标参数')
    if (not isinstance(rule['preset'],str) or rule['preset'] not in PRESETS or rule['method'] not in ('off','quantile','touch','z','ema','trend') or
            rule['mode'] not in ('reference','alert','confirm','filter')):
        raise ValueError('指标预设、算法或使用方式无效')
    if rule['method']=='off' and rule['mode']!='reference':raise ValueError('关闭指标时只能选择仅供参考')
    for key,lo,hi in [('minutes',30,1440),('upper',80,99),('lower',1,20),('z',0.5,5),
                      ('horizon',5,120),('pullback',0,100000),('reserve',0,100000)]:
        x=rule[key]
        if type(x) not in (int,float) or not math.isfinite(x) or not lo<=x<=hi or (
                key in ('minutes','horizon','upper','lower') and type(x)!=int):
            raise ValueError(f'指标参数 {key} 超出范围 {lo}～{hi}')
    return dict(rule)


def quantile(values,p):
    i=(len(values)-1)*p/100
    k=int(i)
    return values[k]+(values[min(k+1,len(values)-1)]-values[k])*(i-k)


def band(times,values,now,rule,high,*,step=1):
    """Fit one price series; executable models always pass a single physical side."""
    n=len(values);ordered=sorted(values);mean=sum(values)/n
    sigma=math.sqrt(max(0,sum((v-mean)**2 for v in values)/n))
    method=rule['method'];sign=1 if high else -1
    p=rule['upper' if high else 'lower'];center=quantile(ordered,50)
    boundary=quantile(ordered,p);touches=None
    avg=sum(times)/n
    denom=sum((t-avg)**2 for t in times)
    slope=sum((v-mean)*(t-avg) for v,t in zip(values,times))/denom if denom else 0
    if method=='touch':
        # Crossings, not ticks spent outside. A missing minute cannot be a crossing.
        options=[]
        for pct in range(p,100 if high else 0,sign):
            level=quantile(ordered,pct)
            count=sum(1 for i in range(1,n) if times[i]==times[i-1]+step and
                      (values[i-1]<level<=values[i] if high else values[i-1]>level>=values[i]))
            options.append((count,sign*level,pct))
        touches,value,p=max(options);boundary=sign*value
    elif method in ('ema','trend','z'):
        center=mean
        if method=='ema':
            center=values[0]
            for i in range(1,n):
                center+=(values[i]-center)*(1-math.exp(-2*(times[i]-times[i-1])/rule['minutes']))
        if method=='trend':
            center=mean+slope*(now-avg)
            sigma=math.sqrt(sum((v-mean-slope*(t-avg))**2 for t,v in zip(times,values))/n)
        boundary=center+sign*rule['z']*sigma
    return dict(bound=boundary,center=center,mean=mean,sigma=sigma,slope_hour=slope*60,
                percentile=p if method in ('quantile','touch') else None,touches=touches)


def close_reference(rows,interval,now,study):
    """Chart-only summary from paired bar closes. No quotes, signals or gate state."""
    rule=study['rule'];step=interval//MINUTE;end=now//interval*interval
    start=end-rule['minutes']*MINUTE
    bars={r['time_ms']:r['spread'] for r in rows if start<=r['time_ms']<=end-interval
          and r['time_ms']%interval==0 and math.isfinite(r['spread'])}
    times=sorted(bars)
    info=dict(id=study['id'],rule=rule,count=len(times),step=step,as_of=end)
    if len(times)<8:return dict(info,reason='完整收盘价不足 8 根，请调整观察窗口或等待补取')
    values=[bars[t] for t in times]
    # Use closing times, not the opening timestamps used to position bars.
    closed=[(t+interval)//MINUTE for t in times]
    def bounds(spec):
        return [band(closed,values,closed[-1],spec,side,step=step) for side in (True,False)]
    high,low=bounds(rule)
    if rule['method']=='touch' and min(high['touches'],low['touches'])<2:
        info['fallback']='触及不足，暂用分位数'
        high,low=bounds(dict(rule,method='quantile'))
    if high['sigma']<1e-10 or high['bound']<=low['bound']:
        return dict(info,reason='收盘价波动不足，暂不画边界')
    return dict(info,start=times[0],end=times[-1]+interval,high=high['bound'],low=low['bound'],center=high['center'])


def fit(points,now,rule):
    times=[t for t in range(now-rule['minutes'],now) if t in points]
    required=max(25,math.ceil(rule['minutes']*.7))
    info=dict(count=len(times),required=required,ready=False,minute=now)
    if len(times)<required:
        return dict(info,warming=True,reason=f'有效分钟 {len(times)}/{required}，等待本机双边采样')
    if now-times[-1]>2:return dict(info,reason='近两分钟没有有效双边采样')
    for i,side in enumerate(('forward','reverse')):
        values=[points[t][i] for t in times]
        row=band(times,values,now,rule,i==0)
        info[side]=row
        if row['sigma']<1e-10:return dict(info,reason='波动不足，暂不判断边界')
        if row['touches'] is not None and row['touches']<2:return dict(info,reason='独立触及不足两次')
    return dict(info,ready=True,reason='')


def read_minutes(path,key,start,end,age,skew):
    from trading_engine import valid_group_quote
    db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=1)
    points={};limits=dict(max_quote_age_ms=age,max_clock_skew_ms=skew)
    try:
        for at,raw in db.execute('SELECT time,data FROM quote_minutes WHERE symbol=? AND time>=? AND time<? ORDER BY time',
                                 (key,start*MINUTE,end*MINUTE)):
            q=json.loads(raw);t=q.get('time_ms',0)
            if q.get('valid') is False or not at<=t<at+MINUTE or not valid_group_quote(q,key,limits,t):continue
            a=q.get('entry');b=q.get('exit')
            if all(type(v) in (float,int) and math.isfinite(v) for v in (a,b)) and a<=b:
                points[at//MINUTE]=(a,b)
    finally:db.close()
    return points


def trigger(previous,price,bound,sign,pullback):
    # Coordinates are normalized so a larger value is always a better entry.
    v=sign*price;limit=sign*bound
    if not pullback:return v>=limit,None
    if v<limit:return False,None
    peak=max(previous if previous is not None else v,v)
    return peak-v+1e-10>=pullback,peak


def replay(points,history,now,rule,side):
    """Walk forward from outside a band. Freeze the opposing exit at entry."""
    high=side=='forward';i=0 if high else 1;sign=1 if high else -1
    horizon=rule['horizon'];armed=False;peak=None;free=0;returns=[];holds=[];adverse=[]
    stats=dict(touches=0,signals=0,complete=0,hits=0,gaps=0,pending=0)
    for t in range(now-REPLAY,now):
        model=history.get(t)
        if not model or t not in points or t<free:
            armed=False;peak=None;continue
        price=points[t][i];bound=model[side]['bound']
        if sign*(price-bound)<0:
            armed=True;peak=None;continue
        if not armed:continue
        if peak is None:stats['touches']+=1
        ready,peak=trigger(peak,price,bound,sign,rule['pullback'])
        if not ready:continue
        armed=False;peak=None;stats['signals']+=1
        target=model['reverse' if high else 'forward']['center']
        worst=min(0,sign*(price-points[t][1-i]))
        for j in range(1,horizon+1):
            free=t+j
            if free>=now:stats['pending']+=1;break
            if free not in points:stats['gaps']+=1;break
            close=points[free][1-i];gross=sign*(price-close);worst=min(worst,gross)
            hit=sign*(close-target)<=0
            if hit or j==horizon:
                stats['hits']+=int(hit);stats['complete']+=1
                returns.append(gross);holds.append(j);adverse.append(worst);break
    if returns:
        stats.update(mean=sum(returns)/len(returns),worst=min(adverse),median_minutes=quantile(sorted(holds),50),
                     returns=returns)
    return stats


def analyze(points,now,rule,old=None):
    model=fit(points,now,rule)
    if not model['ready']:return model,{}
    # Reuse prior causal fits on the next minute. No scan or SQL in Engine.tick.
    history={};lines=[]
    for t in range(now-REPLAY,now+1):
        if t!=now and t not in points:continue
        fit_at=model if t==now else (old or {}).get(t) or fit(points,t,rule)
        if not fit_at['ready']:continue
        a,b=fit_at['forward'],fit_at['reverse']
        history[t]=dict(ready=True,forward=a,reverse=b)
        z=None if t==now else round((points[t][0]-a['center'])/a['sigma'],3)
        z2=None if t==now else round((points[t][1]-b['center'])/b['sigma'],3)
        lines.append([t*MINUTE,round(a['bound'],7),round(b['bound'],7),round(a['center'],7),round(b['center'],7),z,z2])
    model['lines']=lines
    for side in ('forward','reverse'):
        model[side]['review']=replay(points,history,now,rule,side)
    return model,history


class Studies:
    """One read-only background worker; a miss blocks only opted-in new entries."""
    def __init__(self,path,settings,write):
        self.path=path;self.settings=settings;self.write=write
        self.lock=threading.RLock();self.cache=OrderedDict();self.pending=set();self.peaks={}
        self.worker=ThreadPoolExecutor(1,thread_name_prefix='spread-study')
        self.records={};self.broken=False
        if settings.exists():
            try:
                self.records={k:validate(v) for k,v in json.loads(settings.read_text(encoding='utf-8')).items()}
                if any(not re.fullmatch('[a-f0-9]{64}',k) for k in self.records):raise ValueError('组合标识无效')
            except (OSError,ValueError,TypeError,AttributeError):self.broken=True
        self.filtered=any(r['mode']=='filter' for r in self.records.values())

    def close(self):self.worker.shutdown(wait=False,cancel_futures=True)

    @staticmethod
    def identity(key):return hashlib.sha256(key.encode()).hexdigest()

    def save(self,key,rule):
        if self.broken:raise ValueError('指标配置文件无法读取，请检查 spread-studies.json')
        clean=validate(rule);identity=self.identity(key)
        records={**self.records,identity:clean}
        self.write(self.settings,records)
        with self.lock:
            self.records=records;self.filtered=any(r['mode']=='filter' for r in records.values())
            self.cache.pop(identity,None);self.peaks.pop(identity,None)

    def _compute(self,identity,key,rule,minute,signature,old):
        try:
            points=read_minutes(self.path,key,minute-rule['minutes']-REPLAY,minute,*signature[-2:])
            model,history=analyze(points,minute,rule,old)
        except Exception:
            model=dict(ready=False,minute=minute,reason='本机分钟采样分析失败，下分钟重试');history={}
        with self.lock:
            self.cache[identity]=(signature,minute,model,history)
            self.cache.move_to_end(identity)
            while len(self.cache)>128:self.peaks.pop(self.cache.popitem(last=False)[0],None)
            self.pending.discard(identity)

    def chart_request(self,key,pair,now):
        # Read only; a chart request must never update live peaks or warm the gate.
        if self.broken:return None
        identity=self.identity(key)
        with self.lock:
            rule=self.records.get(identity) or defaults(recommend(pair))
            cached=self.cache.get(identity)
            if rule['method']=='off':return None
            if cached and cached[1]==now//MINUTE and not cached[2].get('warming'):return None
            return dict(id=identity,rule=rule)

    def inspect(self,key,pair,strategy,q,now,*,gate=False,observe=True):
        if self.broken:return dict(ready=False,reason='无法读取指标配置，暂停自动入场',blocked=True)
        if gate and not self.filtered:return None
        identity=self.identity(key);rule=self.records.get(identity)
        if gate and (not rule or rule['mode']!='filter'):return None
        suggested=recommend(pair);rule=rule or defaults(suggested)
        minute=now//MINUTE
        result=dict(id=identity,rule=rule,suggested=suggested,ready=False,minute=minute)
        if rule['method']=='off':return dict(result,reason='指标已关闭')
        signature=(tuple(rule.items()),strategy['max_quote_age_ms'],strategy['max_clock_skew_ms'])
        with self.lock:
            cached=self.cache.get(identity)
            if not cached or cached[:2]!=(signature,minute):
                if identity not in self.pending:
                    self.pending.add(identity)
                    old=cached[3] if cached and cached[0]==signature and cached[1]==minute-1 else None
                    self.worker.submit(self._compute,identity,key,rule,minute,signature,old)
                return dict(result,reason='正在分析本机分钟报价…')
            model=cached[2]
            if not model['ready']:return {**result,**model}
            from trading_engine import valid_group_quote
            valid=valid_group_quote(q,key,strategy,now) and q.get('valid') is not False and all(
                type(q.get(k)) in (int,float) and math.isfinite(q[k]) for k in ('entry','exit')) and q['entry']<=q['exit']
            update=observe and (gate or rule['mode']!='filter')
            if not valid:
                if update:self.peaks.pop(identity,None)
                return {**result,**model,'ready':False,'reason':'等待有效双边新报价'}
            result.update(model)
            # Never carry a peak over a quote interruption or a refitted band.
            previous=self.peaks.get(identity,{})
            if previous.get('minute')!=minute or not 0<=now-previous.get('at',0)<=strategy['max_quote_age_ms']:
                previous={}
            state=dict(at=now,minute=minute)
            for side,field,sign in [('forward','entry',1),('reverse','exit',-1)]:
                row=model[side];price=q[field]
                hit,state[side]=trigger(previous.get(side),price,row['bound'],sign,rule['pullback'])
                result[side]=dict(row,matched=hit,price=price,z_now=(price-row['center'])/row['sigma'],
                                  inside=sign*(price-row['bound'])>=0)
            if update:self.peaks[identity]=state
            return result

    def reset(self):
        with self.lock:self.peaks.clear()

    def gate(self,c,q,now,observe=True):
        if not self.filtered and not self.broken:return None
        from trading_config import pair_key
        key=pair_key(c)
        return self.inspect(key,c.get('pair',{}),c['strategy'],q,now,gate=True,observe=observe)


def allowed(signal,direction):
    return signal is None or bool(signal.get('ready') and signal[direction]['matched'])


def entry_signal(engine,c,plan,q,now,*,observe=True):
    studies=getattr(engine,'studies',None)
    if not studies or not engine.state.get('enabled'):return None
    signal=studies.gate(c,q,now,observe)
    if not signal or not signal.get('ready'):return signal
    if not any(signal[d]['matched'] for d in ('forward','reverse')):return signal
    # Compare an entry on its own side against a return to the OTHER side's
    # center. The bid/ask crossing is already present; do not subtract it twice.
    from entry_economics import estimate
    ref=getattr(engine,'commission_references',{}).get(q['key'],getattr(engine,'commission_reference',{})) or {}
    costs=estimate(c,plan,q,ref.get('legs',{}) if ref.get('key')==q['key'] else {},fresh=True,now=now) or {}
    scale=costs.get('usd_per_spread')
    for side,opposite,sign in [('forward','reverse',1),('reverse','forward',-1)]:
        item=signal[side]
        if not item['matched']:continue
        row=next((x for x in costs.get('rows',[]) if x['direction']==side),None)
        if not scale or not row or row.get('total_fees') is None:
            item['matched']=False;continue
        needed=row['total_fees']+row['buffer_usd']+signal['rule']['reserve']+max(0,row['min_net_profit'])
        target=sign*signal[opposite]['center']
        item['floor']=max(sign*item['bound'],target+needed/scale)
        item['space']=(sign*item['price']-target)*scale-needed
        item['matched']=item['space']>0
    return signal
