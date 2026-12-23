"""Bounded, display-only bar history. Never uses the order journal or broker."""
import copy
import hashlib
import json
import math
import os
import threading
import time
from collections import OrderedDict
from pathlib import Path

import index_hedge
from pair_instruments import native_pair, short_symbol
from trading_config import pair_key
from trading_store import storage_error_message
from reference_diagnostics import PROCESS_REFERENCE_DIAGNOSTICS


from chart_periods import MAX_WINDOW_MINUTES, PERIODS, RESOLUTIONS, MAX_POINTS, MAX_PAGES, PAGE_SIZE
CACHE_TTL=900
MAX_HISTORY_ADJUSTMENT_MS=60000
HISTORY_JITTER_MS=2000


class Cancelled(Exception): pass


class HistoryError(ValueError):
    def __init__(self, message, diagnostics, code='unconfirmed_clock'):
        super().__init__(message)
        diagnostics['error_code']=code
        self.diagnostics=diagnostics


class HistoryRows(list):
    def __init__(self, rows, diagnostics):
        super().__init__(rows)
        self.diagnostics=diagnostics


def clock_row(leg,tick,observed):
    row=dict(leg=leg,tick_time_valid=positive(tick),observed_time_valid=positive(observed))
    for key,value in [('tick_time_ms',tick),('observed_ms',observed)]:
        if isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value): row[key]=value
    if positive(tick) and positive(observed): row['offset_ms']=tick-observed
    return row


def native_clock(terminal, names, cancel, check, diagnostics):
    """Prove a common advancing clock. This never changes execution timestamps."""
    first=terminal.call('chart_clock',timeout_seconds=check())
    def capture(probe):
        observed=probe.get('observed_ms');ticks=probe.get('ticks',{})
        rows=[clock_row(leg,ticks.get(name),observed) for leg,name in zip(('mt5','binance'),names)]
        diagnostics.setdefault('clock_samples',[]).extend(rows)
        if not positive(observed) or any(not positive(ticks.get(n)) for n in names):
            raise HistoryError('MT5 历史时间字段缺失，请导出诊断',diagnostics,'missing_time')
        return observed,[ticks[n] for n in names]
    observed,ticks=capture(first)
    offsets=[t-observed for t in ticks]
    if all(abs(x)<=120000 for x in offsets) and (len(names)!=2 or min(map(abs,offsets))<=10000):
        diagnostics.update(clock_state='utc_compatible',display_offset_ms=0)
        return 0
    if len(names)==2:
        # A single terminal supplies both raw bar series. Last-trade times
        # can differ, so use the newer symbol, never the mean of two ticks.
        quantum=15*60000
        offset=round(max(offsets)/quantum)*quantum
        diagnostics.update(clock_tolerance_ms=120000,display_offset_ms=offset)
        if abs(offset)>14*3600000 or any(abs(x-offset)>120000 for x in offsets):
            gap=abs(ticks[0]-ticks[1])/1000
            reason=(f'MT5 两腿时间不一致，{names[ticks.index(min(ticks))]} 最新报价落后 {gap:g} 秒'
                    if gap>120 else 'MT5 最新报价过旧或本机与平台时间偏移无法确认')
            raise HistoryError(reason+'，请检查行情和本机时间',diagnostics,'inconsistent_clocks')
        advances=[0,0]
        # A fixed residual on both advancing symbols may be PC clock drift or
        # a delayed feed. It is evidence for display only, never tick freshness.
        changes=[]
        for _ in range(8):
            if cancel.wait(.35): raise Cancelled()
            observed2,ticks2=capture(terminal.call('chart_clock',timeout_seconds=check()))
            if observed2<=observed or any(b<a for a,b in zip(ticks,ticks2)):
                raise HistoryError('MT5 报价时间跳变，暂不配对历史，请稍后重试',diagnostics,'clock_jump')
            for i,(before,after) in enumerate(zip(ticks,ticks2)):
                residual=after-observed2-offset
                if abs(residual)>120000:
                    raise HistoryError('MT5 报价时间跳变或过旧，暂不配对历史，请稍后重试',diagnostics,'clock_jump')
                if after>before:
                    changes.append((observed2,i,residual))
                    if abs(residual)<=10000:advances[i]+=1
            # One fresh update from each symbol or two from the more active
            # one. Both results must still pass their own bar clock checks.
            if sum(advances)>=2:
                diagnostics['clock_state']='shared_advancing' if all(advances) else 'single_advancing'
                return offset
            if (len({at for at,_,_ in changes})>=3 and len({leg for _,leg,_ in changes})==2
                    and changes[-1][0]-changes[0][0]>=1000):
                # The newest relative tick has the least sampling delay. Keep
                # the quarter-hour offset separate so bar keys stay aligned.
                residuals=[v for _,_,v in changes]
                adjustment=max(residuals)
                if (10000<abs(adjustment)<=MAX_HISTORY_ADJUSTMENT_MS
                        and adjustment-min(residuals)<=HISTORY_JITTER_MS):
                    diagnostics.update(clock_state='shared_compensated',history_clock_adjustment_ms=adjustment,
                                       clock_tolerance_ms=10000)
                    return offset
            observed,ticks=observed2,ticks2
        if changes and not sum(advances):
            delta=max(v for _,_,v in changes)/1000
            raise HistoryError(f'MT5 报价有更新，扣除时区后与本机相差约 {abs(delta):.1f} 秒，未能确认两品种的稳定偏差',
                               diagnostics,'unconfirmed_clock')
        raise HistoryError('MT5 未确认服务器时间，可能休市、报价稀疏或本机时间有偏差，请检查终端行情和系统时间',diagnostics,'ticks_not_advancing')
    offset=round(sum(offsets)/len(offsets)/60000)*60000
    if abs(offset)>14*3600000 or any(abs(x-offset)>10000 for x in offsets):
        raise HistoryError('MT5 两腿时间不一致或报价停更，无法确认共同历史时基；请导出诊断',diagnostics,'inconsistent_clocks')
    for _ in range(8):
        if cancel.wait(.35): raise Cancelled()
        observed2,ticks2=capture(terminal.call('chart_clock',timeout_seconds=check()))
        elapsed=observed2-observed
        advanced=[b-a for a,b in zip(ticks,ticks2)]
        if elapsed<=0 or any(x<0 or x>elapsed+3000 for x in advanced):
            raise HistoryError('MT5 报价时间跳变，暂不配对历史，请稍后重试',diagnostics,'clock_jump')
        if all(x>0 for x in advanced):
            if any(abs(t-observed2-offset)>10000 for t in ticks2):
                raise HistoryError('MT5 共同时间偏移不稳定，暂不配对历史',diagnostics,'unstable_offset')
            diagnostics.update(clock_state='shared_advancing',display_offset_ms=offset)
            return offset
    raise HistoryError('MT5 两腿未同时确认报价更新，不能区分时间偏移与旧报价；行情恢复后自动重试',diagnostics,'ticks_not_advancing')


def exchange_clock(terminal,symbol,cancel,check,diagnostics,*,verify_with_rates=False):
    """Measure the MT5 clock in the display worker, never the execution session.

    Require two distinct tick advances. A single old/frozen quote cannot be
    mistaken for a timezone. Only quarter-hour clock offsets are considered;
    historical daylight-saving changes are not inferred from this live probe.
    """
    tolerance=10000;quantum=15*60000
    def sample():
        check()
        probe=terminal.call('chart_clock',timeout_seconds=check())
        observed=probe.get('observed_ms');tick=probe.get('ticks',{}).get(symbol)
        diagnostics.setdefault('clock_samples',[]).append(clock_row('mt5',tick,observed))
        if not positive(observed) or not positive(tick):
            raise HistoryError('MT5 历史时间字段缺失，请导出诊断',diagnostics,'missing_time')
        return observed,tick
    observed,tick=sample();initial=tick-observed
    offset=round(initial/quantum)*quantum
    diagnostics.update(display_offset_ms=offset,alignment='mt5_to_exchange_utc',clock_tolerance_ms=tolerance)
    residual=initial-offset
    detail=f'扣除时区后 MT5 相对本机 {residual/1000:+.1f} 秒'
    # Only the full bar reader can validate a provisional adjustment against
    # the current candle. A tick-only probe must stay strict.
    if abs(offset)>14*3600000:
        raise HistoryError('MT5 报价与本机相差超过可识别的时区范围，请检查行情及系统时间',diagnostics,'inconsistent_clocks')
    limit=MAX_HISTORY_ADJUSTMENT_MS if verify_with_rates else tolerance
    if abs(residual)>limit:
        raise HistoryError(f'{detail}，超出 {limit//1000} 秒校验范围，请检查行情及系统时间',diagnostics,'inconsistent_clocks')
    updates=[]
    for _ in range(8):
        if cancel.wait(.35):raise Cancelled()
        observed2,tick2=sample();elapsed=observed2-observed;advanced=tick2-tick
        if elapsed<=0 or advanced<0 or advanced>elapsed+3000:
            raise HistoryError('MT5 报价时间跳变，暂不配对跨平台历史，请稍后重试',diagnostics,'clock_jump')
        delta=tick2-observed2-offset
        if abs(delta-residual)>3000 or (advanced and abs(delta)>limit):
            raise HistoryError(f'MT5 时间偏移不稳定（{detail}），暂不配对跨平台历史',diagnostics,'unstable_offset')
        observed,tick=observed2,tick2
        if not advanced:continue
        updates.append((observed,delta))
        values=[v for _,v in updates]
        if len(updates)>=2 and all(abs(v)<=tolerance for v in values):
            diagnostics['clock_state']='mt5_advancing'
            return offset
        if verify_with_rates and len(updates)>=3 and observed-updates[0][0]>=1000:
            # Never translate bar timestamps by seconds: only the quarter-hour
            # zone is used for matching. Recheck the residual at chart_rates.
            if max(values)-min(values)>HISTORY_JITTER_MS:
                raise HistoryError(f'MT5 更新时偏差波动超过 2 秒（{detail}），暂不配对跨平台历史',diagnostics,'unstable_offset')
            diagnostics.update(history_clock_adjustment_ms=max(values),clock_tolerance_ms=HISTORY_JITTER_MS)
            return offset
    raise HistoryError(f'MT5 报价未确认持续更新（{detail}，检测到 {len(updates)} 次更新），行情恢复后自动重试',diagnostics,'ticks_not_advancing')


def period_for(minutes):
    return 'M1' if minutes<=1440 else 'M5' if minutes<=10080 else 'M15' if minutes<=43200 else 'H1'


def positive(value):
    return isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value) and value>0


def normalized_bars(rows,start,end,interval):
    bars={}
    if not isinstance(rows,list) or len(rows)>MAX_POINTS: raise ValueError('历史 K 线数量或格式异常')
    for row in rows:
        at=row.get('t');close=row.get('close')
        if not positive(at) or int(at)!=at or int(at)%interval or not positive(close):
            raise ValueError('历史 K 线时间或价格无效')
        if at in bars: raise ValueError('历史 K 线时间重复，无法安全配对')
        if start<=at and at+interval<=end: bars[int(at)]=float(close)
    return bars


def align_bars(short,long,start,end,interval):
    a=normalized_bars(short,start,end,interval);b=normalized_bars(long,start,end,interval)
    # No nearest-price joins, forward filling, interpolation, or high-low subtraction.
    return [dict(time_ms=at,short_close=a[at],long_close=b[at]) for at in sorted(a.keys() & b.keys())]


def fetch_bars(config,period,start,end,cancel):
    """Dedicated native worker and public HTTP client; no trading credentials."""
    if config.get('pair',{}).get('endpoints'):
        return fetch_terminal_bars(config,period,start,end,cancel)
    from trading_brokers import Terminal, Binance
    interval=PERIODS[period];deadline=time.monotonic()+45
    diagnostics=dict(period=period,start_ms=start,end_ms=end,checked_ms=int(time.time()*1000),stage='initialize',legs=[])
    def check():
        if cancel.is_set(): raise Cancelled()
        remaining=deadline-time.monotonic()
        if remaining<=0: raise ValueError('历史补取超时，可稍后重试')
        return min(12,remaining)
    settings=copy.deepcopy(config['mt5'])
    settings.pop('mcp_token',None)
    if native_pair(config): settings['pair_symbols']=[short_symbol(config),settings['symbol']]
    terminal=Terminal(settings,config['execution']['magic'],read_only=True,timeout_seconds=check())
    client=None
    try:
        offset=0
        diagnostics['stage']='clock'
        if native_pair(config):
            offset=native_clock(terminal,[settings['symbol'],short_symbol(config)],cancel,check,diagnostics)
        else:
            offset=exchange_clock(terminal,settings['symbol'],cancel,check,diagnostics,verify_with_rates=True)
        if offset%interval:
            raise HistoryError('报价时间偏移与历史周期不匹配，暂不换算显示时间',diagnostics)
        adjustment=diagnostics.get('history_clock_adjustment_ms',0)
        def read(symbol,leg):
            diagnostics['stage']='rates'
            result=terminal.call('chart_rates',symbol=symbol,period=period,start_ms=start+offset,end_ms=end+offset,
                                 clock_offset_ms=offset,
                                 timeout_seconds=check())
            check()
            if result.get('symbol')!=symbol: raise ValueError('历史品种与当前组合不符')
            tick=result.get('tick_time_ms');observed=result.get('observed_ms')
            row=dict(clock_row(leg,tick,observed),bar_count=len(result.get('bars',[])))
            if positive(result.get('current_bar_ms')): row['current_bar_ms']=result['current_bar_ms']
            diagnostics['legs'].append(row)
            tolerance=diagnostics.get('clock_tolerance_ms',120000)
            if not positive(tick) or not positive(observed) or abs(tick-observed-offset-adjustment)>tolerance:
                detail=f'（平台原始时间−本机 {int(tick-observed)} ms）' if positive(tick) and positive(observed) else '（时间字段缺失）'
                raise HistoryError('MT5 最新报价过旧或原始时间与已验证偏移不一致'+detail+'，历史时基尚未确认',diagnostics)
            if adjustment or not native_pair(config):
                previous=next(s for s in reversed(diagnostics['clock_samples']) if s['leg']==leg)
                if observed<previous['observed_ms'] or tick<previous['tick_time_ms']:
                    raise HistoryError('MT5 历史读取期间时间倒退，暂不配对历史，请稍后重试',diagnostics,'clock_jump')
            current=result.get('current_bar_ms')
            if (offset or adjustment or not native_pair(config)) and (not positive(current) or current%interval or
                           not 0<=tick-current<interval+(120000 if native_pair(config) and not adjustment else 0)):
                raise HistoryError('MT5 当前 K 线与报价的原始时基不一致，暂不换算历史，请导出诊断',diagnostics,'bar_clock_mismatch')
            if adjustment:
                # A fast PC may already be in the next minute. Do not cache
                # the server's forming candle as a completed historical bar.
                return [bar for bar in result['bars'] if bar['t']+interval<=current]
            return result['bars']
        long=read(settings['symbol'],'mt5')
        if adjustment and not native_pair(config):diagnostics['clock_state']='mt5_compensated'
        if native_pair(config): short=read(short_symbol(config),'binance')
        else:
            diagnostics['stage']='exchange'
            from exchange_venues import venue
            if venue(config)=='lighter':
                from lighter_broker import Lighter
                client=Lighter(config.get('lighter',{}))
                short=client.chart_bars(config['symbol'],period,start,end,check)
                cursor=end;page=[]
            else:
                client=Binance(production=True,proxy_url=config.get('binance',{}).get('proxy_url',''))
                short=[];cursor=start
            for _ in range(MAX_PAGES):
                if cursor>=end: break
                page=client.request('/fapi/v1/klines',dict(symbol=config['symbol'],
                    interval=RESOLUTIONS[period],startTime=cursor,endTime=end-1,limit=PAGE_SIZE),
                    timeout=min(5,check()))
                if not isinstance(page,list) or len(page)>PAGE_SIZE: raise ValueError('币安历史 K 线格式异常')
                if not page: break
                try: rows=[dict(t=int(row[0]),close=float(row[4])) for row in page]
                except (ValueError,TypeError,IndexError): raise ValueError('币安历史 K 线字段异常') from None
                if any(row['t']<cursor or row['t']>=end for row in rows): raise ValueError('币安历史返回了请求区间之外的数据')
                short.extend(rows)
                next_cursor=max(row['t'] for row in rows)+interval
                if next_cursor<=cursor: raise ValueError('币安历史分页未推进')
                cursor=next_cursor
                if len(short)>MAX_POINTS: raise ValueError('历史 K 线超过显示上限')
            if cursor<end and len(page)==PAGE_SIZE: raise ValueError('历史分页超过单次上限')
        check()
        diagnostics.update(stage='align',short_bars=len(short),long_bars=len(long))
        if native_pair(config):
            rows=align_bars(short,long,start+offset,end+offset,interval)
            # Two symbols on one server share raw bar times.
            for row in rows:
                row['source_time_ms']=row['time_ms']
                row['time_ms']-=offset
        else:
            # The exchange is already UTC. Convert ONLY the MT5 leg before an
            # exact completed-bar join; never shift exchange prices with MT5.
            long=[{**row,'t':row['t']-offset} for row in long]
            rows=align_bars(short,long,start,end,interval)
            for row in rows:
                row.update(source_time_ms=row['time_ms'],exchange_source_time_ms=row['time_ms'],
                           mt5_source_time_ms=row['time_ms']+offset)
        diagnostics['paired_count']=len(rows)
        diagnostics['stage']='complete'
        return HistoryRows(rows,diagnostics)
    except Cancelled: raise
    except HistoryError: raise
    except Exception as exc:
        raise HistoryError(str(exc),diagnostics,'fetch_failed') from None
    finally:
        terminal.close()
        if client is not None and hasattr(client,'close'):client.close()


def fetch_terminal_bars(config,period,start,end,cancel):
    """Calibrate each server independently before joining the fixed pair in UTC."""
    from trading_brokers import Terminal
    from mt5_pool_config import endpoint_settings
    diagnostics=dict(period=period,start_ms=start,end_ms=end,checked_ms=int(time.time()*1000),
                     stage='clock',legs=[],clock_state='independent_servers',server_offsets={})
    deadline=time.monotonic()+45;bars={}
    def check():
        if cancel.is_set():raise Cancelled()
        remaining=deadline-time.monotonic()
        if remaining<=0:raise ValueError('历史补取超时')
        return min(12,remaining)
    try:
        for leg,e in config['pair']['endpoints'].items():
            settings=endpoint_settings(config,e)
            terminal=Terminal(settings,config['execution']['magic'],read_only=True,timeout_seconds=check())
            try:
                clock={};offset=native_clock(terminal,[e['symbol']],cancel,check,clock)
                if offset%PERIODS[period]:raise ValueError('终端时间偏移与所选历史周期不匹配')
                diagnostics['server_offsets'][leg]=offset
                result=terminal.call('chart_rates',symbol=e['symbol'],period=period,start_ms=start+offset,
                    end_ms=end+offset,clock_offset_ms=offset,timeout_seconds=check())
                tick=result.get('tick_time_ms');observed=result.get('observed_ms')
                diagnostics['legs'].append(dict(clock_row(leg,tick,observed),bar_count=len(result.get('bars',[]))))
                if (result.get('symbol')!=e['symbol'] or not positive(tick) or not positive(observed)
                        or abs(tick-observed-offset)>120000):raise ValueError('独立终端历史时基尚未核验')
                if offset and (not positive(result.get('current_bar_ms')) or not 0<=tick-result['current_bar_ms']<PERIODS[period]+120000):
                    raise ValueError('终端当前 K 线与报价时基不一致')
                bars[leg]=[{**row,'t':row['t']-offset} for row in result['bars']]
            finally:terminal.close()
        rows=align_bars(bars['binance'],bars['mt5'],start,end,PERIODS[period])
        diagnostics.update(stage='complete',paired_count=len(rows))
        return HistoryRows(rows,diagnostics)
    except Cancelled:raise
    except Exception as exc:raise HistoryError(str(exc),diagnostics,'independent_clock_failed') from None


def percentile(values,fraction):
    at=(len(values)-1)*fraction;left=int(at);right=min(len(values)-1,left+1)
    return values[left]+(values[right]-values[left])*(at-left)


class ReferenceHistory:
    def __init__(self,directory,fetch=fetch_bars):
        self.directory=Path(directory);self.fetch=fetch
        self.lock=threading.Lock();self.entries=OrderedDict();self.pending=None
        self.thread=None;self.cancel=threading.Event();self.stopped=False;self.active_key=None

    def close(self):
        with self.lock:
            self.stopped=True;self.pending=None;self.cancel.set()

    def diagnostics(self):
        with self.lock:
            return [dict(state=entry['state'],**copy.deepcopy(entry.get('diagnostics',{})))
                    for entry in self.entries.values() if entry.get('diagnostics')]

    def suspend(self):
        with self.lock:
            if self.pending: self.entries[self.pending[0]]['state']='idle'
            self.pending=None;self.cancel.set()

    def request(self,config,minutes,local_samples,connected=True,*,study=None):
        minutes=max(1,min(MAX_WINDOW_MINUTES,int(minutes)));interval=PERIODS[period_for(minutes)]
        now=int(time.time()*1000);start=now-minutes*60000
        if not config or config['mt5']['adapter']!='native':
            return dict(state='unavailable',message='历史参考补取需要 Windows 原生 MT5；当前仍显示本机采样。',samples=[])
        if index_hedge.lot_mode(config)=='manual' and '_pair_factor' not in config:
            return dict(state='unavailable',message='请连接 MT5 核验双腿点值后，再按实际 K 补取历史。',samples=[])
        # Only fill periods for which local executable quote sampling is missing.
        covered={int(q['time_ms'])//interval for q in local_samples
                 if q.get('valid') is not False and start<=q.get('time_ms',0)<=now}
        end=now-now%interval
        # Ignore the partial bucket at the left edge and the still forming one.
        missing=[at for at in range(start+(-start)%interval,end,interval) if at//interval not in covered]
        if not missing:
            return dict(state='local',message='所选窗口已有本机采样，无需补取历史参考。',samples=[])
        key=hashlib.sha256((pair_key(config)+'|'+str(minutes)+'|reference-v3').encode()).hexdigest()
        with self.lock:
            entry=self.entries.get(key)
            if entry: self.entries.move_to_end(key)
            if entry is None:
                entry=dict(state='idle',rows=[],updated_at=0)
                self.entries[key]=entry
            if not self.stopped and entry['state'] not in ('loading','queued'):
                retry=(entry['state']=='error' or entry.get('diagnostics',{}).get('history_cached')
                       or (entry['state']=='ready' and not entry['rows']))
                elapsed=time.monotonic()-entry['updated_at']
                new_gap=missing[-1]>=entry.get('checked_end',end)
                stale=not entry['updated_at'] or elapsed>=(60 if retry or new_gap else CACHE_TTL)
                if (connected and stale) or (not connected and not entry.get('cache_checked')):
                    if self.pending and self.pending[0]!=key:
                        self.entries[self.pending[0]]['state']='idle'
                    entry['state']='queued'
                    # Secrets are not retained by the display worker or cache.
                    clean={k:copy.deepcopy(config[k]) for k in ('mt5','execution','pair','symbol') if k in config}
                    clean['mt5'].pop('mcp_token',None)
                    clean['binance']={'proxy_url':config.get('binance',{}).get('proxy_url','')}
                    clean['lighter']={k:copy.deepcopy(config.get('lighter',{}).get(k)) for k in ('account_index','api_key_index','proxy_url')}
                    self.pending=(key,clean,period_for(minutes),start-start%interval,end,connected,missing)
                    if self.active_key and self.active_key!=key: self.cancel.set()
                    if self.thread is None or not self.thread.is_alive():
                        self.thread=threading.Thread(target=self._run,name='chart-reference-history',daemon=True)
                        self.thread.start()
            while len(self.entries)>8:
                oldest=next(iter(self.entries))
                if oldest==self.active_key: self.entries.move_to_end(oldest);continue
                self.entries.pop(oldest)
            rows=list(entry['rows']);state=entry['state'];error=entry.get('error','')
            warning=entry.get('cache_warning','')
            diagnostics=copy.deepcopy(entry.get('diagnostics',{}))
        fx=1. if native_pair(config) else float(config['costs']['usdt_usd'])
        if not positive(fx): return dict(state='error',message='参考汇率无效，无法计算历史价差。',samples=[])
        values=[dict(time_ms=row['time_ms'],spread=row['short_close']*fx-index_hedge.factor(config)*row['long_close'])
                for row in rows if start<=row['time_ms'] and row['time_ms']+interval<=now]
        values=[row for row in values if math.isfinite(row['spread'])]
        ordered=sorted(row['spread'] for row in values)
        stats=(dict(count=len(ordered),minimum=ordered[0],maximum=ordered[-1],median=percentile(ordered,.5),
                    p10=percentile(ordered,.1),p90=percentile(ordered,.9)) if ordered else None)
        messages={'queued':'正在排队补取平台历史…','loading':'正在后台补取平台历史…',
                  'ready':'已补取同周期收盘价参考；只供观察，不参与交易判断。',
                  'error':error,'idle':'连接双边行情后可后台补取历史参考。'}
        message=messages.get(state,'历史参考尚未就绪')
        if state=='ready' and diagnostics.get('display_offset_ms'):
            hours=diagnostics['display_offset_ms']/3600000
            if diagnostics.get('alignment')=='mt5_to_exchange_utc':
                message+=f" MT5 时间偏移 {hours:+g} 小时已验证，K 线按本次偏移换算后与交易所 UTC 时间配对；历史夏令时变更未校准，仅供参考。"
            else:
                message+=f" 两腿原始 K 线按同一服务器时间配对；横轴按本次共同偏移 {hours:+g} 小时换算，仅供参考，历史夏令时未校准。"
        if not connected: message='未连接；保留已缓存的历史参考，不发起平台请求。'
        if state=='ready' and not values:
            message='平台未返回可按同一时间配对的完整 K 线，保留空缺。'
            if connected and not rows:message+='约 1 分钟后自动重试。'
        if state=='ready' and 'short_bars' in diagnostics and 'long_bars' in diagnostics:
            left,right=(('MT5 A','MT5 B') if native_pair(config) else
                        ('Lighter' if config.get('pair',{}).get('exchange')=='lighter' else '币安','MT5'))
            message+=f" 最近一次读取：{left} {diagnostics['short_bars']} 根，{right} {diagnostics['long_bars']} 根。"
        if state=='ready' and connected and diagnostics.get('history_clock_adjustment_ms'):
            delta=diagnostics['history_clock_adjustment_ms']/1000
            message+=f' 历史校验已自动补偿 {delta:+.1f} 秒（扣除时区后 MT5 相对本机），不影响实盘校验。'
        unmatched=len(set(missing)-{v['time_ms'] for v in values})
        if connected and state=='error':
            stage={'initialize':'连接终端','clock':'核对报价时间','rates':'读取 MT5 历史',
                   'exchange':'读取交易所历史','align':'配对双边时间'}.get(diagnostics.get('stage'))
            if stage:message+=f'（{stage}）'
            message+='。约 1 分钟后自动重试。'
        if state=='ready' and unmatched:
            message+=f' {unmatched} 个完整周期无配对数据（可能休市或历史不足），不跨缺口连线。'
        preview={}
        if study and connected and state=='ready':
            # Use a single consistent series, including bars hidden under local quotes.
            from spread_study import close_reference
            preview['study_reference']=close_reference(values,interval,now,study)
        return dict(**preview,state=state,message=message,unpaired_count=unmatched,samples=[row for row in values if row['time_ms']//interval not in covered],
                    stats=stats,interval_ms=interval,period=period_for(minutes),fx=fx,reference_only=True,
                    source=f'MT5 收盘价 A − {index_hedge.factor(config):g} × B' if index_hedge.lot_mode(config)!='equal' else 'MT5 双品种收盘价' if native_pair(config) else ('Lighter' if config.get('pair',{}).get('exchange')=='lighter' else '币安')+'合约成交收盘价 × 当前参考汇率 − MT5 收盘价',
                    coverage_start=values[0]['time_ms'] if values else None,
                    coverage_end=values[-1]['time_ms']+interval if values else None,cache_warning=warning,diagnostics=diagnostics)

    def _read_cache(self,key,start,end,interval,allow_stale=False):
        try:
            path=self.directory/(key+'.json')
            if path.stat().st_size>1024*1024: return None
            data=json.loads(path.read_text(encoding='utf-8'))
            ttl=7*86400 if allow_stale else CACHE_TTL
            if (data.get('schema')!=1 or (not allow_stale and data.get('start')>start) or data.get('end')>end or
                    end-data.get('end',0)>ttl*1000 or
                    not 0<=time.time()-data.get('written_at',0)<=ttl): return None
            rows=data['rows']
            if (not isinstance(rows,list) or len(rows)>MAX_POINTS or
                    any(not positive(r.get('time_ms')) or r['time_ms']%interval or not positive(r.get('short_close')) or
                        not positive(r.get('long_close')) for r in rows)): return None
            times=[r['time_ms'] for r in rows]
            if times!=sorted(set(times)) or any(t<data['start'] or t+interval>data['end'] for t in times): return None
            result=HistoryRows(rows,data.get('diagnostics',{}))
            result.checked_end=data['end']
            return result
        except (OSError,ValueError,TypeError,KeyError,AttributeError): return None

    def _write_cache(self,key,rows,start,end):
        self.directory.mkdir(parents=True,exist_ok=True)
        path=self.directory/(key+'.json');temporary=path.with_suffix('.tmp')
        try:
            temporary.write_text(json.dumps(dict(schema=1,start=start,end=end,written_at=time.time(),rows=rows,
                diagnostics=getattr(rows,'diagnostics',{})),allow_nan=False),encoding='utf-8')
            os.replace(temporary,path)
            files=sorted(self.directory.glob('*.json'),key=lambda p:p.stat().st_mtime,reverse=True)
            for old in files[8:]: old.unlink(missing_ok=True)
        finally:
            temporary.unlink(missing_ok=True)

    def _fill(self,config,period,start,end,cancel,missing,cached):
        # One bounded request per pass. Repair the new tail before revisiting
        # older holes (some markets have no bars on weekends).
        interval=PERIODS[period]
        prior=cached if cached and cached.diagnostics.get('stage')=='complete' else None
        keep={row['time_ms']:row for row in prior or () if start<=row['time_ms']<end}
        holes=[at for at in missing if at not in keep]
        if not holes and prior: return prior
        tail=[at for at in holes if prior and at>=prior.checked_end]
        wanted=tail or holes
        lo,hi=wanted[0],wanted[-1]+interval
        fresh=self.fetch(config,period,lo,hi,cancel)
        info=dict(getattr(fresh,'diagnostics',{}))
        if prior and prior.diagnostics.get('display_offset_ms')!=info.get('display_offset_ms'):
            # Never splice two clock regimes. Re-read under one verified clock.
            if lo!=missing[0] or hi!=missing[-1]+interval:
                return self.fetch(config,period,missing[0],missing[-1]+interval,cancel)
            keep={}
        keep.update((r['time_ms'],r) for r in fresh if start<=r['time_ms']<end)
        info.update(fetched_count=len(fresh),paired_count=len(keep),unpaired_count=sum(t not in keep for t in missing))
        return HistoryRows([keep[t] for t in sorted(keep)],info)

    def _run(self):
        while True:
            with self.lock:
                if self.stopped or self.pending is None:
                    self.active_key=None;self.thread=None;return
                key,config,period,start,end,allow_fetch,missing=self.pending;self.pending=None
                self.active_key=key;self.cancel=threading.Event();cancel=self.cancel
                self.entries[key]['state']='loading'
            try:
                interval=PERIODS[period]
                rows=self._read_cache(key,start,end,interval)
                # The first MT5 history read may return no bars while the
                # terminal synchronizes. An empty cache must not mask a retry.
                if allow_fetch and (not rows or missing[-1]>=rows.checked_end):rows=None
                from_cache=rows is not None
                if rows is None and not allow_fetch:
                    with self.lock: self.entries[key].update(state='idle',cache_checked=True)
                    continue
                if rows is None:
                    cached=self._read_cache(key,start,end,interval,allow_stale=True)
                    rows=self._fill(config,period,start,end,cancel,missing,cached)
                if cancel.is_set(): raise Cancelled()
                warning=''
                try:
                    if not from_cache and not hasattr(rows,'checked_end'): self._write_cache(key,rows,start,end)
                except OSError as exc: warning='参考历史缓存未写入：'+storage_error_message(exc)
                with self.lock: self.entries[key].update(state='ready',rows=rows,updated_at=time.monotonic(),error='',cache_warning=warning,cache_checked=True,
                    checked_end=getattr(rows,'checked_end',end),diagnostics=getattr(rows,'diagnostics',{}))
            except Cancelled:
                with self.lock: self.entries[key]['state']='idle'
            except Exception as exc:
                # Closed markets cannot prove a new timezone from frozen ticks.
                # Reuse only this exact pair/window's previously verified bars;
                # never derive a fresh offset, fill holes or alter execution clocks.
                code=getattr(exc,'diagnostics',{}).get('error_code')
                cached=(self._read_cache(key,start,end,PERIODS[period],allow_stale=True)
                        if isinstance(exc,HistoryError) and code in ('inconsistent_clocks','ticks_not_advancing','unconfirmed_clock') else None)
                if cached and getattr(cached,'diagnostics',{}).get('stage')=='complete':
                    diagnostics={**cached.diagnostics,'history_cached':True,'error_code':code,'cache_fallback_ms':int(time.time()*1000),
                                 'clock_samples':exc.diagnostics.get('clock_samples',[])}
                    with self.lock:self.entries[key].update(state='ready',rows=cached,error='',updated_at=time.monotonic(),
                        diagnostics=diagnostics,cache_checked=True,
                        cache_warning='MT5 行情停更或本次时基未确认；仅保留此前已验证的历史缓存，空缺保留，连接时约 1 分钟后重试。')
                else:
                    with self.lock: self.entries[key].update(state='error',error='历史参考补取失败：'+storage_error_message(exc),updated_at=time.monotonic(),
                        diagnostics=getattr(exc,'diagnostics',dict(period=period,start_ms=start,end_ms=end,checked_ms=int(time.time()*1000))))
            PROCESS_REFERENCE_DIAGNOSTICS.set_chart(self.diagnostics())
