"""Bounded evidence for rejected chart samples; never changes trade eligibility."""
from collections import OrderedDict,deque
import math
import threading
import time


def finite(value):
    return isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value)


def invalid_evidence(quote,key,limits,now):
    q=quote or {};issues=[];result=dict(checked_ms=now)
    for field in ('max_quote_age_ms','max_clock_skew_ms'):
        if finite(limits.get(field)):result[field]=limits[field]
    if not q:issues.append('MISSING_QUOTE')
    if q.get('key')!=key:issues.append('KEY_MISMATCH')
    for side,leg in (('a','binance'),('b','mt5')):
        book=q.get(leg,{})
        bid,ask=book.get('bid'),book.get('ask')
        for field in ('bid','ask'):
            if finite(book.get(field)):result[side+'_'+field]=book[field]
        if not (finite(bid) and finite(ask) and 0<bid<=ask):issues.append(side.upper()+'_INVALID_PRICES')
        observed=book.get('observed_ms',book.get('time_ms'))
        if not finite(observed):issues.append(side.upper()+'_MISSING_TIME')
        else:
            age=now-observed;result[side+'_age_ms']=age
            if age < -1000:issues.append(side.upper()+'_FUTURE')
            if age>limits['max_quote_age_ms']:issues.append(side.upper()+'_STALE')
        transport=q.get(leg+'_transport',book.get('transport'))
        result[side+'_transport']=('ea_push' if transport=='EA Socket 推送' else
            'ws_push' if transport in ('WebSocket bookTicker','WebSocket 盘口') else
            'rest_poll' if transport=='REST 回退' else
            'terminal_poll' if isinstance(transport,str) and '轮询' in transport else 'unknown')
    if all(side+'_age_ms' in result for side in ('a','b')):
        result['local_skew_ms']=abs(result['a_age_ms']-result['b_age_ms'])
        if result['local_skew_ms']>limits['max_clock_skew_ms']:issues.append('LOCAL_SKEW')
    result['issues']=tuple(issues or ('UNKNOWN',))
    return result


class InvalidQuoteObservations:
    LIMIT=256
    INTERVAL_MS=30000

    def __init__(self):
        self.lock=threading.Lock();self.reset('unknown')

    def reset(self,mode):
        with self.lock:
            self.rows=deque(maxlen=self.LIMIT);self.latest=OrderedDict()
            self.total_samples=0;self.total_episodes=0
            self.mode=mode if mode in ('live','paper') else 'unknown'
            self.started_ms=int(time.time()*1000)

    def observe(self,key,evidence):
        now=evidence['checked_ms']
        signature=(evidence['issues'],evidence.get('max_quote_age_ms'),evidence.get('max_clock_skew_ms'),
                   evidence.get('a_transport'),evidence.get('b_transport'),evidence.get('stage'))
        with self.lock:
            self.total_samples+=1;row=self.latest.get(key)
            if row is None or row['_signature']!=signature or not 0<=now-row['first_ms']<self.INTERVAL_MS:
                if len(self.rows)==self.LIMIT:
                    old=self.rows[0]
                    if self.latest.get(old['_key']) is old:self.latest.pop(old['_key'],None)
                self.total_episodes+=1
                row=dict(_key=key,_signature=signature,first_ms=now,first=dict(evidence),samples=0)
                self.rows.append(row);self.latest[key]=row
                while len(self.latest)>self.LIMIT:self.latest.popitem(last=False)
            row.update(last_ms=now,latest=dict(evidence),samples=row['samples']+1)

    def snapshot(self):
        with self.lock:
            aliases={};rows=[]
            for row in self.rows:
                rows.append(dict(pair=aliases.setdefault(row['_key'],'P'+str(len(aliases)+1)),
                    first_ms=row['first_ms'],last_ms=row['last_ms'],samples=row['samples'],
                    first=dict(row['first']),latest=dict(row['latest'])))
            return dict(schema_version=1,mode=self.mode,started_ms=self.started_ms,episode_limit=self.LIMIT,
                        total_samples=self.total_samples,total_episodes=self.total_episodes,episodes=rows)


PROCESS_QUOTE_HEALTH=InvalidQuoteObservations()


def annotate_invalid(quote,key,limits,now):
    if quote.get('valid') is not False:return
    evidence=invalid_evidence(quote,key,limits,now)
    quote['quote_health']=evidence
    PROCESS_QUOTE_HEALTH.observe(key,evidence)
