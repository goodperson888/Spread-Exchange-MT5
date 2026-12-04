"""Bounded, memory-only timings. Fixed labels; no payloads, stacks or thread names."""
from collections import deque
from contextlib import contextmanager
import threading
import time


PHASES={'idle','connect','subscribe','receive','decode','validate_message','book','callback',
        'heartbeat','reconnect','closed','collect','wait','history','outside_receive'}
OPERATIONS={'other','connect','push_setup','strategy','start','pause','exit_rules','entry_threshold',
            'manual_close','adoption_plan','adoption_confirm','adoption_manage','reconcile','snapshot',
            'chart','chart_reference','config','external_capture','external_publish','external_apply',
            'maintenance_capture','maintenance_publish'}


class PhaseTrace:
    def __init__(self):
        self.lock=threading.Lock()
        self.phase='idle';self.entered=None;self.entered_ms=None
        self.timings={};self.events=deque(maxlen=64)

    def enter(self,phase):
        if phase not in PHASES:phase='idle'
        now=time.perf_counter();wall=int(time.time()*1000)
        with self.lock:
            if self.entered is not None:
                elapsed=round(max(0,now-self.entered)*1000,3)
                stats=self.timings.setdefault(self.phase,dict(count=0,last_ms=0,max_ms=0))
                stats.update(count=stats['count']+1,last_ms=elapsed,max_ms=max(stats['max_ms'],elapsed))
                limit=1500 if self.phase in ('receive','wait','idle') else 100
                if elapsed>=limit:
                    self.events.append(dict(kind='slow_phase',phase=self.phase,started_ms=self.entered_ms,
                                            completed_ms=wall,elapsed_ms=elapsed))
            self.phase,self.entered,self.entered_ms=phase,now,wall

    def gap(self,elapsed_ms):
        if elapsed_ms is None or elapsed_ms<1500:return
        with self.lock:
            self.events.append(dict(kind='message_gap',phase='receive',completed_ms=int(time.time()*1000),
                                    elapsed_ms=round(elapsed_ms,3)))

    def measure(self,phase,elapsed_ms):
        if phase not in PHASES:return
        elapsed_ms=round(max(0,elapsed_ms),3)
        with self.lock:
            stats=self.timings.setdefault(phase,dict(count=0,last_ms=0,max_ms=0))
            stats.update(count=stats['count']+1,last_ms=elapsed_ms,max_ms=max(stats['max_ms'],elapsed_ms))
            if elapsed_ms>=100:
                self.events.append(dict(kind='slow_phase',phase=phase,completed_ms=int(time.time()*1000),elapsed_ms=elapsed_ms))

    def snapshot(self):
        now=time.perf_counter()
        with self.lock:
            result=dict(schema_version=1,phase=self.phase,timings={k:dict(v) for k,v in self.timings.items()},
                        events=[dict(row) for row in self.events])
            if self.entered is not None:
                result.update(phase_started_ms=self.entered_ms,phase_age_ms=round(max(0,now-self.entered)*1000,3))
            return result


class ObservedRLock:
    """RLock semantics with a separate metadata lock, readable during contention."""
    def __init__(self):
        self.inner=threading.RLock();self.meta=threading.Lock()
        self.owner=None;self.stack=[];self.waiters={};self.events=deque(maxlen=96)
        self.started=self.started_ms=None
        self.acquisitions=self.slow_waits=self.slow_holds=0
        self.max_wait_ms=self.max_hold_ms=0

    def acquire(self,blocking=True,timeout=-1,*,operation='other'):
        if operation not in OPERATIONS:operation='other'
        ident=threading.get_ident();started=time.perf_counter();wall=int(time.time()*1000)
        with self.meta:
            owner=self.stack[-1] if self.stack else None
            self.waiters[ident]=dict(operation=operation,started_ms=wall,_counter=started,owner_at_start=owner)
        try:
            acquired=self.inner.acquire(blocking,timeout)
        finally:
            # Keep metadata transitions ordered with release/acquire transitions.
            with self.meta:
                self.waiters.pop(ident,None)
        if not acquired:return False
        now=time.perf_counter();elapsed=round(max(0,now-started)*1000,3)
        with self.meta:
            self.acquisitions+=1;self.max_wait_ms=max(self.max_wait_ms,elapsed)
            if elapsed>=100:
                self.slow_waits+=1
                self.events.append(dict(kind='wait',operation=operation,owner_at_start=owner,
                    started_ms=wall,completed_ms=int(time.time()*1000),elapsed_ms=elapsed))
            if not self.stack:
                self.owner=ident;self.started=now;self.started_ms=int(time.time()*1000)
            self.stack.append(operation)
        return True

    def release(self):
        with self.meta:
            if self.owner!=threading.get_ident() or not self.stack:
                raise RuntimeError('cannot release un-acquired lock')
            operation=self.stack.pop()
            if not self.stack:
                elapsed=round(max(0,time.perf_counter()-self.started)*1000,3)
                self.max_hold_ms=max(self.max_hold_ms,elapsed)
                if elapsed>=100:
                    self.slow_holds+=1
                    self.events.append(dict(kind='hold',operation=operation,started_ms=self.started_ms,
                        completed_ms=int(time.time()*1000),elapsed_ms=elapsed))
                self.owner=None;self.started=self.started_ms=None
            self.inner.release()

    def __enter__(self):
        self.acquire();return self

    def __exit__(self,*args):self.release()

    def snapshot(self):
        now=time.perf_counter()
        with self.meta:
            result=dict(schema_version=1,acquisitions=self.acquisitions,slow_waits=self.slow_waits,
                slow_holds=self.slow_holds,max_wait_ms=self.max_wait_ms,max_hold_ms=self.max_hold_ms,
                events=[dict(row) for row in self.events],waiters=[
                    {**{k:v for k,v in row.items() if k!='_counter'},
                     'elapsed_ms':round(max(0,now-row['_counter'])*1000,3)} for row in list(self.waiters.values())[:32]])
            if self.stack:
                result['holder']=dict(operation=self.stack[-1],outer_operation=self.stack[0],
                    depth=len(self.stack),started_ms=self.started_ms,elapsed_ms=round(max(0,now-self.started)*1000,3))
            return result


def acquire_lock(lock,operation,blocking=True):
    if isinstance(lock,ObservedRLock):return lock.acquire(blocking,operation=operation)
    return lock.acquire(blocking=blocking)


@contextmanager
def lock_scope(lock,operation):
    if isinstance(lock,ObservedRLock):
        lock.acquire(operation=operation)
        try:yield
        finally:lock.release()
    else:
        with lock:yield
