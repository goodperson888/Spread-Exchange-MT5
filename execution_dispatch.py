"""Broker I/O only. Workers never read or mutate engine/journal state."""
import time
import math
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Event
from contextlib import nullcontext


def wall_ms(): return int(time.time()*1000)


def not_dispatched(code, error='', clock_ms=wall_ms):
    return dict(result=dict(status='done',qty=0,price=0,submitted=False,
                            error_code=code,error_kind='local_validation',error=error),
                response_received_ms=clock_ms(),received_monotonic=time.monotonic())


def dispatch_order(broker, order, started=None, ready=None, clock_ms=wall_ms):
    started=time.monotonic() if started is None else started
    # Serial callers pass the journal-ready time before copying the intent.
    # Keep request_ms compatible, but measure actual adapter dispatch separately.
    dispatched_monotonic=time.monotonic()
    dispatched=clock_ms()
    order['dispatch_ms']=dispatched
    observed={leg:book.get('observed_ms') for leg,book in order.get('quote_context',{}).items()
              if isinstance(book,dict)}
    observed={leg:value for leg,value in observed.items() if isinstance(value,(int,float))
              and not isinstance(value,bool) and math.isfinite(value) and 0<value<=dispatched}
    quote_timing={}
    if order.get('leg') in observed:
        quote_timing['dispatch_quote_age_ms']=dispatched-observed[order['leg']]
    if 'binance' in observed and 'mt5' in observed:
        quote_timing['dispatch_quote_alignment_ms']=abs(observed['binance']-observed['mt5'])
    try: result=broker.submit(order)
    except Exception as exc: result=dict(status='unknown',qty=0,price=0,error=str(exc))
    received=time.monotonic()
    return dict(result=result,dispatch_ms=dispatched,dispatch_monotonic=dispatched_monotonic,
                request_ms=round((received-started)*1000),
                response_received_ms=clock_ms(),received_monotonic=received,
                **quote_timing,
                **({'dispatch_queue_ms':round((dispatched_monotonic-ready)*1000,3)} if ready is not None else {}))


def warm_dispatch_pool():
    """One pool per serialized runtime. Warm both threads without touching a broker."""
    pool=ThreadPoolExecutor(max_workers=2,thread_name_prefix='gold-pair-dispatch')
    gate=Event()
    try:
        pool.submit(gate.wait)
        pool.submit(gate.wait)
    except Exception:
        pool.shutdown(wait=False)
        raise
    finally:
        gate.set()
    return pool


def dispatch_pair(broker, orders, ready, clock_ms=wall_ms, can_start=None, action='close',on_dispatch=None,executor=None):
    """Release both workers only after both tasks exist; yield receipts as ready.

    Adapter timeouts remain authoritative. A future timeout must never leave a
    live write running while the engine starts another write of that position.
    """
    gate=Event();abort=Event();futures={};abort_code='DISPATCH_NOT_STARTED'
    def send(order):
        gate.wait()
        if abort.is_set(): return not_dispatched(abort_code,clock_ms=clock_ms)
        if on_dispatch:on_dispatch(order)
        return dispatch_order(broker,order,ready=ready,clock_ms=clock_ms)
    try: pool=executor or ThreadPoolExecutor(max_workers=2,thread_name_prefix='gold-pair-'+action)
    except Exception as exc:
        for index in range(len(orders)): yield index,not_dispatched('DISPATCH_NOT_STARTED',str(exc),clock_ms=clock_ms)
        return
    with (nullcontext(pool) if executor is not None else pool):
        try:
            for index,order in enumerate(orders): futures[pool.submit(send,order)]=index
            if can_start is not None and not can_start():
                abort_code='STALE_EXECUTION_QUOTE';abort.set()
        except Exception:
            # Neither worker may call the broker if creation of its peer fails.
            abort.set()
        finally: gate.set()
        try:
            for future in as_completed(futures): yield futures[future],future.result()
        finally:
            # Even if accepting/journaling one receipt fails, the peer must finish
            # before control can return to reconciliation on this runtime.
            for future in futures:
                if not future.done(): future.result()
        for index in set(range(len(orders)))-set(futures.values()):
            yield index,not_dispatched(abort_code,clock_ms=clock_ms)
