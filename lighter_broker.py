"""Lighter mainnet perpetual adapter, official SDK signing only.

The engine's historical `binance` leg key means the exchange leg. Venue/account
identity lives in pair_key and the journaled pair definition, never in that key.
HTTP acceptance is pending; only matching terminal order evidence confirms fills.
"""
import asyncio
import hashlib
import json
import math
import re
import threading
import time
from time import time as wall_time
from collections import deque
from contextvars import ContextVar
from concurrent.futures import TimeoutError as FutureTimeout
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from urllib.parse import urlencode, urlsplit
from urllib.request import build_opener, ProxyHandler, Request
from trading_brokers import ApiError, BinanceBookTicker, Binance, websocket
from execution_evidence import capture_receipt, sdk_failure_evidence
from channel_evidence import failure_evidence, request_cause, stream_message_evidence, safe_stream_context
from pipeline_diagnostics import PhaseTrace

BASE='https://mainnet.zklighter.elliot.ai'
_ORDER_TIMINGS=ContextVar('lighter_order_timings',default=None)
_ORDER_PROGRESS=ContextVar('lighter_order_progress',default=None)
_ORDER_PLAN=ContextVar('lighter_order_plan',default=None)


class _SubmissionExpired(Exception):
    """The SDK has not entered send_tx; no signed payload may leave this call."""


def _check_submission_deadline():
    plan=_ORDER_PLAN.get()
    if plan is None:return
    now=time.monotonic()
    reason=('deadline' if now>=plan['deadline'] else
            'quote_expired' if now>=plan.get('quote_deadline',math.inf) else None)
    if reason:
        plan.setdefault('_progress',{}).update(stage='expired_before_send',blocked_reason=reason,
            blocked_ms=int(wall_time()*1000))
        raise _SubmissionExpired()


def _sdk_failure(plan,error,phase):
    row=request_cause(error,'runtime')
    row.update(phase=phase,exception_type=type(error).__name__ if type(error).__name__ in (
        'ApiException','BadRequestException','UnauthorizedException','ForbiddenException',
        'NotFoundException','ServiceException','UnprocessableEntityException') else row['exception_type'])
    status=getattr(error,'status',None)
    if type(status) is int and 100<=status<=599:row.update(http_status=status,error_kind='exchange')
    if isinstance(error,asyncio.CancelledError):row['exception_type']='CancelledError'
    plan['_sdk_failure']=sdk_failure_evidence(row)


class _OrderTimingMixin:
    """Time the pinned SDK's existing calls without owning nonces or payloads.

    Task-local context follows wait_for's child task. Other SDK operations,
    including concurrent reads and cancellation, cannot write into this order.
    """
    def sign_create_order(self,*args,**kwargs):
        evidence=_ORDER_TIMINGS.get()
        if evidence is None:return super().sign_create_order(*args,**kwargs)
        progress=_ORDER_PROGRESS.get()
        if progress is not None:progress['stage']='signing'
        plan=_ORDER_PLAN.get()
        # The pinned SDK reserves its nonce before invoking this method. Keep
        # only the key locally so an unsent abort can release that reservation.
        if plan is not None and type(kwargs.get('api_key_index')) is int:
            plan['_reserved_nonce_key']=kwargs['api_key_index']
        _check_submission_deadline()
        started=time.monotonic()
        try:
            result=super().sign_create_order(*args,**kwargs)
        except Exception as exc:
            if plan is not None:_sdk_failure(plan,exc,'signing')
            raise
        finally:evidence['lighter_sign_ms']=round((time.monotonic()-started)*1000,3)
        _check_submission_deadline()
        return result

    async def send_tx(self,*args,**kwargs):
        evidence=_ORDER_TIMINGS.get()
        if evidence is None:return await super().send_tx(*args,**kwargs)
        # A synchronous native signature can block asyncio's timeout callback.
        # Recheck at the actual transport boundary, not just before create_order.
        _check_submission_deadline()
        progress=_ORDER_PROGRESS.get()
        if progress is not None:progress.update(stage='sending',send_started_ms=int(wall_time()*1000))
        started=time.monotonic()
        try:return await super().send_tx(*args,**kwargs)
        except BaseException as exc:
            plan=_ORDER_PLAN.get()
            if plan is not None:_sdk_failure(plan,exc,'sending')
            raise
        finally:
            evidence['lighter_send_tx_ms']=round((time.monotonic()-started)*1000,3)
            if progress is not None:progress['send_completed_ms']=int(wall_time()*1000)


class RequestBudget:
    """Process-wide rolling budget; fail fast rather than delay a trade.

    Reserve headroom for SDK nonce recovery and writes. Fresh verification
    never uses a cached account/position response to evade the limit.
    """
    def __init__(self,clock=time.monotonic):
        self.clock=clock;self.lock=threading.Lock();self.calls=deque();self.blocked_until=0

    BACKGROUND_LIMIT=30
    READ_LIMIT=46
    PRIORITY_LIMIT=56

    def take(self,priority=False,background=False):
        with self.lock:
            now=self.clock()
            while self.calls and self.calls[0]<=now-60:self.calls.popleft()
            limit=self.BACKGROUND_LIMIT if background else self.PRIORITY_LIMIT if priority else self.READ_LIMIT
            if now<self.blocked_until or len(self.calls)>=limit:
                raise ApiError('LIGHTER_RATE_LIMIT','Lighter 本机查询额度暂不足（请求次数限制），请等待自动重试；本次未发送请求')
            self.calls.append(now)

    def backoff(self):
        with self.lock:self.blocked_until=max(self.blocked_until,self.clock()+60)

    def status(self):
        """Cached local accounting only; no requests and no budget consumption."""
        with self.lock:
            now=self.clock()
            active=[at for at in self.calls if at>now-60]
            # More than 46 slots can be occupied by reserved trade requests.
            def retry(limit):
                ready_at=active[len(active)-limit]+60 if len(active)>=limit else now
                return round(max(0,ready_at-now,self.blocked_until-now)*1000)
            return dict(window_ms=60000,used=len(active),read_limit=self.READ_LIMIT,priority_limit=self.PRIORITY_LIMIT,
                        background_limit=self.BACKGROUND_LIMIT,background_retry_ms=retry(self.BACKGROUND_LIMIT),
                        read_retry_ms=retry(self.READ_LIMIT),
                        backoff_ms=round(max(0,self.blocked_until-now)*1000))


REQUEST_BUDGET=RequestBudget()


def decimal(value):
    n=Decimal(str(value))
    if not n.is_finite(): raise ValueError('Lighter 数值无效')
    return n


def as_dict(value): return value.to_dict() if hasattr(value,'to_dict') else value


def client_index(account,order_id):
    if not order_id: raise ValueError('Lighter 下单意图缺少持久化订单 ID')
    return int.from_bytes(hashlib.sha256(f'{account}:{order_id}'.encode()).digest()[:6],'big')


def order_plan(order,spec):
    qty=decimal(order['requested']);tick=decimal(spec['filters']['PRICE_FILTER']['tickSize'])
    scale=10**spec['size_decimals'];price_scale=10**spec['price_decimals']
    short=order.get('position_side','SHORT')=='SHORT'
    ask=short==(order['action']=='open')
    price=(decimal(order['limit'])/tick).to_integral_value(rounding=ROUND_CEILING if ask else ROUND_FLOOR)*tick
    f=spec['filters']['LOT_SIZE']
    if (qty<=0 or qty*scale!=(qty*scale).to_integral_value() or qty<decimal(f['minQty']) or
            qty>decimal(f['maxQty']) or price<=0): raise ValueError('Lighter 订单数量或保护价不符合规格')
    if qty*price<decimal(spec['filters']['MIN_NOTIONAL']['notional']):
        raise ValueError('Lighter 订单金额低于最小名义金额')
    plan=dict(market_index=spec['market_id'],base_amount=int(qty*scale),price=int(price*price_scale),
                qty=qty,limit=price,is_ask=ask,reduce_only=order['action']=='close',
                deadline=order.get('_submit_deadline_monotonic',time.monotonic()+1.5))
    if order['action']=='open':
        observed=[side.get('observed_ms',side.get('time_ms')) for side in order.get('quote_context',{}).values() if isinstance(side,dict)]
        observed=[at for at in observed if type(at) in (int,float) and math.isfinite(at)]
        age=order.get('max_depth_age_ms',3000)
        if observed and type(age) in (int,float) and math.isfinite(age):
            remaining=age-max(0,wall_time()*1000-min(observed))
            plan['quote_deadline']=time.monotonic()+max(0,remaining)/1000
    return plan


def terminal_receipt(row,plan,account,index):
    """Reject mismatched, partial-schema, overfilled or price-violating receipts."""
    unknown=dict(status='unknown',qty=0,price=0,error='Lighter 成交回报待完整核验',error_code='INVALID_RESPONSE')
    unknown['receipt']=capture_receipt('lighter',row)
    if not isinstance(row,dict): return unknown
    try:
        for key,value in [('owner_account_index',account),('market_index',plan['market_index']),('client_order_index',index)]:
            if type(row.get(key)) is not int or row[key]!=value: return unknown
        if (type(row.get('is_ask')) is not bool or row['is_ask']!=plan['is_ask'] or
            type(row.get('reduce_only')) is not bool or row['reduce_only']!=plan['reduce_only'] or
            decimal(row['initial_base_amount'])!=plan['qty']): return unknown
        if type(row.get('order_index')) is not int or row['order_index']<=0 or not row.get('order_id'): return unknown
        status=row['status'];qty=decimal(row['filled_base_amount']);quote=decimal(row['filled_quote_amount'])
        if not isinstance(status,str) or qty<0 or qty>plan['qty'] or quote<0 or (qty==0)!=(quote==0): return unknown
        final=status=='filled' or status.startswith('canceled')
        if status=='filled' and qty!=plan['qty']: return unknown
        price=quote/qty if qty else Decimal(0)
        if qty and ((plan['is_ask'] and price<plan['limit']) or (not plan['is_ask'] and price>plan['limit'])): return unknown
        return dict(status='done' if final else 'pending',qty=float(qty),price=float(price),
                    ticket=str(row['order_index']),raw_status=status,
                    receipt=capture_receipt('lighter',row))
    except (ValueError,TypeError,KeyError,ArithmeticError): return unknown


class SDKSession:
    """One loop and mutation lock per account; reads do not wait for mutations."""
    def __init__(self,account,key_index,private_key,proxy,budget=None):
        self.account,self.key_index=account,key_index
        self.budget=budget or REQUEST_BUDGET
        self.loop=asyncio.new_event_loop();self.pending=set();self.closed=False
        self.order_progress={}
        self.thread=threading.Thread(target=self.loop.run_forever,name='lighter-sdk',daemon=True);self.thread.start()
        async def create():
            import lighter
            class TimedSigner(_OrderTimingMixin,lighter.SignerClient):pass
            self.sdk=TimedSigner(url=BASE,account_index=account,api_private_keys={key_index:private_key})
            self.write_lock=asyncio.Lock();self.sends=set()
            if proxy:self.sdk.api_client.rest_client.proxy=proxy
            # Fetch the initial nonce during connection, rather than add a
            # network read to the first signal's unhedged execution window.
            await self.warmup()
            from lighter_order_stream import LighterOrderStream
            self.stream=LighterOrderStream(BASE.replace('https:','wss:')+'/stream',account,self.auth,
                lambda row,plan,owner,index: terminal_receipt(row,plan,owner,index)['status']=='done',proxy_url=proxy or None)
            from execution_diagnostics import register_order_transport
            register_order_transport(self.stream)
            self.stream.start()
        try:self.call(create(),timeout=15)
        except Exception:
            self.close();raise ValueError('Lighter 官方签名库初始化失败，请检查安装、账户索引及 API 私钥') from None

    def call(self,coro,timeout=12,mutation=False):
        future=asyncio.run_coroutine_threadsafe(coro,self.loop)
        self.pending.add(future);future.add_done_callback(self.pending.discard)
        try:return future.result(timeout)
        except Exception as exc:
            # A timed-out send may already be accepted. Leave it owned and
            # serialized until its bounded SDK request finishes; never resend.
            if not mutation:future.cancel()
            if not mutation and getattr(exc,'code',None) in ('LIGHTER_RATE_LIMIT','SDK_SCHEMA','HISTORY_HTTP_ERROR'): raise
            timed_out=isinstance(exc,(TimeoutError,asyncio.TimeoutError,FutureTimeout))
            raise ApiError('TIMEOUT' if timed_out else 'LIGHTER_REQUEST','Lighter 请求未确认，请等待账户及订单核对',
                uncertain=mutation,kind='timeout' if timed_out else None) from None

    def progress(self,market,index):
        """Copy only local stages/timings, including a send that outlived its caller."""
        plan=getattr(self,'order_progress',{}).get((market,index))
        if plan is None:return {}
        result=dict(dispatch_progress=dict(plan.get('_progress',{})),timings=dict(plan.get('_evidence',{})))
        failure=sdk_failure_evidence(plan.get('_sdk_failure'))
        if failure:result['sdk_failure']=failure
        return result

    def unsent(self,market,index):
        """Only a completed local abort proves no transaction was submitted."""
        plan=getattr(self,'order_progress',{}).get((market,index),{})
        result=plan.get('_unsent_result')
        return dict(result) if result is not None else None

    @staticmethod
    def _not_sent(plan,code='DISPATCH_NOT_STARTED',**extra):
        result=dict(status='done',qty=0,price=0,accepted=False,submitted=False,error_code=code,
            error_kind='local_validation',error='Lighter 本机拦截，订单未发送',**extra)
        plan['_unsent_result']=result
        return dict(result)

    def auth(self):
        token,error=self.sdk.create_auth_token_with_expiry(api_key_index=self.key_index)
        if error or not token:raise ValueError('Lighter 账户查询签名失败')
        return token

    async def warmup(self):
        async with self.write_lock:
            self.budget.take()
            await asyncio.wait_for(self.sdk.nonce_manager.async_hard_refresh_nonce(self.key_index),5)

    async def pages(self,method,params,field,max_pages=20,priority=False,background=False,first_page_only=False):
        rows=[];cursor=None
        for _ in range(max_pages):
            args=dict(params,authorization=self.auth(),account_index=self.account,_request_timeout=5)
            if cursor:args['cursor']=cursor
            api=self.sdk.order_api
            if method=='position_funding':
                import lighter
                api=lighter.AccountApi(self.sdk.api_client)
            self.budget.take(priority,background=background)
            try:response=as_dict(await getattr(api,method)(**args))
            except Exception as exc:
                if getattr(exc,'status',None)==429:
                    self.budget.backoff()
                    if method=='trades': raise ApiError('LIGHTER_RATE_LIMIT','Lighter 历史查询限流') from None
                if method=='trades' and type(exc).__name__=='ValidationError':
                    raise ApiError('SDK_SCHEMA','Lighter 历史成交字段与 SDK 不匹配') from None
                if method=='trades' and getattr(exc,'status',None):
                    raise ApiError('HISTORY_HTTP_ERROR','Lighter 历史查询请求失败') from None
                raise
            if response.get('code')!=200 or not isinstance(response.get(field),list):
                raise ValueError('Lighter 账户历史返回不完整')
            rows.extend(response[field]);cursor=response.get('next_cursor')
            if first_page_only or not cursor:return rows
        raise ValueError('Lighter 历史超过单次核验范围，请缩小查询范围')

    async def active(self,market,priority=False,background=False):
        self.budget.take(priority,background=background)
        try:r=as_dict(await self.sdk.order_api.account_active_orders(authorization=self.auth(),
            account_index=self.account,market_id=market,_request_timeout=5))
        except Exception as exc:
            if getattr(exc,'status',None)==429:self.budget.backoff()
            raise
        if r.get('code')!=200 or not isinstance(r.get('orders'),list):raise ValueError('Lighter 活动订单未确认')
        return r['orders']

    async def find(self,market,index,evidence=None,wait_empty=False,background=False):
        evidence={} if evidence is None else evidence
        cached=self.stream.order(market,index)
        if cached is not None:
            evidence['confirmation_source']='private_cache'
            return cached
        rest=asyncio.create_task(self.find_rest(market,index,background=background))
        pushed=asyncio.create_task(self.stream.wait_order(market,index))
        try:
            done,_=await asyncio.wait((rest,pushed),return_when=asyncio.FIRST_COMPLETED)
            if pushed in done and pushed.result() is not None:
                evidence['confirmation_source']='private_push'
                return pushed.result()
            try:row=await rest
            except Exception:
                # The caller already bounds the initial confirmation window.
                # A failed history read must not discard a concurrent fill.
                if wait_empty:
                    update=await pushed
                    if update is not None:
                        evidence['confirmation_source']='private_push'
                        return update
                raise
            # A temporarily empty REST history is not a final rejection.
            # Keep the private waiter alive within the caller's existing timeout.
            if wait_empty and (row is None or row.get('status')=='open'):
                update=await pushed
                if update is not None:
                    evidence['confirmation_source']='private_push'
                    return update
            evidence['confirmation_source']='rest'
            return row
        finally:
            for task in (rest,pushed):
                if not task.done():task.cancel()
            await asyncio.gather(rest,pushed,return_exceptions=True)

    async def find_rest(self,market,index,background=False):
        rows=await self.pages('account_inactive_orders',dict(market_id=market,limit=100),'orders',10,priority=True,background=background)
        match=[r for r in rows if r.get('client_order_index')==index]
        if not match:match=[r for r in await self.active(market,priority=True,background=background) if r.get('client_order_index')==index]
        if len(match)>1:raise ValueError('Lighter 订单身份不唯一')
        return match[0] if match else None

    async def send(self,plan,index):
        if not hasattr(self,'order_progress'):self.order_progress={}
        plan['_progress']=dict(stage='queued',started_ms=int(wall_time()*1000))
        self.order_progress[(plan['market_index'],index)]=plan
        if len(self.order_progress)>128:self.order_progress.pop(next(iter(self.order_progress)))
        self.stream.arm(plan,index)
        task=asyncio.create_task(self.send_locked(plan,index))
        self.sends.add(task)
        def finished(t):
            self.sends.discard(t)
            if not t.cancelled():t.exception()
        task.add_done_callback(finished)
        pushed=asyncio.create_task(self.stream.wait_order(plan['market_index'],index))
        try:
            done,_=await asyncio.wait((task,pushed),return_when=asyncio.FIRST_COMPLETED)
            if pushed in done and pushed.result() is not None:
                plan.setdefault('_evidence',{})['confirmation_source']='private_push'
                return dict(accepted=True,terminal=pushed.result())
            return await asyncio.shield(task)
        finally:
            if not pushed.done():pushed.cancel()
            await asyncio.gather(pushed,return_exceptions=True)

    async def send_locked(self,plan,index):
        queued=time.monotonic()
        progress=plan.setdefault('_progress',{})
        async with self.write_lock:
            plan.setdefault('_evidence',{})['lighter_signer_queue_ms']=round((time.monotonic()-queued)*1000,3)
            if time.monotonic()>=plan['deadline']:
                progress.update(stage='expired_before_send',blocked_reason='deadline',blocked_ms=int(wall_time()*1000))
                return self._not_sent(plan)
            if getattr(self,'_nonce_invalid',False):
                progress.update(stage='expired_before_send',blocked_reason='nonce_recovery')
                return self._not_sent(plan)
            try:self.budget.take(priority=True)
            except ApiError:
                progress['stage']='rate_limited';return self._not_sent(plan,rate_limited=True)
            started=time.monotonic()
            progress.update(stage='sdk',sdk_started_ms=int(wall_time()*1000))
            timing_token=_ORDER_TIMINGS.set(plan['_evidence'])
            progress_token=_ORDER_PROGRESS.set(progress)
            plan_token=_ORDER_PLAN.set(plan)
            try:
                _,response,error=await asyncio.wait_for(self.sdk.create_order(market_index=plan['market_index'],
                    client_order_index=index,base_amount=plan['base_amount'],price=plan['price'],is_ask=plan['is_ask'],
                    order_type=self.sdk.ORDER_TYPE_LIMIT,time_in_force=self.sdk.ORDER_TIME_IN_FORCE_IMMEDIATE_OR_CANCEL,
                    reduce_only=plan['reduce_only'],order_expiry=self.sdk.DEFAULT_IOC_EXPIRY),15)
            except _SubmissionExpired:
                plan['_sdk_failure']=dict(phase='before_send',error_code='TIMEOUT',
                    error_kind='local_validation',exception_type='TimeoutError')
                # The SDK decorator does not catch our local abort. Release its
                # reserved nonce with the official manager while still holding
                # the account write lock; never adjust nonce counters ourselves.
                key=plan.get('_reserved_nonce_key')
                if type(key) is int:
                    try:self.sdk.nonce_manager.acknowledge_failure(key)
                    except Exception as exc:
                        self._nonce_invalid=True
                        _sdk_failure(plan,exc,'nonce_recovery')
                return self._not_sent(plan,'STALE_EXECUTION_QUOTE' if progress.get('blocked_reason')=='quote_expired' else 'DISPATCH_NOT_STARTED')
            except BaseException as exc:
                if '_sdk_failure' not in plan:
                    _sdk_failure(plan,exc,'nonce' if progress.get('stage')=='sdk' else 'sdk')
                progress['stage']='sdk_failed'
                raise
            finally:
                _ORDER_TIMINGS.reset(timing_token)
                _ORDER_PROGRESS.reset(progress_token)
                _ORDER_PLAN.reset(plan_token)
                plan['_evidence']['lighter_sdk_send_ms']=round((time.monotonic()-started)*1000,3)
                progress['sdk_completed_ms']=int(wall_time()*1000)
            # Error strings and signed payloads never leave this session.
            accepted=bool(not error and response and as_dict(response).get('code')==200)
            if not accepted and '_sdk_failure' not in plan:
                plan['_sdk_failure']=sdk_failure_evidence(dict(phase='response',error_code='UNKNOWN',
                    error_kind='exchange',error_present=bool(error),
                    response_code=as_dict(response).get('code') if response is not None else None))
            progress['stage']='awaiting_fill' if accepted else 'not_accepted'
            return dict(accepted=accepted,submitted=True)

    async def cancel(self,market,index):
        async with self.write_lock:
            self.budget.take(priority=True)
            _,response,error=await asyncio.wait_for(self.sdk.cancel_order(market_index=market,
                order_index=index),15)
            if error or not response or as_dict(response).get('code')!=200:raise ValueError('Lighter 撤单未确认')

    def close(self):
        if self.closed:return
        self.closed=True
        if hasattr(self,'sdk'):
            async def finish():
                if hasattr(self,'sends') and self.sends:
                    await asyncio.wait(tuple(self.sends),timeout=15)
                if hasattr(self,'stream'):await self.stream.close()
                remaining=[t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
                for task in remaining:task.cancel()
                if remaining:await asyncio.gather(*remaining,return_exceptions=True)
                await self.sdk.close()
            try:self.call(finish(),timeout=18)
            except Exception:pass
        self.loop.call_soon_threadsafe(self.loop.stop);self.thread.join(timeout=3)
        if not self.thread.is_alive():self.loop.close()


class Lighter:
    name='Lighter';currency='USDC';position_mode='one_way'
    quote_rest_interval=5.;external_poll_interval=10.;entry_refresh=10.;entry_ttl=20.
    def __init__(self,settings):
        self.settings=dict(settings);self.proxy_url=settings.get('proxy_url','')
        self.account=settings.get('account_index');self.key_index=settings.get('api_key_index',3)
        self.key=f'lighter:{self.account}:{self.key_index}' # No credential in identity or journal.
        self.offset=0;self._clock_anchor=None;self.sync_rtt_ms=None
        self.session=None;self.specs={};self.session_lock=threading.Lock();self.closed=False
        self.budget=REQUEST_BUDGET
        self.opener=build_opener(ProxyHandler({'http':self.proxy_url,'https':self.proxy_url})) if self.proxy_url else build_opener()

    def public(self,path,params=None,base=BASE):
        is_lighter=base==BASE
        if is_lighter:self.budget.take()
        if is_lighter:
            stage={'/api/v1/orderBooks':'合约规格','/api/v1/orderBookOrders':'盘口',
                   '/api/v1/candles':'历史行情','/api/v1/account':'账户'}.get(path,'公开')
            source='Lighter '+stage;error_code='LIGHTER_PUBLIC'
        elif base=='https://api.kraken.com':
            source='Kraken USDC/USD 汇率';error_code='FX_PUBLIC'
        else:
            source='公开辅助';error_code='PUBLIC_AUXILIARY'
        data=None
        try:
            with self.opener.open(Request(base+path+('?' +urlencode(params,doseq=True) if params else ''),
                                          headers={'Accept':'application/json','User-Agent':'GoldPairLocal/1.0'}),timeout=5) as response:
                data=json.load(response)
            if not isinstance(data,dict) or data.get('code',200)!=200:raise ValueError('接口返回错误格式或状态')
            return data
        except Exception as exc:
            status=getattr(exc,'code',None)
            if is_lighter and status==429:self.budget.backoff()
            try:
                body=json.loads(exc.read(4096)) if hasattr(exc,'read') else data
            except Exception:body={}
            if is_lighter and isinstance(body,dict) and body.get('code')==20558:
                raise ApiError('LIGHTER_REGION','Lighter 返回地区限制（20558），请核对平台服务范围与账户资格',http_status=status) from None
            reason=(f'HTTP {status}' if isinstance(status,int) else
                    '响应格式无效' if isinstance(exc,(ValueError,TypeError)) else '网络连接失败')
            error=ApiError(error_code,f'{source}接口读取失败（{reason}）',http_status=status)
            error.request_failure=request_cause(exc)
            raise error from None

    def sync(self):
        # The SDK signs account nonces rather than Binance recvWindow timestamps.
        self.sync_rtt_ms=None

    def spec(self,symbol):
        if symbol in self.specs:return self.specs[symbol]
        rows=self.public('/api/v1/orderBooks').get('order_books',[])
        rows=[r for r in rows if r.get('symbol')==symbol and r.get('market_type')=='perp']
        if len(rows)!=1:raise ValueError('Lighter 未找到该永续合约，请填写平台原名，如 XAU、PAXG')
        r=rows[0]
        if r.get('status')!='active' or symbol not in ('XAU','PAXG') or decimal(r.get('multiplier',0))!=1:
            raise ValueError('Lighter 只支持已核验单位的 XAU / PAXG 黄金永续合约')
        sd=int(r['supported_size_decimals']);pd=int(r['supported_price_decimals'])
        step=format(Decimal(10)**-sd,'f');tick=format(Decimal(10)**-pd,'f')
        f=dict(minQty=r['min_base_amount'],maxQty=str((2**63-1)//(10**sd)),stepSize=step)
        s=dict(symbol=symbol,status='TRADING',baseAsset=symbol,quoteAsset='USDC',market_id=int(r['market_id']),
               size_decimals=sd,price_decimals=pd,filters=dict(LOT_SIZE=f,MARKET_LOT_SIZE=f,
               PRICE_FILTER=dict(tickSize=tick),MIN_NOTIONAL=dict(notional=r['min_quote_amount'])))
        self.specs[symbol]=s;return s

    def depth(self,symbol,limit=100):
        data=self.public('/api/v1/orderBookOrders',dict(market_id=self.spec(symbol)['market_id'],limit=min(100,limit)))
        result={}
        for side in ('bids','asks'):
            levels={}
            if not isinstance(data.get(side),list):raise ValueError('Lighter 盘口缺少买卖侧')
            for r in data[side]:
                price=decimal(r['price']);qty=decimal(r['remaining_base_amount'])
                if price<=0 or qty<0:raise ValueError('Lighter 盘口字段无效')
                if qty:levels[price]=levels.get(price,Decimal(0))+qty
            result[side]=[[float(p),float(levels[p])] for p in sorted(levels,reverse=side=='bids')]
        result['time_ms']=int(time.time()*1000);return result

    def quote(self,symbol):
        book=self.depth(symbol)
        if not book['bids'] or not book['asks']:raise ValueError('Lighter 盘口为空')
        b,a=book['bids'][0],book['asks'][0]
        if b[0]>a[0]:raise ValueError('Lighter 盘口交叉')
        # Replace the whole validated snapshot. Do not mix REST levels into
        # the incremental WS book or advance its sequence/receipt clock.
        self.rest_quote_book=(symbol,dict(received_ms=book['time_ms'],source='rest',
            bids=tuple(map(tuple,book['bids'])),asks=tuple(map(tuple,book['asks']))))
        return dict(bid=b[0],ask=a[0],bid_qty=b[1],ask_qty=a[1],time_ms=book['time_ms'],
                    received_ms=book['time_ms'],time_basis='receipt_only')

    def chart_bars(self,symbol,period,start,end,check):
        from chart_periods import PERIODS, RESOLUTIONS, MAX_PAGES, PAGE_SIZE
        interval=PERIODS[period]
        cursor=start;rows=[]
        for _ in range(MAX_PAGES):
            check()
            if cursor>=end:break
            stop=min(end,cursor+PAGE_SIZE*interval)
            page=self.public('/api/v1/candles',dict(market_id=self.spec(symbol)['market_id'],
                resolution=RESOLUTIONS[period],start_timestamp=cursor,
                end_timestamp=stop-1,count_back=(stop-cursor)//interval,set_timestamp_to_end='false'))
            data=page.get('c')
            if not isinstance(data,list) or len(data)>PAGE_SIZE:raise ValueError('Lighter 历史 K 线不完整')
            batch=[dict(t=int(r['t']),close=float(r['c'])) for r in data]
            if any(not cursor<=r['t']<stop for r in batch):raise ValueError('Lighter 历史 K 线超出请求区间')
            rows.extend(batch);cursor=stop
        if cursor<end:raise ValueError('Lighter 历史范围超过单次上限')
        return rows

    def usdt_usd(self):
        # Legacy engine field name; value explicitly means USDC/USD for Lighter.
        # Coinbase Exchange no longer has the USDC-USD product. Use a real
        # USD order book rather than a nominal 1:1 conversion or USDC/USDT.
        r=self.public('/0/public/Ticker',dict(pair='USDCUSD'),base='https://api.kraken.com')
        try:
            if r.get('error')!=[]:raise ValueError('汇率接口返回错误')
            row=r['result']['USDCUSD']
            if not isinstance(row,dict) or any(not isinstance(row.get(k),list) or not row[k] for k in ('a','b')):
                raise ValueError('汇率盘口字段异常')
            bid=decimal(row['b'][0]);ask=decimal(row['a'][0])
            if not Decimal('.9')<bid<=ask<Decimal('1.1'):raise ValueError('汇率盘口异常')
            value=float((bid+ask)/2)
        except (KeyError,IndexError,TypeError,ValueError,ArithmeticError):
            raise ValueError('Kraken USDC/USD 汇率盘口缺失或异常，请核对汇率设置') from None
        return dict(value=value,time_ms=int(time.time()*1000),source='Kraken USDC/USD bid/ask midpoint',
                    currency='USDC',time_basis='receipt_only')

    def sdk(self):
        with self.session_lock:
            if self.closed:raise ValueError('Lighter 连接已关闭')
            if self.session is None:
                key=str(self.settings.get('api_private_key','')).strip()
                if self.account is None or not re.fullmatch(r'(?:0x)?[0-9a-fA-F]{80}',key):
                    raise ValueError('请配置 Lighter 账户索引、API Key 索引及 80 位十六进制 API 私钥（不是钱包私钥）')
                self.session=SDKSession(int(self.account),int(self.key_index),key,self.proxy_url,self.budget)
            return self.session

    def account_info(self):
        if self.account is None:raise ValueError('请填写 Lighter 账户索引')
        rows=self.public('/api/v1/account',dict(by='index',value=self.account,active_only='false')).get('accounts',[])
        if len(rows)!=1 or rows[0].get('account_index')!=self.account:raise ValueError('Lighter 账户索引不匹配')
        return rows[0]

    def api_permissions(self):
        session=self.sdk();session.call(session.active(None))
        return dict(source='Lighter authenticated read',note='只读签名验证，不保证实际下单资格')

    def preflight(self,api_permissions=None,sync_clock=True):
        if sync_clock:self.sync()
        session=self.sdk();session.call(session.active(None))
        account=self.account_info()
        return dict(position_mode='one_way',position_mode_label='单向净持仓',available_balance=float(account['available_balance']),
                    available=float(account['available_balance']),wallet=float(account['collateral']),
                    asset_mode_label='USDC 保证金',can_trade=True,source='Lighter authenticated read')

    def refresh_position_mode(self):return 'one_way'

    def commission_rate(self,symbol):
        session=self.sdk()
        async def read():
            import lighter
            self.budget.take()
            return as_dict(await lighter.AccountApi(session.sdk.api_client).account_limits(
                account_index=self.account,authorization=session.auth(),_request_timeout=5))
        data=session.call(read())
        if data.get('code')!=200:raise ValueError('Lighter 账户费率未确认')
        tick=data.get('current_taker_fee_tick')
        if tick is None or decimal(tick)!=0:
            raise ValueError('Lighter 非零费率的计量单位尚未核验，请关闭自动费率并填写账户实际吃单费率')
        return dict(taker=0.,maker=None,source='Lighter account limits (zero fee verified)')

    def positions(self,symbol):
        return self._positions(symbol,self.account_info())

    def recovery_flat_snapshot(self,symbol):
        """Authenticated current exposure proof, never a historical zero-fill proof."""
        session=self.sdk()
        async def idle():return not any(not task.done() for task in session.sends)
        if not session.call(idle()):raise ValueError('Lighter 原发送任务仍在处理')
        account=self.account_info()
        rows=account.get('positions')
        if (not isinstance(rows,list) or any(not isinstance(row,dict)
                or type(row.get('market_id')) is not int for row in rows)):
            raise ValueError('Lighter 持仓市场字段不完整')
        positions=self._positions(symbol,account)
        orders=session.call(session.active(None))
        if not isinstance(orders,list):raise ValueError('Lighter 挂单字段不完整')
        return dict(account_index=account['account_index'],flat=all(x['positionAmt']==0 for x in positions),
                    no_open_orders=not orders,no_inflight_sends=session.call(idle()))

    def _positions(self,symbol,account,spec=None):
        rows=account.get('positions')
        if not isinstance(rows,list):raise ValueError('Lighter 持仓字段缺失')
        result=[];market=(spec if spec is not None else self.spec(symbol))['market_id']
        for r in rows:
            if r.get('market_id')!=market:continue
            qty=decimal(r['position']);sign=r['sign']
            if qty<0 or sign not in (-1,0,1) or (qty and sign==0):raise ValueError('Lighter 持仓方向未确认')
            value=decimal(r['position_value']);mark=abs(value/qty) if qty else Decimal(0)
            result.append(dict(symbol=symbol,positionAmt=float(qty*sign),positionSide='BOTH',
                entryPrice=float(r['avg_entry_price']),markPrice=float(mark),liquidationPrice=float(r['liquidation_price']),
                unRealizedProfit=float(r['unrealized_pnl'])))
        return result

    def risk_sample(self,symbol):
        a=self.account_info()
        return dict(account=self.risk_account(a),positions=self._positions(symbol,a))

    @staticmethod
    def risk_account(a):
        # Compare cross-account equity to cross maintenance. Deposited
        # collateral excludes the valuation context and is not a substitute.
        return dict(totalMarginBalance=float(a['cross_asset_value']) if a.get('cross_asset_value') is not None else None,
            totalMaintMargin=float(a['cross_maintenance_margin_requirement']) if a.get('cross_maintenance_margin_requirement') is not None else None,
            availableBalance=float(a['available_balance']))

    def entry_check(self,order,spec):
        # One fresh account read for the combined check, never a shared cache.
        a=self.account_info();s=self.sdk();s.call(s.active(spec['market_id']))
        self.test_order(order,spec,account=a)
        return dict(position_mode='one_way')

    def open_orders(self,symbol):
        s=self.sdk();rows=s.call(s.active(self.spec(symbol)['market_id']))
        return [dict(orderId=str(r['order_index']),side='SELL' if r['is_ask'] else 'BUY',type=r['type'],
                     origQty=r['initial_base_amount'],executedQty=r['filled_base_amount'],price=r['price'],status=r['status']) for r in rows]

    def request(self,path,params=None,**kwargs):
        # Narrow compatibility for the independent risk observer, never routes writes.
        if path=='/fapi/v3/positionRisk':return self.positions(params['symbol'])
        if path=='/fapi/v3/account':
            return self.risk_account(self.account_info())
        raise ValueError('Lighter 不支持该兼容查询')

    def test_order(self,order,spec,account=None):
        plan=order_plan(order,spec);a=self.account_info() if account is None else account
        positions=self._positions(order['symbol'],a,spec)
        short=order.get('position_side','SHORT')=='SHORT'
        if any((p['positionAmt']>0 if short else p['positionAmt']<0) for p in positions):
            raise ValueError('Lighter 已有相反方向持仓，请先人工核对')
        settings=[p for p in a.get('positions',[]) if p.get('market_id')==spec['market_id']]
        if len(settings)>1:raise ValueError('Lighter 市场保证金设置重复')
        if not settings:raise ValueError('Lighter 账户实际保证金设置未返回，请先在平台核对该市场杠杆')
        imf=decimal(settings[0]['initial_margin_fraction'])/100
        if not 0<imf<=1:raise ValueError('Lighter 最低保证金比例无效')
        if decimal(a['available_balance'])<plan['qty']*plan['limit']*imf:
            raise ValueError('Lighter 可用保证金不足以覆盖交易所最低要求')
        return dict(read_only=True,note='账户与本地规格校验；Lighter 无测试订单接口，未验证真实下单资格')

    def submit(self,order,spec):
        try:plan=order_plan(order,spec);index=client_index(self.account,order['id'])
        except Exception as exc:return dict(status='done',qty=0,price=0,submitted=False,error=str(exc))
        evidence=plan['_evidence']={}
        def measured(result):
            result['timings']={key:value for key,value in evidence.copy().items() if key.endswith('_ms')}
            result['dispatch_progress']=dict(plan.get('_progress',{}))
            failure=sdk_failure_evidence(plan.get('_sdk_failure'))
            if failure:result['sdk_failure']=failure
            if 'confirmation_source' in evidence:result['confirmation_source']=evidence['confirmation_source']
            return result
        if order.get('depth_guard'):
            try:
                provider=getattr(self,'depth_provider',None)
                book=provider() if provider else self.depth(order['symbol'])
                if provider and (not book or not 0<=int(time.time()*1000)-book['received_ms']<=order.get('max_depth_age_ms',3000)):
                    if order.get('liquidity'):
                        return dict(status='done',qty=0,price=0,submitted=False,error_code='DEPTH_CHECK_FAILED',error='Lighter 盘口缓存已过期，未发送订单')
                    # Manual/protective reductions and legacy/disabled guards
                    # retain their original REST fallback when WS is absent.
                    book=self.depth(order['symbol'])
                available=Binance.executable_depth(order,
                    dict(side='SELL' if plan['is_ask'] else 'BUY',price=str(plan['limit'])),book)
                if available+1e-12<float(plan['qty']):
                    return dict(status='done',qty=0,price=0,submitted=False,error_code='DEPTH_INSUFFICIENT',error='Lighter 保护价内盘口数量不足')
            except Exception:return dict(status='done',qty=0,price=0,submitted=False,error_code='DEPTH_CHECK_FAILED',error='Lighter 盘口深度读取失败，未发送订单')
        try:
            session=self.sdk();remaining=plan['deadline']-time.monotonic()
            if remaining<=0:return dict(status='done',qty=0,price=0,submitted=False,error='Lighter 派发前报价或开仓时限已过期')
            started=time.monotonic()
            try:accepted=session.call(session.send(plan,index),timeout=min(18,max(.05,remaining)),mutation=True)
            finally:evidence['lighter_send_wait_ms']=round((time.monotonic()-started)*1000,3)
            if isinstance(accepted,dict):
                if accepted.get('submitted') is False:
                    error=('Lighter 请求额度暂不足，未发送订单' if accepted.get('rate_limited') else
                        'Lighter 签名序号恢复失败，未发送订单；请重新连接后核对' if plan.get('_progress',{}).get('blocked_reason')=='nonce_recovery' else
                        'Lighter 等待签名或发送通道期间报价或开仓时限已过期，未发送订单')
                    return measured(dict(status='done',qty=0,price=0,submitted=False,
                        error_code=accepted.get('error_code','DISPATCH_NOT_STARTED'),error=error))
                if accepted.get('terminal') is not None:
                    return measured(terminal_receipt(accepted['terminal'],plan,self.account,index))
                accepted=accepted.get('accepted',False)
            # Give the matching private push / REST history the remainder of
            # the original entry window; acceptance alone cannot hedge MT5.
            if accepted and getattr(self,'on_accepted',None):
                try:self.on_accepted(order)
                except Exception:pass
            if accepted and plan['deadline']>time.monotonic():
                try:
                    started=time.monotonic()
                    try:row=session.call(session.find(plan['market_index'],index,evidence,wait_empty=True),timeout=min(1.,max(.05,plan['deadline']-time.monotonic())))
                    finally:evidence['lighter_confirmation_wait_ms']=round((time.monotonic()-started)*1000,3)
                    receipt=terminal_receipt(row,plan,self.account,index)
                    if receipt['status']=='done':return measured(receipt)
                except Exception:pass
            # Acceptance alone MUST NOT release the MT5 hedge as a full fill.
            return measured(dict(status='pending' if accepted else 'unknown',qty=0,price=0,
                        raw_status='accepted' if accepted else 'unconfirmed'))
        except Exception as exc:
            return measured(dict(status='unknown',qty=0,price=0,error_code='TIMEOUT' if getattr(exc,'kind',None)=='timeout' else 'NETWORK' if getattr(exc,'kind',None)=='network' else 'UNCONFIRMED',
                error_kind=getattr(exc,'kind',None) or 'unknown',error='Lighter 下单回执未确认，等待按原订单 ID 核对'))

    def cached_terminal(self,order,spec):
        # Never initialize a session or make an API request on this path.
        session=self.session
        if not isinstance(session,SDKSession):return None
        index=client_index(self.account,order['id'])
        row=session.stream.order(spec['market_id'],index)
        if row is None:return None
        receipt=terminal_receipt(row,order_plan(order,spec),self.account,index)
        if receipt['status']=='done':return dict(receipt,confirmation_source='private_cache')

    def query(self,order):
        session=None;plan=None;index=None;evidence={};started=time.monotonic()
        def measured(receipt):
            progress=session.progress(plan['market_index'],index) if isinstance(session,SDKSession) and plan is not None else {}
            receipt['timings']={**{k:v for k,v in progress.get('timings',{}).items() if k.endswith('_ms')},
                'lighter_confirmation_wait_ms':round((time.monotonic()-started)*1000,3)}
            receipt['dispatch_progress']=progress.get('dispatch_progress',{})
            if progress.get('sdk_failure'):receipt['sdk_failure']=progress['sdk_failure']
            if 'confirmation_source' in evidence:receipt['confirmation_source']=evidence['confirmation_source']
            return receipt
        try:
            spec=self.spec(order['symbol']);plan=order_plan(order,spec);index=client_index(self.account,order['id'])
            session=self.sdk();budget=max(.05,min(12,float(order.get('query_timeout_ms',12000))/1000))
            if isinstance(session,SDKSession):
                unsent=session.unsent(spec['market_id'],index)
                if unsent is not None:return measured(unsent)
            started=time.monotonic()
            row=session.call(session.find(spec['market_id'],index,evidence,background=order.get('reconcile_background',False)),timeout=budget)
            if row is None:
                return measured(dict(status='unknown',qty=0,price=0,error_code='ORDER_LOOKUP_EMPTY',
                    error_kind='unknown',error='Lighter 尚未查到原订单；保留待确认，按计划继续核对'))
            receipt=terminal_receipt(row,plan,self.account,index)
            return measured(receipt)
        except Exception as exc:
            limited=getattr(exc,'code',None)=='LIGHTER_RATE_LIMIT'
            retry={}
            if limited:
                state=self.budget.status()
                retry['retry_after_ms']=state['background_retry_ms' if order.get('reconcile_background') else 'read_retry_ms']
            return measured(dict(status='unknown',qty=0,price=0,
                error_code='LIGHTER_RATE_LIMIT' if limited else 'TIMEOUT' if getattr(exc,'kind',None)=='timeout' else 'UNCONFIRMED',
                error_kind=getattr(exc,'kind',None) or 'unknown',error='Lighter 本机查询额度暂不足，等待下一轮核对' if limited else 'Lighter 订单核对尚未完成；不会重复发送',**retry))

    def cancel(self,order):
        session=self.sdk();spec=self.spec(order['symbol']);index=client_index(self.account,order['id'])
        row=session.call(session.find(spec['market_id'],index))
        if not row:raise ValueError('Lighter 原订单未找到，不能猜测撤单')
        validated=terminal_receipt(row,order_plan(order,spec),self.account,index)
        if validated['status']=='unknown':return validated
        if validated['status']!='done':
            session.call(session.cancel(spec['market_id'],int(row['order_index'])),timeout=18,mutation=True)
            validated=self.query(order)
        if validated['status']=='done':validated['cancel_terminal_verified']=True
        return validated

    def normalized_trades(self,symbol,rows):
        result=[];seen=set();market=self.spec(symbol)['market_id']
        for r in rows:
            if r.get('market_id')!=market:raise ValueError('Lighter 成交市场不匹配')
            sell=r.get('ask_account_id')==self.account;buy=r.get('bid_account_id')==self.account
            if sell==buy:raise ValueError('Lighter 成交账户方向无法唯一确认')
            tid=str(r['trade_id'])
            if tid in seen:raise ValueError('Lighter 成交分页重复')
            seen.add(tid)
            maker=r['is_maker_ask']==sell
            fee=r.get('maker_fee' if maker else 'taker_fee')
            integrator=r.get('integrator_maker_fee' if maker else 'integrator_taker_fee')
            # Never turn absent or unknown fee units into a verified zero.
            known=fee is not None and decimal(fee)==0 and integrator is not None and decimal(integrator)==0
            fee_status='verified' if known else 'missing' if fee is None or integrator is None else 'unverified'
            # Trade.timestamp is Unix seconds in the official schema. The
            # history window and backfilled orders use milliseconds locally.
            timestamp=decimal(r['timestamp'])
            if timestamp<0:raise ValueError('Lighter 成交时间无效')
            at=int(timestamp*1000 if timestamp<100000000000 else timestamp)
            result.append(dict(id=tid,orderId=str(r['ask_id'] if sell else r['bid_id']),symbol=symbol,
                qty=float(decimal(r['size'])),price=float(decimal(r['price'])),side='SELL' if sell else 'BUY',
                buyer=buy,positionSide='BOTH',time=at,commission=0. if known else None,commission_status=fee_status,
                commissionAsset='USDC',realizedPnl=float(r.get('ask_account_pnl' if sell else 'bid_account_pnl',0))))
        return result

    def trades(self,symbol,ticket):
        session=self.sdk();rows=session.call(session.pages('trades',dict(market_id=self.spec(symbol)['market_id'],
            order_index=int(ticket),sort_by='timestamp',sort_dir='desc',aggregate=False,limit=100),'trades'))
        result=self.normalized_trades(symbol,rows)
        if any(str(r['orderId'])!=str(ticket) for r in result):raise ValueError('Lighter 成交订单 ID 不匹配')
        return result

    def recent_fills(self,symbol):
        # Supplemental read only. The caller still checks exact order and fill totals.
        session=self.sdk()
        rows=session.call(session.pages('trades',dict(market_id=self.spec(symbol)['market_id'],
            sort_by='timestamp',sort_dir='desc',aggregate=False,limit=100),'trades',
            background=True,first_page_only=True))
        return self.normalized_trades(symbol,rows)

    def trade_history(self,symbol,start,end):
        session=self.sdk();rows=session.call(session.pages('trades',dict(market_id=self.spec(symbol)['market_id'],
            sort_by='timestamp',sort_dir='desc',limit=100),'trades'))
        return [r for r in self.normalized_trades(symbol,rows) if start<=r['time']<=end]

    @staticmethod
    def commissions_usdt(fills):
        if not fills or any(r.get('commission') is None or r.get('commissionAsset')!='USDC' for r in fills):
            raise ValueError('Lighter 实际成交手续费尚未核验，保留原估算')
        return sum(float(r['commission']) for r in fills)

    def income(self,symbol,start,end,*,side='short'):
        if side not in ('short','long'):raise ValueError('Lighter 资金费方向无效')
        market=self.spec(symbol)['market_id']
        # PositionFunding timestamps are Unix seconds; the application uses ms.
        # Query a covering seconds window and filter exact boundaries locally.
        session=self.sdk();rows=session.call(session.pages('position_funding',dict(market_ids=[market],side=side,
            start_timestamp=int(start)//1000,end_timestamp=int(end)//1000+1,limit=100),'position_fundings'))
        result=[]
        for r in rows:
            if r.get('market_id')!=market:raise ValueError('Lighter 资金费市场不匹配')
            timestamp=decimal(r['timestamp'])
            if timestamp<0:raise ValueError('Lighter 资金费时间无效')
            at=int(timestamp*1000 if timestamp<100000000000 else timestamp)
            # Official field is signed change, not a funding rate estimate.
            amount=float(decimal(r['change']))
            if start<=at<=end:result.append(dict(incomeType='FUNDING_FEE',time=at,income=amount,asset='USDC'))
        return result

    def force_orders(self,symbol,start,end):
        # No equivalent forced-order endpoint verified. Unknown is not manual.
        raise ValueError('Lighter 尚无已核验的强平成交分类，外部平仓原因保持未知')

    def public_ip(self):
        r=self.public('',base='https://api.ipify.org?format=json');return r['ip']

    def close(self):
        with self.session_lock:
            self.closed=True
            if self.session:self.session.close();self.session=None


class LighterBookTicker(BinanceBookTicker):
    def __init__(self,market_id,proxy_url=''):
        super().__init__('LIGHTER',True,proxy_url);self.market_id=market_id
        self.levels={'bids':{},'asks':{}};self.offset=None;self.nonce=None
        self.interruptions=deque(maxlen=32)
        self._interrupted=False
        self.heartbeat={}
        self.activity={}
        self.activity_times={}
        self.receive_timing=PhaseTrace()

    def heartbeat_snapshot(self):
        with self.lock:return dict(self.heartbeat)

    def activity_snapshot(self):
        """Memory-only receive evidence, including idle but connected sockets."""
        trace=self.receive_timing.snapshot()
        with self.lock:
            result=dict(self.activity);result.update(self.heartbeat)
            result.update({k:trace[k] for k in ('phase','phase_started_ms','phase_age_ms') if k in trace})
            now=time.perf_counter()
            for name,field in (('message','since_last_message_ms'),('book','since_last_book_ms'),
                               ('pong','pong_age_ms'),('ping','pending_ping_ms')):
                if name in self.activity_times:result[field]=round(max(0,now-self.activity_times[name])*1000,3)
            return result

    def handle(self,message,*,received_counter=None,received_ms=None):
        received_counter=time.perf_counter() if received_counter is None else received_counter
        kind=message.get('type')
        if kind not in ('subscribed/order_book','update/order_book'):return False
        if message.get('channel')!=f'order_book:{self.market_id}':return False
        data=message['order_book'];offset=data['offset'];nonce=data['nonce']
        if type(offset) is not int or type(nonce) is not int:raise ValueError('盘口序列缺失')
        snapshot=kind=='subscribed/order_book'
        if not snapshot and (self.offset is None or offset<=self.offset or data.get('begin_nonce')!=self.nonce or nonce<=self.nonce):
            raise ValueError('盘口序列中断，重新订阅')
        levels={'bids':{},'asks':{}} if snapshot else {k:dict(v) for k,v in self.levels.items()}
        for side in ('bids','asks'):
            for r in data.get(side,[]):
                price=decimal(r['price']);size=decimal(r['size'])
                if price<=0 or size<0:raise ValueError('盘口数值无效')
                if size:levels[side][price]=size
                else:levels[side].pop(price,None)
        if not levels['bids'] or not levels['asks']:raise ValueError('盘口为空')
        b=max(levels['bids']);a=min(levels['asks'])
        if b>a:raise ValueError('盘口交叉')
        now=int(time.time()*1000);stamp=message.get('timestamp')
        if stamp is None:stamp=now
        if isinstance(stamp,bool) or not isinstance(stamp,(int,float)) or not math.isfinite(stamp):raise ValueError('盘口时间无效')
        q=dict(bid=float(b),ask=float(a),bid_qty=float(levels['bids'][b]),ask_qty=float(levels['asks'][a]),
               time_ms=int(stamp),received_ms=now if received_ms is None else received_ms,source_sequence=f'{offset}:{nonce}',time_basis='source' if message.get('timestamp') else 'receipt_only',
               _push_received_perf_counter=received_counter)
        with self.lock:
            previous=self.activity_times.get('book')
            if previous is not None:
                gap=round(max(0,received_counter-previous)*1000,3)
                self.activity.update(book_gap_ms=gap,max_book_gap_ms=max(gap,self.activity.get('max_book_gap_ms',0)))
            self.activity_times['book']=received_counter
            same=not snapshot and self.value and all(q[k]==self.value[k] for k in ('bid','ask'))
            self.activity.update(last_book_ms=now,book_messages=self.activity.get('book_messages',0)+1,
                                 same_price_messages=self.activity.get('same_price_messages',0)+int(bool(same)),
                                 same_price_streak=self.activity.get('same_price_streak',0)+1 if same else 0,
                                 book_offset=offset,book_nonce=nonce)
            self.levels=levels;self.offset=offset;self.nonce=nonce
            self.value=q;self.last_received_ms=now;self.connection_state='streaming';self.error=''
            if self._interrupted:
                self.interruptions[-1]=dict(self.interruptions[-1],recovered_ms=now)
                self._interrupted=False
        self.ready.set()
        self.receive_timing.enter('callback')
        try:
            if self.on_quote:self.on_quote()
        finally:self.receive_timing.enter('idle')
        return True

    def depth_snapshot(self):
        # Published maps are immutable: handle() replaces them, never edits them.
        with self.lock:
            if self.connection_state!='streaming': return None
            levels=self.levels;received=self.last_received_ms;offset=self.offset
            cached=getattr(self,'_sorted_depth',None)
            if cached and cached[0] is levels:return dict(cached[1])
        # Sorting outside the lock keeps quote publication independent.
        book=dict(bids=tuple((float(p),float(n)) for p,n in sorted(levels['bids'].items(),reverse=True)[:100]),
                    asks=tuple((float(p),float(n)) for p,n in sorted(levels['asks'].items())[:100]),
                    received_ms=received,offset=offset)
        with self.lock:
            if self.connection_state!='streaming':return None
            if self.levels is levels:self._sorted_depth=(levels,book)
        return dict(book)

    def interruption_snapshot(self):
        # Read only on export, never copy history into the per-quote status.
        with self.lock:return [dict(row) for row in self.interruptions]

    def _record_interruption(self,exc,region_code,context=None):
        evidence=failure_evidence(exc,'exchange_ws')
        # Match our own fixed validation messages, never persist raw payloads.
        codes={'盘口序列缺失':'BOOK_SEQUENCE_MISSING','盘口序列中断，重新订阅':'BOOK_SEQUENCE_GAP',
               '盘口数值无效':'BOOK_INVALID','盘口为空':'BOOK_EMPTY','盘口交叉':'BOOK_CROSSED',
               '盘口时间无效':'BOOK_TIME_INVALID','订阅失败':'SUBSCRIPTION_FAILED'}
        if type(exc) is ValueError and str(exc) in codes:
            evidence.update(error_code=codes[str(exc)],error_kind='invalid_response')
        if region_code==20558:evidence.update(error_code='REGION_RESTRICTED',error_kind='exchange')
        if context:evidence['context']=safe_stream_context(context)
        self.interruptions.append(dict(evidence,time_ms=int(time.time()*1000)))
        self._interrupted=True

    def _run(self):
        backoff=1
        while not self.stop_event.is_set():
            ws=None
            phase='connect';opcode=raw=message=None
            self.receive_timing.enter('connect')
            started=time.perf_counter();last_message=last_book=message_gap=None
            outside_started=None
            connect_ms=subscribe_ms=None;data_messages=book_messages=app_pings=0
            client_pings=control_pings=control_pongs=0;pending_ping=None;ping_sent=None
            heartbeat=dict(ping_interval_ms=20000,ping_timeout_ms=20000,client_pings=0,control_pings=0,control_pongs=0)
            try:
                self.connection_state='connecting';self.offset=None;self.nonce=None
                options=dict(timeout=5,enable_multithread=True)
                if self.proxy_url:
                    p=urlsplit(self.proxy_url);options.update(http_proxy_host=p.hostname,http_proxy_port=p.port,proxy_type='http')
                ws=websocket.create_connection('wss://mainnet.zklighter.elliot.ai/stream',**options)
                connect_ms=round((time.perf_counter()-started)*1000,3)
                with self.lock:
                    self.socket=ws;self.connection_state='subscribed'
                    self.activity=dict(connected_ms=int(time.time()*1000),connection_number=self.reconnects+1,
                                       data_messages=0,book_messages=0,app_pings=0)
                    self.activity_times={}
                phase='subscribe';subscribe_started=time.perf_counter()
                self.receive_timing.enter('subscribe')
                ws.send(json.dumps(dict(type='subscribe',channel=f'order_book/{self.market_id}')));ws.settimeout(5)
                subscribe_ms=round((time.perf_counter()-subscribe_started)*1000,3)
                subscribed=last_ping=time.perf_counter()
                with self.lock:self.heartbeat=dict(heartbeat)
                while not self.stop_event.is_set():
                    opcode=raw=message=message_gap=None
                    # The low-level WS client has no automatic client keepalive.
                    # Use control frames; acknowledgements never renew book age.
                    phase='heartbeat';now=time.perf_counter()
                    self.receive_timing.enter('heartbeat')
                    if pending_ping is not None and now-ping_sent>=20:
                        raise ApiError('HEARTBEAT_TIMEOUT','Lighter WebSocket 保活响应超时',kind='timeout')
                    if pending_ping is None and now-last_ping>=20:
                        pending_ping=('gp'+str(client_pings+1)).encode('ascii')
                        ws.ping(pending_ping);client_pings+=1;ping_sent=last_ping=time.perf_counter()
                        heartbeat.update(client_pings=client_pings,last_ping_ms=int(time.time()*1000))
                        with self.lock:
                            self.heartbeat=dict(heartbeat);self.activity_times['ping']=ping_sent
                    phase='receive';opcode=raw=message=message_gap=None
                    if outside_started is not None:
                        self.receive_timing.measure('outside_receive',(time.perf_counter()-outside_started)*1000)
                        outside_started=None
                    self.receive_timing.enter('receive')
                    # Preserve recv()'s read lock and the library's existing
                    # ping/pong and fragmentation handling, retaining opcode.
                    try:
                        with ws.readlock:opcode,raw=ws.recv_data(control_frame=True)
                    except websocket.WebSocketTimeoutException:
                        if time.perf_counter()-(last_message if last_message is not None else subscribed)>=30:raise
                        continue
                    received_counter=time.perf_counter()
                    outside_started=received_counter
                    received_ms=int(time.time()*1000)
                    self.receive_timing.enter('validate_message')
                    message_gap=(received_counter-last_message)*1000 if last_message is not None else None
                    self.receive_timing.gap(message_gap)
                    last_message=received_counter
                    with self.lock:
                        self.activity_times['message']=received_counter
                        self.activity.update(last_message_ms=int(time.time()*1000),last_message_type=(
                            'control_ping' if opcode==9 else 'control_pong' if opcode==10 else 'other'))
                        if message_gap is not None:
                            self.activity.update(message_gap_ms=round(max(0,message_gap),3),
                                max_message_gap_ms=max(max(0,message_gap),self.activity.get('max_message_gap_ms',0)))
                        if opcode in (1,2):self.activity['data_messages']+=1
                    if opcode==8:raise ApiError('REMOTE_CLOSE','Lighter WebSocket 收到关闭帧',kind='network')
                    if opcode in (9,10):
                        if opcode==9:control_pings+=1
                        else:
                            control_pongs+=1
                            if pending_ping is not None and raw==pending_ping:
                                heartbeat.update(last_pong_ms=int(time.time()*1000),
                                    heartbeat_rtt_ms=round((received_counter-ping_sent)*1000,3))
                                pending_ping=None
                                with self.lock:
                                    self.activity_times['pong']=received_counter;self.activity_times.pop('ping',None)
                        heartbeat.update(control_pings=control_pings,control_pongs=control_pongs)
                        with self.lock:self.heartbeat=dict(heartbeat)
                        continue
                    if opcode not in (1,2):raise ApiError('UNEXPECTED_FRAME','Lighter WebSocket 消息类型异常',kind='invalid_response')
                    data_messages+=1;phase='decode'
                    self.receive_timing.enter('decode')
                    if isinstance(raw,(str,bytes,bytearray)) and not raw:
                        raise ApiError('EMPTY_MESSAGE','Lighter WebSocket 收到空消息',kind='invalid_response')
                    decoded=raw.decode('utf-8') if opcode==1 and isinstance(raw,bytes) else raw
                    message=json.loads(decoded)
                    with self.lock:self.activity['decode_ms']=round(max(0,time.perf_counter()-received_counter)*1000,3)
                    phase='validate_message'
                    self.receive_timing.enter('validate_message')
                    if not isinstance(message,dict):raise ApiError('MESSAGE_NOT_OBJECT','Lighter WebSocket 消息结构异常',kind='invalid_response')
                    if message.get('type')=='ping':
                        with self.lock:
                            self.activity.update(app_pings=self.activity['app_pings']+1,last_message_type='application_ping')
                        app_pings+=1;phase='heartbeat';self.receive_timing.enter('heartbeat');ws.send(json.dumps(dict(type='pong')));continue
                    if message.get('error') or message.get('type')=='error':raise ValueError('订阅失败')
                    phase='book'
                    self.receive_timing.enter('book')
                    apply_started=time.perf_counter()
                    if self.handle(message,received_counter=received_counter,received_ms=received_ms):
                        backoff=1;book_messages+=1;last_book=received_counter
                        with self.lock:
                            self.activity.update(last_message_type='book_snapshot' if message['type']=='subscribed/order_book' else 'book_update',
                                                 book_apply_ms=round(max(0,time.perf_counter()-apply_started)*1000,3))
            except Exception as exc:
                self.receive_timing.enter('reconnect')
                now=time.perf_counter()
                context=stream_message_evidence(exc,phase,opcode,raw,message)
                context.update(connect_ms=connect_ms,subscribe_ms=subscribe_ms,
                    connection_elapsed_ms=round((now-started)*1000,3),retry_delay_ms=backoff*1000,
                    connection_number=self.reconnects+1,data_messages=data_messages,
                    book_messages=book_messages,app_pings=app_pings,
                    **heartbeat,
                    socket_connected=getattr(ws,'connected',None),message_gap_ms=message_gap)
                if pending_ping is not None:context['pending_ping_ms']=round((now-ping_sent)*1000,3)
                if last_message is not None:context['since_last_message_ms']=round((now-last_message)*1000,3)
                if last_book is not None:context['since_last_book_ms']=round((now-last_book)*1000,3)
                if phase=='book' and isinstance(message,dict) and isinstance(message.get('order_book'),dict):
                    book=message['order_book']
                    context.update(expected_nonce=self.nonce,received_nonce=book.get('nonce'),
                        begin_nonce=book.get('begin_nonce'),expected_offset=self.offset,received_offset=book.get('offset'))
                with self.lock:
                    self.value=None;self.ready.clear();self.connection_state='reconnecting';self.reconnects+=1
                    try:code=json.loads(getattr(exc,'resp_body',b'{}') or b'{}').get('code')
                    except Exception:code=None
                    if not self.stop_event.is_set():self._record_interruption(exc,code,context)
                    self.error=('Lighter 返回地区限制（20558），请核对平台服务范围与账户资格' if code==20558 else
                                f'Lighter WebSocket 中断（{type(exc).__name__}），自动重新订阅')
            finally:
                if outside_started is not None:
                    self.receive_timing.measure('outside_receive',(time.perf_counter()-outside_started)*1000)
                with self.lock:self.socket=None
                try:
                    if ws:ws.close()
                except Exception:pass
            if self.stop_event.wait(backoff):break
            backoff=min(30,backoff*2)
        self.receive_timing.enter('closed')
