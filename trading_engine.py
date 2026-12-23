"""Durable paired execution. Order intent is committed before every broker write."""
import copy
import math
import time
import uuid
from trading_config import pair_key, rollover_status
from execution_evidence import reason_code, REASON_LABELS, result_evidence, validation_issues
from execution_dispatch import dispatch_order, dispatch_pair, not_dispatched
import index_hedge
import spread_study
import native_points
from pair_instruments import (native_pair, pair_info, native_valuation, native_thresholds, reverse_pair,
                              position_side, order_sells, direction_quote, entry_direction, entry_ambiguous)
from commission_reference import fee_rate, attach as attach_commission_reference
from mt5_session import normalize_path
from entry_confirmation import EntryConfirmations
from channel_evidence import safe_failure
from liquidity_guard import assess as assess_liquidity, safe_evidence as liquidity_evidence, LABELS as LIQUIDITY_LABELS
from close_quantities import legal_reduction
from entry_completion import assess as assess_completion, safe as completion_evidence, LABELS as COMPLETION_LABELS


def stamp(): return int(time.time()*1000)


def valid_group_quote(q, key, s, now=None):
    now=now or stamp()
    if not q or q.get('key')!=key: return False
    for side in ('binance','mt5'):
        x=q.get(side,{})
        if not 0<float(x.get('bid',0))<=float(x.get('ask',0)): return False
        observed=int(x.get('observed_ms',x.get('time_ms',0)))
        if not -1000<=now-observed<=s['max_quote_age_ms']: return False
    binance_observed=int(q['binance'].get('observed_ms',q['binance'].get('time_ms',0)))
    mt5_observed=int(q['mt5'].get('observed_ms',q['mt5'].get('time_ms',0)))
    return abs(binance_observed-mt5_observed)<=s['max_clock_skew_ms']


def valid_quote(q, c, now=None):
    return valid_group_quote(q,pair_key(c),c['strategy'],now)


class Engine:
    # A lost HTTP response does not mean that the exchange rejected the order.
    # Retry status reads with a short, bounded backoff instead of querying on
    # every quote tick (which can both waste REST quota and still race the
    # exchange's order index).
    RECONCILE_DELAYS_MS = (100, 300, 700, 1200)
    QUERY_TIMEOUT_MS = 1000
    RECENT_RECONCILE_MS = 10000
    RECONCILE_LOG_INTERVAL_MS = 30000
    CLOSE_CONFIRM_GRACE_MS = 300

    def __init__(self, store, broker):
        self.store,self.broker=store,broker
        # Deliberately not persisted: a restart or manual pause must never
        # resume an interrupted entry, even if the wall clock moved backwards.
        self._entry_deadlines={}
        self._close_confirmation_deadlines={}
        self._execution_timers={}
        self._reconcile_notices={}
        # Scheduling hints only. resolve() owns the actual query/backoff gate.
        self.reconcile_wakes={}
        self._tick_orders=None
        self.entry_confirmations=EntryConfirmations()
        self.exit_confirmations=EntryConfirmations()
        self.state=store.load() or dict(groups=[],orders=[],last_open_ms=0,enabled=False,mode='paper',key=None,alarm='',recovery=False)
        self.state['enabled']=False
        self.state['boot_ms']=stamp()
        for g in self.state['groups']:
            if g.get('imported'): g['management_enabled']=False
            if (g.get('status')=='closed' and not g.get('flat_archive') and g.get('valuation',{}).get('pnl_schema_version')!=2
                    and not self.uncertain(g) and max(self.amounts(g).values())<1e-8):
                g['valuation']=self.valuation(g,dict(binance=dict(ask=0),mt5=dict(bid=0)))
        self.state['recovery']=any(g['status']!='closed' for g in self.state['groups'])
        if self.state['recovery']: self.state['alarm']='程序重启，须连接原账户并完成持仓对账后恢复管理'
        self.save('boot')

    def save(self, kind, data=None):
        self.store.commit(self.state,kind,data)
        if kind in ('group_opened','group_closed','pause','start','close_requested','exit_deferred','entry_skipped','exit_signal'):
            identifier=(data or {}).get('group')
            group=next((g for g in reversed(self.state['groups']) if g['id']==identifier),None) if identifier else None
            self._progress(kind,group,group=identifier)

    def _progress(self,stage,g=None,o=None,**details):
        publish=getattr(self,'publish_progress',None)
        if not publish:return
        # A detached UI observer cannot alter dispatch or turn a fill into a retry.
        try:
            if g:details.update(group=g['id'],key=g['key'])
            if o:details.update(leg=o['leg'],action=o['action'],requested=o['requested'])
            publish(dict(kind='execution_progress',stage=stage,time_ms=stamp(),**details))
        except Exception:pass

    def _receipt_progress(self,g,o):
        r=o['result'];qty=r.get('qty',0)
        stage=('waiting' if r.get('status')!='done' else 'unsent' if r.get('submitted') is False
               else 'empty' if not qty else 'partial' if qty+1e-8<o['requested'] else 'filled')
        self._progress(stage,g,o,qty=qty,request_ms=r.get('request_ms'))

    def _latency(self, phase, value):
        latency = getattr(self, 'latency', None)
        if latency is not None: latency.record(phase, value)

    @staticmethod
    def _uses_depth(g):
        return (g.get('pair',{}).get('type')!='mt5_mt5' and
                g.get('pair',{}).get('exchange')=='lighter' and
                g.get('parameters',g.get('strategy',{})).get('liquidity_guard_enabled',False))

    def _depth(self,g,q,qty,action,threshold=None,strategy=None,book=None):
        started=time.monotonic()
        try:
            if book is None:
                provider=getattr(self,'depth_provider',None)
                try:book=provider() if provider else None
                except Exception:book=None
            result=assess_liquidity(book,q,qty,strategy or g['parameters'],action,stamp(),
                threshold=threshold,costs=g['costs'],contract=g['contract'],direction=g.get('direction','forward'),manual=g.get('entry_source')=='manual',
                mt5_open_fee=fee_rate(g,'mt5','open'),mt5_close_fee=fee_rate(g,'mt5','close'))
            provider=getattr(self,'fee_reference_provider',None)
            if action=='open' and provider:
                reference=provider()
                if reference.get('taker_percent')==g['costs'].get('binance_taker_percent'):
                    result['fee_basis']=reference
            return liquidity_evidence(result)
        finally:self._latency('liquidity_check_ms',(time.monotonic()-started)*1000)

    def _depth_exits(self,groups,market_quote):
        """One sweep for the sum of matching groups, never reuse the top level."""
        results={}
        for key,direction in {(g['key'],g.get('direction','forward')) for g in groups if self._uses_depth(g)}:
            members=[g for g in groups if g['key']==key and g.get('direction','forward')==direction]
            s=dict(members[0]['parameters'])
            for field in ('max_slippage_usd','max_quote_age_ms','max_clock_skew_ms','liquidity_max_usage_percent'):
                s[field]=min(g['parameters'].get(field,80) for g in members)
            qty=sum(self.amounts(g)['binance'] for g in members)
            evidence=self._depth(members[0],market_quote,qty,'close',strategy=s)
            # A different group with an outstanding close can consume this book.
            if any(g['key']==key and g not in members and g['status'] in ('closing','unwinding','attention') for g in self.active()):
                evidence.update(ready=False,code='LIQUIDITY_UNAVAILABLE')
            evidence['aggregate_qty']=qty
            for g in members: results[g['id']]=dict(evidence)
        return results

    def _profit_candidates(self,groups,market_quote):
        candidates=[]
        basket=[g for g in groups if g['parameters']['exit_mode']=='basket' and not g.get('imported')]
        if basket:
            qty=sum(g['qty'] for g in basket)
            entry=sum(g['entry']*g['qty'] for g in basket)/qty
            net=sum(g['valuation']['net'] if 'valuation' in g else self.valuation(g,direction_quote(market_quote,g))['net'] for g in basket)
            if all(self.target(g,entry,direction_quote(market_quote,g)['exit']) and
                   (not g['parameters']['require_net_profit'] or net>=g['parameters']['min_net_profit_usd']) for g in basket):
                candidates.extend(basket)
        for g in groups:
            if g in basket:continue
            q=direction_quote(market_quote,g);s=g['parameters'];v=g.get('valuation')
            if v is None:v=self.valuation(g,q)
            if self.target(g,g['entry'],q['exit']) and (not (g.get('imported') or s['require_net_profit']) or v['net']>=s['min_net_profit_usd']):
                candidates.append(g)
        return candidates

    def _depth_quote(self,g,q,evidence):
        if not evidence or not evidence.get('ready'): return q
        fx=q.get('usdt_usd',g['costs']['usdt_usd'])
        short=position_side(g,'binance')==1
        return {**q,'binance':{**q['binance'],'ask' if short else 'bid':evidence['vwap']},
                'exit':(evidence['vwap']*fx-q['mt5']['bid']) if short else
                       (q['mt5']['ask']-evidence['vwap']*fx)}

    def _observe_exit(self, g, q, code=None, **evidence):
        observer = getattr(self, 'exit_observations', None)
        if observer is not None:
            confirmation=self.exit_confirmations.snapshot(g['id'],max_age_ms=g['parameters']['max_quote_age_ms']).get('forward')
            observer.observe(g, direction_quote(q,g), code, confirmation=confirmation, **evidence)

    def _confirm_profit_exit(self, g, q, hit, members=()):
        # Reuse source-tick deduplication; exits have an independent memory-only
        # gate. A miss includes either target or required net-profit failure.
        rules=dict(entry_forward_confirmation_ticks=g['parameters'].get('exit_confirmation_ticks',1),
            max_quote_age_ms=g['parameters']['max_quote_age_ms'],
            exit_revision=g.get('exit_rules_revision',0),members=members,
            exit_rules=tuple(sorted(g['parameters'].items())),costs=tuple(sorted(g['costs'].items())))
        return self.exit_confirmations.observe(g['id'],rules,{**q,'entry':1 if hit else 0},'forward',1,reuse_single=True)

    def observe_entry(self, c, q, code, **evidence):
        observer = getattr(self, 'entry_observations', None)
        if observer is not None:
            observer.observe(c, q, code, enabled=self.state.get('enabled', False),
                confirmation=self.entry_confirmations.snapshot(pair_key(c),max_age_ms=c['strategy']['max_quote_age_ms']), **evidence)

    def observe_exit_wait(self, c, q, code):
        for g in self.active():
            if getattr(self,'multi_pair',False) and g['key']!=pair_key(c): continue
            if code in ('QUOTE_UNAVAILABLE','RECOVERY_PENDING'):
                self.exit_confirmations.reset(g['id'])
            self._observe_exit(g, q, code, limits=c['strategy'], expected_key=pair_key(c))

    def active(self): return [g for g in self.state['groups'] if g['status']!='closed']

    def pause(self, reason='已暂停新开仓；已有仓位继续管理', keep_entry=False, *, cause=None):
        self.entry_confirmations.reset()
        if getattr(self,'studies',None):self.studies.reset()
        if not keep_entry: self._interrupt_completions()
        self._close_confirmation_deadlines.clear()
        code=reason_code(reason)
        evidence={'time_ms':stamp(),'reason_code':code,'reason_label':REASON_LABELS[code],
                  'enabled_before':bool(self.state.get('enabled')),'keep_entry':bool(keep_entry)}
        if cause:evidence['cause']=safe_failure(cause)
        self.state.update(enabled=False,alarm=reason,last_pause=evidence)
        self.save('pause',{'reason':reason,**evidence})

    def start(self, c):
        if index_hedge.enabled(c) and index_hedge.risk(self,c,pair_key(c),stamp())['stopped']:
            raise ValueError('指数当日亏损已达上限，今日暂停新开仓')
        if c['strategy'].get('control_mode','auto')!='auto':
            raise ValueError('当前是手动开仓模式，请使用图表旁的开仓按钮')
        if self.state['recovery']: raise ValueError('请先完成持仓对账')
        if any(g['status'] in ('opening','unwinding','closing','attention') for g in self.active()):
            raise ValueError('尚有未完成或异常交易组')
        before={key:self.state[key] for key in ('key','mode','last_start_ms') if key in self.state}
        self.entry_confirmations.reset()
        if getattr(self,'studies',None):self.studies.reset()
        self.state.update(enabled=True,key=pair_key(c),mode=c['execution']['mode'],alarm='')
        self.state['last_start_ms']=stamp()
        try:
            self.save('start',{'mode':self.state['mode']})
        except Exception:
            # A failed durable start must never leave entries armed in memory.
            self.state.update(before)
            self.state.update(enabled=False,alarm='启动记录写入失败，未启动新开仓；请检查数据磁盘空间后重试')
            if 'last_start_ms' not in before: self.state.pop('last_start_ms',None)
            raise

    def group_orders(self, g):
        orders=self.state['orders']
        # Background fee verification uses a state-only Engine snapshot.
        index=getattr(self,'_tick_orders',None)
        if index is not None:
            source,count,by_group=index
            if source is orders and count==len(orders) and g['id'] in by_group:
                return by_group[g['id']]
        return [o for o in orders if o['group']==g['id']]

    def amounts(self, g, orders=None):
        amounts={'binance':0.,'mt5':0.}
        for o in self.group_orders(g) if orders is None else orders:
            amounts[o['leg']]+=(1 if o['action']=='open' else -1)*o.get('result',{}).get('qty',0)
        return {k:max(0,v) for k,v in amounts.items()}

    def uncertain(self, g):
        return [o for o in self.group_orders(g) if o.get('result',{}).get('status')!='done']

    def _entry_in_progress(self,g):
        return self.state['enabled'] or (g.get('entry_source')=='manual' and g['id'] in self._entry_deadlines)

    @staticmethod
    def _completion_enabled(g):
        return g.get('parameters',{}).get('entry_completion_enabled') is True and g.get('entry_dispatch')!='parallel'

    def _entry_deadline(self,g):
        deadline=self._entry_deadlines.get(g['id'])
        if deadline is not None and self._completion_enabled(g):
            deadline+=g['parameters'].get('entry_recovery_ms',0)/1000
        return deadline

    def _entry_expired(self,g):
        deadline=self._entry_deadline(g)
        window=g['parameters']['max_unhedged_ms']+(g['parameters'].get('entry_recovery_ms',0) if self._completion_enabled(g) else 0)
        return deadline is None or time.monotonic()>=deadline or stamp()-g['opened_ms']>=window

    def _completion_end_code(self,g):
        return 'COMPLETION_EXPIRED' if g['id'] in self._entry_deadlines else 'COMPLETION_INTERRUPTED'

    def _completion_decision(self,g,decision):
        elapsed=max(0,stamp()-g['opened_ms']);s=g['parameters']
        total=s['max_unhedged_ms']+s.get('entry_recovery_ms',0)
        deadline=self._entry_deadline(g)
        remaining=max(0,(deadline-time.monotonic())*1000) if deadline is not None else 0
        if deadline is not None:elapsed=max(elapsed,total-remaining)
        g['entry_completion']=completion_evidence({**decision, 'checked_ms':stamp(), 'elapsed_ms':elapsed,
            'normal_window_ms':s['max_unhedged_ms'],'recovery_ms':s.get('entry_recovery_ms',0),
            'total_window_ms':total,'remaining_ms':round(min(remaining,max(0,total-elapsed)),3)})

    def _interrupt_completions(self):
        for g in self.active():
            if g.get('status')=='opening' and self._completion_enabled(g):
                self._completion_decision(g,{**g.get('entry_completion',{}),'ready':False,
                    'code':'COMPLETION_INTERRUPTED','action':'protective_close'})
                g['entry_completion']['remaining_ms']=0
        self._entry_deadlines.clear()

    def _abort_completion(self,g,q,code):
        self._completion_decision(g,{**g.get('entry_completion',{}),'ready':False,'code':code,'action':'protective_close'})
        g.update(status='unwinding',reason='第二腿补齐检查未通过：'+COMPLETION_LABELS[code]+'；正在保护性平仓')
        self.pause(g['reason']);self.close_group(g,q)

    def manual_open(self,c,p,q,direction,request_id,requested_ms):
        """One explicit paired entry; never arm the automatic entry loop."""
        import re
        if not isinstance(request_id,str) or not re.fullmatch(r'[a-zA-Z0-9_-]{16,80}',request_id):
            raise ValueError('手动开仓请求标识无效')
        requests=self.state.setdefault('manual_requests',{})
        if request_id in requests: return requests[request_id]
        if (type(requested_ms) is not int or not -1000<=stamp()-requested_ms<=60000):
            raise ValueError('手动开仓请求已过期，请查看最新行情后重新点击')
        s=c['strategy'];active=self.active()
        if s.get('control_mode','auto')=='auto':raise ValueError('请先切换到手动开仓模式')
        if self.state['enabled']:raise ValueError('自动开仓仍在运行，请先暂停')
        if direction not in ('forward','reverse') or s.get('direction_mode','forward') not in ('auto',direction):
            raise ValueError('所选买卖组合未启用，请修改买卖模式并重新连接')
        if self.state['recovery'] or any(g['status']!='open' or self.uncertain(g) for g in active):
            raise ValueError('有待核对或执行中的订单，暂不能手动开仓')
        peers=[g for g in active if g['key']==pair_key(c)]
        if any(g.get('direction','forward')!=direction for g in peers):raise ValueError('本组合已有相反方向持仓，请先平仓')
        if any(g.get('imported') for g in active):raise ValueError('请先完成接管仓位的管理')
        if len(active)>=s['max_groups'] or sum(g['lots'] for g in active)+p['lots']>s['max_total_lots']+1e-9:
            raise ValueError('已达到组数或总手数上限')
        if stamp()-self.state['last_open_ms']<s['cooldown_seconds']*1000:raise ValueError('仍在开仓冷却时间内')
        if rollover_status(s).get('blocked'):raise ValueError('当前处于配置的跨日禁开仓窗口')
        if not valid_quote(q,c):raise ValueError('报价过期或不匹配，请等待有效双边行情')
        # Journal the click before any platform write. A timeout/restart must
        # never turn a retry of the same request into a second paired order.
        receipt=dict(state='accepted',requested_ms=requested_ms,key=pair_key(c),direction=direction)
        requests[request_id]=receipt
        if len(requests)>512:
            for key in list(requests)[:-512]:requests.pop(key)
        try:self.save('manual_entry_requested',{'request_id':request_id,**receipt})
        except Exception:
            requests.pop(request_id,None);raise
        before={g['id'] for g in self.state['groups']}
        try:
            projected=direction_quote(q,{'direction':direction})
            self.open(c,p,q,min_entry_spread=projected['entry'],direction=direction,source='manual',request_id=request_id)
            created=next((g for g in self.state['groups'] if g['id'] not in before),None)
            receipt.update(state='submitted' if created else 'blocked',group=created['id'] if created else None,
                           message=(created.get('reason') or '已提交手动双腿开仓，按实际回执核对') if created else
                                   getattr(self,'_last_entry_block',None) or self.state.get('alarm') or '盘口或开仓预检未通过，本次未下单')
        except Exception:
            receipt.update(state='check_required',message='手动请求处理异常，请核对原订单；同一请求不会重新下单')
            raise
        finally:self.save('manual_entry_result',{'request_id':request_id,**receipt})
        return receipt

    def _waiting_second_confirmation(self, g):
        """Allow one native MT5 acknowledgement race within the original window.

        A successful acknowledgement and visible matching deal are permission
        to keep reading the original order, never proof of a complete fill.
        Manual pause/restart invalidates this process-local permission.
        """
        if (self._completion_enabled(g) and g.get('status')=='opening' and not self.state['recovery']
                and not self._entry_expired(g) and g.get('entry_completion',{}).get('ready')):
            # A second leg already sent is queried, never submitted again.
            return any(o['group']==g['id'] and o['action']=='open' and o['leg']==g.get('second_leg')
                       and o['result'].get('status')!='done' for o in self.state['orders'])
        deadline=self._entry_deadline(g)
        if (g.get('status')!='opening' or not self._entry_in_progress(g) or self.state['recovery']
                or deadline is None or time.monotonic()>=deadline
                or self._entry_expired(g)
                or (g.get('second_leg')!='mt5' and g.get('pair',{}).get('type')!='mt5_mt5')):
            return False
        orders=[o for o in self.state['orders'] if o['group']==g['id'] and o['action']=='open']
        first=next((o for o in orders if o['leg']==g.get('first_leg')),None)
        second=next((o for o in orders if o['leg']==g.get('second_leg')),None)
        if not first or not second: return False
        def awaiting_native_history(order):
            r=order['result'];ack=order.get('initial_result',{});proof=ack.get('confirmation',{})
            return (r.get('status')=='unknown' and r.get('qty')==0
                and ack.get('valid') is True and ack.get('retcode')==10009
                and ack.get('ack_volume')==g.get('leg_lots',{}).get(order['leg'],g['lots']) and ack.get('ack_price')==0
                and bool(r.get('ticket'))
                and proof.get('stage')=='order_pending' and proof.get('position_matches')==1
                and proof.get('deal_matches')==1
                and all(proof.get(key)==1 for key in
                        ('ticket_matches','symbol_matches','magic_matches','side_matches','entry_matches')))
        if g.get('entry_dispatch')=='parallel':
            pending=self.uncertain(g)
            return (len(orders)==2 and bool(pending) and all(awaiting_native_history(o) for o in pending)
                    and all(o in pending or (o['result'].get('status')=='done'
                            and abs(o['result'].get('qty',0)-index_hedge.target(g,o['leg']))<1e-8) for o in orders))
        return (first['result'].get('status')=='done' and first['result'].get('qty')==index_hedge.target(g,first['leg'])
                and awaiting_native_history(second))

    def _waiting_close_confirmation(self, g):
        # An active closing group already blocks all new entries. A native
        # success ack may briefly lag in terminal history; this grace changes
        # only when we latch the pause, never the fill or resubmission rules.
        if g.get('status')!='closing' or not self.state['enabled'] or self.state['recovery']: return False
        pending=self.uncertain(g)
        return bool(pending) and all(o['action']=='close' and (o['leg']=='mt5' or o.get('platform')=='mt5')
            and o['result'].get('status')=='unknown' and o['result'].get('qty')==0
            and time.monotonic()<self._close_confirmation_deadlines.get(o['id'],0) for o in pending)

    def order(self, g, leg, action, qty, q, *, opening=False, previous_open_ms=None):
        o=self._prepare_order(g,leg,action,qty,q)
        if o is None: return
        journal_started=time.monotonic()
        if opening:
            self._commit_open(g,[o],previous_open_ms)
        else:self._journal_order(o)
        ready=time.monotonic()
        o['intent_journal_ms']=round((ready-journal_started)*1000,3)
        self._latency('intent_journal_ms',o['intent_journal_ms'])
        wire=copy.deepcopy(o)
        if action=='open' and leg==g.get('second_leg') and self._completion_enabled(g) and self._entry_expired(g):
            self._accept_order_result(g,o,not_dispatched('ENTRY_COMPLETION_EXPIRED',clock_ms=stamp))
            return o
        if (action=='open' and leg==g.get('second_leg') and self._completion_enabled(g)
                and not valid_group_quote(q,g['key'],g['parameters'])):
            self._accept_order_result(g,o,not_dispatched('STALE_EXECUTION_QUOTE',clock_ms=stamp))
            return o
        if g.get('pair',{}).get('exchange')=='lighter' and action=='open':
            wire['_submit_deadline_monotonic']=(self._entry_deadline(g) if leg==g.get('second_leg') else self._entry_deadlines.get(g['id'])) or ready
        self._progress('dispatch',g,o,journal_ms=o['intent_journal_ms'])
        receipt=dispatch_order(self.broker,wire,started=ready,clock_ms=stamp)
        self._accept_order_result(g,o,receipt)
        if action=='close' and self._price_only_full_fill(o):
            o['reconcile']['next_ms']=stamp()
            self.resolve(g)
        return o

    def _prepare_order(self, g, leg, action, qty, q):
        if qty<=1e-9: return
        q=direction_quote(q,g)
        side=q[leg]; sell=order_sells(g,leg,action)
        reference=side['bid' if sell else 'ask']
        remaining=self.amounts(g) if action=='close' else None
        adjustment=None
        rules=getattr(self,'mt5_close_rules',None)
        if (action=='close' and leg=='mt5' and g.get('pair',{}).get('type')!='mt5_mt5'
                and not g.get('imported') and isinstance(rules,dict) and rules.get('symbol')==g['mt5_symbol']):
            legal=legal_reduction(qty,remaining['mt5'],rules['minimum'],rules['step'])
            if abs(legal-qty)>1e-8:
                adjustment=dict(requested=qty,adjusted=legal,minimum=rules['minimum'],step=rules['step'])
            qty=legal
        residual=(action=='close' and g.get('status')=='closing'
                  and abs(remaining['mt5']-remaining['binance']*index_hedge.ratio(g))>1e-8)
        protective=g.get('status')=='unwinding' or residual
        if protective:
            # Groups created by an older build do not have the dedicated
            # unwind field; fall back to their saved normal budget safely.
            budget=g['parameters'].get('unwind_slippage_usd', g['parameters']['max_slippage_usd'])
        else:
            budget=g['parameters']['max_slippage_usd']
        if leg=='mt5' and g.get('index_factor'): budget/=g['index_factor']
        slip=budget/(g['costs']['usdt_usd'] if leg=='binance' else 1)
        o=dict(id='gp'+uuid.uuid4().hex[:24],group=g['id'],leg=leg,action=action,
               requested=qty,symbol=g['symbol'] if leg=='binance' else g['mt5_symbol'],
               reference=reference,limit=reference+(-slip if sell else slip),slippage=slip,
               fx=q.get('usdt_usd',g['costs']['usdt_usd']),
               created_ms=stamp(),result={'status':'unknown','qty':0,'price':0})
        o['slippage_mode']='protective' if protective else 'normal'
        if adjustment:o['quantity_adjustment']=adjustment
        o['dispatch_mode']='serial'
        if action=='open' and (leg=='mt5' or g.get('pair',{}).get('type')=='mt5_mt5'):
            o['defer_position_lookup']=True
        if action=='close':
            if isinstance(g.get('close_attempts'),dict): o['close_attempt']=g['close_attempts'].get(leg,0)
            if residual:
                g.setdefault('close_protection',dict(started_ms=stamp(),remaining_mt5=remaining['mt5'],
                                                    remaining_binance=remaining['binance']))
        if leg=='binance':
            # bookTicker carries the current top-of-book quantity.  The live
            # broker uses it as a zero-latency fast path and only requests
            # REST depth when the top level cannot cover this order.
            top_key='bid_qty' if sell else 'ask_qty'
            o['top_qty']=q.get('binance',{}).get(top_key)
            evidence=g.get('liquidity_'+('open' if action=='open' else 'close'))
            if (self._uses_depth(g) and evidence and evidence.get('ready') and not protective and
                    (action=='open' or g.get('reason') in ('逐组止盈','整篮子止盈','接管篮子收窄并盈利'))):
                # Never loosen the ordinary per-leg slippage limit.
                o['limit']=(max if sell else min)(o['limit'],evidence['limit'])
                o['liquidity']=liquidity_evidence(evidence)
            o['max_depth_age_ms']=g['parameters']['max_quote_age_ms']
        if q.get('execution_quote_source') in ('cache','refresh'): o['quote_source']=q['execution_quote_source']
        o['signal_spread']=q.get('entry' if action=='open' else 'exit')
        o['signal_time_ms']=q.get('time_ms')
        # Preserve each leg's quote even when the paired signal is filled in later.
        o['quote_spread']=o['signal_spread']
        o['quote_context']={name:{key:q.get(name,{}).get(key) for key in
            ('bid','ask','bid_qty','ask_qty','time_ms','observed_ms','source_time_ms')} for name in ('binance','mt5')}
        if leg=='binance':
            # Keep ownership side independent from opening/closing action.
            o['position_side']='SHORT' if position_side(g,leg)==1 else 'LONG'
        if leg=='mt5': o['native_position_side']=position_side(g,leg)
        if g.get('pair',{}).get('type')=='mt5_mt5':
            if action=='close' and g.get('conversion'):
                o['close_points']=(q.get('conversion') or g['conversion'])['legs'][leg]
            o.update(platform='mt5',quantity_unit='lot',contract_size=g['leg_contracts'][leg],
                     native_position_side=position_side(g,leg))
            o.pop('position_side',None);o.pop('top_qty',None)
            if g['pair'].get('endpoints'):
                o['endpoint']=copy.deepcopy(g['pair']['endpoints'][leg])
        completion=g.get('entry_completion',{})
        if action=='open' and leg==g.get('second_leg') and self._completion_enabled(g) and completion.get('ready'):
            o['limit']=(max if sell else min)(o['limit'],completion['second_limit'])
            o['entry_completion']=completion_evidence(completion)
        if action=='close' and (leg=='mt5' or o.get('platform')=='mt5'):
            candidates=[x for x in self.state['orders'] if x['group']==g['id'] and x['leg']==leg and x['action']=='open' and x['result'].get('qty',0)>0]
            if g.get('imported'):
                # Close each adopted ticket separately; never reuse the first ticket for the whole basket.
                remaining=self.mt5_tickets(g)
                opened=next((x for x in candidates if remaining.get(str(x['result'].get('position')),0)>1e-8),None)
                if opened is None: raise ValueError('接管票据剩余数量不一致，请重新对账')
                qty=min(qty,remaining[str(opened['result']['position'])]);o['requested']=qty
                o['adopted_position']=copy.deepcopy(opened['original_position'])
            else:
                opened=candidates[0]
            o['position']=opened['result'].get('position')
            o['opening_id']=opened['id']
            o['position_identifier']=opened['result'].get('position_identifier')
        return o

    def _journal_order(self, o):
        self.state['orders'].append(o)
        self.save('order_intent',self._intent_data(o))

    @staticmethod
    def _intent_data(o):
        return {'id':o['id'],'group':o['group'],'leg':o['leg'],'action':o['action'],'qty':o['requested'],
            **{key:o[key] for key in ('close_attempt','slippage_mode','dispatch_mode','close_batch') if key in o}}

    def _accept_order_result(self, g, o, receipt):
        latency=getattr(self,'latency',None)
        accepted=time.monotonic() if latency is not None else 0
        result=receipt['result'];qty=o['requested']
        initial_evidence=result_evidence(result)
        valid=self.result_valid(result,qty)
        if latency is not None:
            latency.outcome(o,result,valid)
            latency.record_many((key if key.startswith('lighter_') else 'mt5_'+key,value)
                for key,value in initial_evidence.get('timings',{}).items())
            if 'received_monotonic' in receipt:
                latency.record('receipt_handling_wait_ms',(accepted-receipt['received_monotonic'])*1000)
        origin=self._execution_timers.get((g['id'],o['action']))
        dispatched=receipt.get('dispatch_monotonic')
        if origin is not None and dispatched is not None:
            o['execution_to_dispatch_ms']=round((dispatched-origin)*1000,3)
            self._latency(o['action']+'_execution_to_dispatch_ms',o['execution_to_dispatch_ms'])
            if o['action']=='open':
                # Keep just two offsets in the existing group, never scan the
                # growing historical order list for telemetry on the hot path.
                offsets=g['execution_open'].setdefault('dispatch_offsets_ms',{})
                offsets[o['leg']]=o['execution_to_dispatch_ms']
                if 'binance' in offsets and 'mt5' in offsets:
                    gap=round(abs(offsets['binance']-offsets['mt5']),3)
                    g['execution_open']['dispatch_gap_ms']=gap
                    self._latency('open_dispatch_gap_ms',gap)
        # Never let an invalid result look like a completed zero-volume fill.
        if not valid:
            initial_evidence['validation_issues']=validation_issues(result,qty)
            # Keep broker identity for subsequent reads even when its fill
            # fields are unusable. Never treat a malformed acknowledgement as flat.
            metadata={k:result[k] for k in ('ticket','deal','position','position_identifier','retcode','ack_volume','ack_price')
                      if isinstance(result,dict) and k in result}
            metadata.update({k:initial_evidence[k] for k in ('receipt','precheck_receipt','http_status','native_error_code','ack_received_ms') if k in initial_evidence})
            result=dict(metadata,status='unknown',qty=0,price=0,error='成交回报无效，等待对账',
                        error_code='INVALID_RESPONSE',error_kind='invalid_response')
            initial_evidence.update(error_code='INVALID_RESPONSE',error_kind='invalid_response')
        for key in ('dispatch_ms','dispatch_queue_ms','dispatch_quote_age_ms','dispatch_quote_alignment_ms'):
            if key in receipt: o[key]=receipt[key]
        if 'dispatch_quote_age_ms' in receipt:
            self._latency(o['action']+'_dispatch_quote_age_ms',receipt['dispatch_quote_age_ms'])
        if 'dispatch_quote_alignment_ms' in receipt:
            self._latency(o['action']+'_dispatch_quote_alignment_ms',receipt['dispatch_quote_alignment_ms'])
        if 'request_ms' in receipt:
            result['request_ms']=receipt['request_ms']
            self._latency(o['leg']+'_'+o['action']+'_request_ms', result['request_ms'])
        result['response_received_ms']=receipt['response_received_ms']
        if result.get('status')=='done' and float(result.get('qty',0))>0:
            result['fill_time_ms']=receipt['response_received_ms']
        if result.get('status')!='done':
            now_ms=receipt['response_received_ms']
            o['reconcile']={'attempts':0,'next_ms':now_ms+100,'started_ms':now_ms,
                            'cancel_sent':False}
            self._schedule_confirmation(o)
        o['initial_result']={**initial_evidence,**({'request_ms':result['request_ms']} if 'request_ms' in result else {}),
                             'response_received_ms':result['response_received_ms'],'valid':valid}
        o['result']=result
        journal_started=time.monotonic() if latency is not None else 0
        self.save('order_result',{'id':o['id'],'result':result})
        self._receipt_progress(g,o)
        if latency is not None: latency.record('result_journal_ms',(time.monotonic()-journal_started)*1000)
        if (o['action']=='close' and (o['leg']=='mt5' or o.get('platform')=='mt5') and valid and result.get('status')=='unknown'
                and result.get('retcode')==10009 and result.get('ack_price')==0
                and result.get('ack_volume')==o['requested']/g['contract'] and result.get('ticket')
                and isinstance(result.get('confirmation'),dict) and result['confirmation'].get('stage')=='order_pending'
                and result.get('qty')==0 and g.get('status')=='closing' and self.state['enabled']):
            self._close_confirmation_deadlines[o['id']]=receipt['received_monotonic']+self.CLOSE_CONFIRM_GRACE_MS/1000

    @staticmethod
    def _price_only_full_fill(o):
        initial=o.get('initial_result',{})
        return (o.get('leg')=='binance' and initial.get('raw_status')=='FILLED'
                and initial.get('status')=='done' and initial.get('valid') is False
                and initial.get('validation_issues')==['nonpositive_fill_price']
                and initial.get('qty')==o.get('requested') and initial.get('price')==0
                and bool(o.get('result',{}).get('ticket')))

    def _begin_execution(self, g, action, q=None, started=None, started_ms=None):
        q=direction_quote(q,g)
        key='execution_'+action
        if q and q.get('index_stats'):
            g.setdefault('index_'+action,dict(q['index_stats']))
        if key in g: return
        g[key]={'started_ms':stamp() if started_ms is None else started_ms}
        if q:
            g[key].update(signal_time_ms=q.get('time_ms'),signal_spread=q.get('entry' if action=='open' else 'exit'))
        origin=time.monotonic() if started is None else started
        self._execution_timers[(g['id'],action)]=origin
        published=q.get('_published_monotonic') if q else None
        if isinstance(published,(int,float)) and not isinstance(published,bool) and math.isfinite(published) and 0<=published<=origin:
            elapsed=round((origin-published)*1000,3)
            g[key]['quote_to_execution_ms']=elapsed
            self._latency(action+'_quote_to_execution_ms',elapsed)

    def _complete_execution(self, g, action):
        timing=g.get('execution_'+action)
        started=self._execution_timers.pop((g['id'],action),None)
        if timing is not None:
            timing['confirmed_ms']=stamp()
            # A restart cannot reconstruct a monotonic timer. Never invent latency.
            timing['elapsed_ms']=round((time.monotonic()-started)*1000,3) if started is not None else None
            if timing['elapsed_ms'] is not None: self._latency('pair_'+action+'_ms', timing['elapsed_ms'])

    def _record_spread(self, g, action, signal=None):
        rows=[o for o in self.state['orders'] if o['group']==g['id'] and o['action']==action
              and o.get('result',{}).get('qty',0)>0]
        b=[o for o in rows if o['leg']=='binance'];m=[o for o in rows if o['leg']=='mt5']
        if not b or not m: return None
        bqty=sum(float(o['result']['qty']) for o in b);mqty=sum(float(o['result']['qty']) for o in m)
        if bqty<=0 or mqty<=0: return None
        bprice=sum(float(o['result']['qty'])*float(o['result']['price']) for o in b)/bqty
        mprice=sum(float(o['result']['qty'])*float(o['result']['price']) for o in m)/mqty
        fx=sum(float(o.get('fx',g['costs']['usdt_usd']))*float(o['result']['qty']) for o in b)/bqty
        actual=bprice*fx-g.get('index_factor',1)*mprice
        if reverse_pair(g): actual=-actual
        if signal is None:
            signal=next((o.get('signal_spread') for o in rows if o.get('signal_spread') is not None),None)
        for o in rows:
            if 'reference' in o and 'slippage' in o:
                sell=order_sells(g,o['leg'],o['action'])
                adverse=(o['reference']-o['result']['price']) if sell else (o['result']['price']-o['reference'])
                o['adverse_slippage']=adverse
                o['slippage_exceeded']=adverse>o['slippage']+1e-8
            if signal is not None: o['signal_spread']=signal
            o['actual_spread']=actual
            o['spread_slippage']=actual-signal if signal is not None else None
        return actual

    def mt5_tickets(self, g):
        result={}
        for o in self.state['orders']:
            if o['group']!=g['id'] or o['leg']!='mt5': continue
            ticket=str(o.get('position') or o.get('result',{}).get('position') or '')
            result[ticket]=result.get(ticket,0)+(1 if o['action']=='open' else -1)*o.get('result',{}).get('qty',0)
        return result

    @staticmethod
    def result_valid(r, requested):
        import math
        if not isinstance(r,dict): return False
        try:
            qty=float(r.get('qty',0));price=float(r.get('price',0))
            return (isinstance(r,dict) and r.get('status') in ('done','pending','unknown') and
                    math.isfinite(qty) and 0<=qty<=requested+1e-7 and
                    math.isfinite(price) and (qty==0 or price>0))
        except (ValueError,TypeError): return False

    def _old_unknown_delay(self, g, o, now_ms):
        """Only slow zero-fill unknown groups; known exposure and live entries stay fast."""
        if o['result'].get('status')!='unknown' or o['result'].get('qty',0)>0 or self._price_only_full_fill(o):
            return 0
        if any(qty>1e-8 for qty in self.amounts(g).values()): return 0
        deadline=self._entry_deadline(g)
        if deadline is not None and deadline>time.monotonic(): return 0
        started=o.get('reconcile',{}).get('started_ms',o.get('created_ms',now_ms))
        age=max(0,now_ms-int(started))
        for minimum,delay in ((1800000,60000),(300000,30000),(60000,10000)):
            if age>=minimum: return delay
        return 0

    def _schedule_confirmation(self, order):
        retry=order['reconcile']
        due=retry.get('next_ms',0)
        if not retry.get('background') and 0<due<=retry.get('started_ms',0)+self.RECENT_RECONCILE_MS:
            self.reconcile_wakes[order['id']]=due
        else:
            self.reconcile_wakes.pop(order['id'],None)

    def resolve(self, g, force=False):
        now_ms=stamp()
        for o in self.uncertain(g):
            reconcile=o.setdefault('reconcile',{'attempts':0,'next_ms':now_ms,
                                                 'started_ms':now_ms,'cancel_sent':False})
            if force:
                reconcile['exhausted']=False
                reconcile['attempts']=0
                reconcile['next_ms']=now_ms
            if reconcile.get('background') and not self._old_unknown_delay(g,o,now_ms):
                reconcile.update(next_ms=now_ms,background=False)
            cached=None
            if o['leg']=='binance' and g.get('pair',{}).get('exchange')=='lighter':
                try:cached=self.broker.cached_terminal(o)
                except Exception:pass
                if (not isinstance(cached,dict) or cached.get('status')!='done' or
                        not self.result_valid(cached,o['requested']) or not cached.get('ticket') or
                        cached['qty']<o['result'].get('qty',0) or (o['result'].get('ticket') and
                        str(o['result']['ticket'])!=str(cached['ticket']))):cached=None
            due=int(reconcile.get('next_ms',0))
            if cached is None and now_ms < due:
                self._schedule_confirmation(o)
                continue
            if cached is None and not force and due>0 and not reconcile.get('background'):
                self._latency('confirmation_lag_ms',max(0,stamp()-due))
            confirmed_cancel=cached
            if cached is None and o['result'].get('status')=='pending':
                if not reconcile.get('cancel_sent'):
                    cancel_started=time.monotonic()
                    cancel={'time_ms':stamp()}
                    reconcile['cancel_attempts']=int(reconcile.get('cancel_attempts',0))+1
                    try:
                        reply=self.broker.cancel(o)
                        cancel.update(returned=True,result=result_evidence(reply) if isinstance(reply,dict) else {})
                        if (isinstance(reply,dict) and reply.get('cancel_terminal_verified') is True
                                and reply.get('status')=='done' and self.result_valid(reply,o['requested'])
                                and reply.get('ticket') and reply.get('qty',0)>=max(o['result'].get('qty',0),
                                    o['initial_result']['qty'] if self._price_only_full_fill(o) else 0)
                                and (not o['result'].get('ticket') or str(o['result']['ticket'])==str(reply.get('ticket')))):
                            confirmed_cancel=dict(reply)
                            confirmed_cancel.pop('cancel_terminal_verified',None)
                            confirmed_cancel['confirmation_source']='cancel_terminal'
                        reconcile['cancel_sent']=True
                    except Exception as exc:
                        cancel.update(returned=False,result=result_evidence(dict(error=True,
                            error_code=getattr(exc,'code',None),error_kind=getattr(exc,'kind',None),
                            http_status=getattr(exc,'http_status',None))))
                    cancel['elapsed_ms']=round((time.monotonic()-cancel_started)*1000)
                    reconcile['last_cancel']=cancel
                    reconcile.setdefault('first_cancel',copy.deepcopy(cancel))
            reconcile['attempts']=int(reconcile.get('attempts',0))+1
            query_order=copy.deepcopy(o)
            old_delay=self._old_unknown_delay(g,o,now_ms)
            query_order['reconcile_background']=bool(old_delay and not force)
            deadline=self._entry_deadline(g)
            query_order['query_timeout_ms']=self.QUERY_TIMEOUT_MS
            if deadline is not None:
                remaining=deadline-time.monotonic()
                if remaining>0:
                    query_order['query_timeout_ms']=max(1,min(self.QUERY_TIMEOUT_MS,int(remaining*1000)))
            query_budget=query_order['query_timeout_ms']
            query_started=time.monotonic()
            try:
                r=confirmed_cancel if confirmed_cancel is not None else self.broker.query(query_order)
            except Exception as exc:
                r={'status':'unknown','qty':0,'price':0,'error':str(exc)}
            shape_valid=self.result_valid(r,o['requested'])
            minimum=o['result'].get('qty',0)
            if self._price_only_full_fill(o): minimum=max(minimum,o['initial_result']['qty'])
            valid=shape_valid and r.get('qty',0)>=minimum
            ticket_mismatch=(isinstance(r,dict) and o['leg']=='binance'
                             and o['result'].get('ticket') and r.get('ticket')
                             and str(o['result']['ticket'])!=str(r['ticket']))
            valid=valid and not ticket_mismatch
            query_ms=round((time.monotonic()-query_started)*1000)
            self._latency('confirmation_query_ms', query_ms)
            evidence=result_evidence(r)
            evidence['valid']=valid
            if not shape_valid:
                evidence.update(error_code='INVALID_RESPONSE',error_kind='invalid_response')
                evidence['validation_issues']=validation_issues(r,o['requested'])
            elif not valid: evidence['validation_issues']=['identity_mismatch' if ticket_mismatch else 'quantity_regressed']
            previous_code=reconcile.get('last_query',{}).get('error_code')
            checked_ms=stamp()
            reconcile['last_query']={**evidence,'time_ms':checked_ms,'query_ms':query_ms,'query_timeout_ms':query_budget}
            # The local read budget can run out between the history and active
            # order requests. This is not a new observation of the order.
            deferred=(old_delay and valid and o['leg']=='binance' and o['action']=='open'
                      and r.get('status')=='unknown' and r.get('error_code')=='LIGHTER_RATE_LIMIT'
                      and r.get('qty')==0 and r.get('price')==0)
            fresh_empty=0<=checked_ms-reconcile.get('last_empty_ms',0)<=180000
            if not fresh_empty:
                for key in ('empty_lookups','first_empty_ms','last_empty_ms'):reconcile.pop(key,None)
            if valid and r.get('status')=='unknown' and r.get('error_code')=='ORDER_LOOKUP_EMPTY':
                reconcile['empty_lookups']=int(reconcile.get('empty_lookups',0))+1
                reconcile.setdefault('first_empty_ms',checked_ms)
                reconcile['last_empty_ms']=checked_ms
            elif not deferred:
                for key in ('empty_lookups','first_empty_ms','last_empty_ms'):reconcile.pop(key,None)
            if valid:
                merged={**o['result'],**r}
                if 'retry_after_ms' not in r:merged.pop('retry_after_ms',None)
                if r.get('status')=='done' and not r.get('error'):
                    for key in ('error','error_code','error_kind'): merged.pop(key,None)
                # A later query confirms the fill but cannot reconstruct the
                # broker's original execution timestamp. Keep this separate
                # from fill_time_ms so the UI never presents it as latency.
                if r.get('status')=='done' and float(r.get('qty',0))>0 and not merged.get('fill_time_ms'):
                    merged['reconcile_time_ms']=stamp()
                o['result']=merged
                if r.get('status')=='done':
                    self._close_confirmation_deadlines.pop(o['id'],None)
                    self._reconcile_notices.pop(o['id'],None)
                    self.reconcile_wakes.pop(o['id'],None)
                    self.save('order_reconciled',{'id':o['id'],'result':merged,
                              'attempt':reconcile['attempts'],'query_ms':query_ms,'query_timeout_ms':query_budget})
                    self._receipt_progress(g,o)
                    continue
            # Keep pending/unknown results unresolved.  In particular, a
            # transient "order not found" immediately after a timed-out POST
            # is not proof that the order was rejected.
            data={'id':o['id'],'attempt':reconcile['attempts'],
                  'query_ms':query_ms,
                  'query_timeout_ms':query_budget,'result':evidence,
                  'status':r.get('status','unknown') if isinstance(r,dict) else 'unknown'}
            if isinstance(r,dict) and r.get('error'): data['error']=str(r['error'])
            reconcile.setdefault('first_unconfirmed_query',{'time_ms':stamp(),**reconcile['last_query']})
            first_exhausted=not reconcile.get('exhausted') and reconcile['attempts']>=len(self.RECONCILE_DELAYS_MS)
            old_delay=self._old_unknown_delay(g,o,stamp())
            if old_delay or reconcile['attempts']>=len(self.RECONCILE_DELAYS_MS):
                reconcile['exhausted']=True
                # Attempt count must never invalidate an unexpired entry
                # deadline. A confirmed first fill may still be assessed for
                # completion; recent unknown orders need prompt bounded reads.
                recent=stamp()-reconcile['started_ms']<self.RECENT_RECONCILE_MS
                delay=old_delay or (500 if recent else 2000)
                # One early retry for a short budget gap, then regular backoff.
                if deferred and previous_code!='LIGHTER_RATE_LIMIT':delay=min(delay,10000)
                reconcile['interval_ms']=delay
                reconcile['background']=bool(old_delay)
                reconcile['next_ms']=stamp()+delay
                kind='order_reconcile_exhausted'
            else:
                reconcile['next_ms']=max(stamp()+100,reconcile['started_ms']+
                    self.RECONCILE_DELAYS_MS[reconcile['attempts']])
                kind='order_reconcile_retry'
                reconcile['interval_ms']=max(0,reconcile['next_ms']-stamp())
                reconcile['background']=False
            retry_after=r.get('retry_after_ms',0) if isinstance(r,dict) else 0
            if old_delay and isinstance(retry_after,(int,float)) and not isinstance(retry_after,bool) and math.isfinite(retry_after) and retry_after>0:
                reconcile['next_ms']=max(reconcile['next_ms'],stamp()+min(60000,retry_after)+100)
                reconcile['interval_ms']=max(reconcile['interval_ms'],reconcile['next_ms']-stamp())
            self._schedule_confirmation(o)
            # Stable unknown reads need no synchronous journal commit every
            # two seconds. Persist all fill/identity/stage changes immediately,
            # plus a periodic heartbeat; intent/result durability is unchanged.
            identity=tuple(str(o['result'].get(k,'')) for k in ('ticket','deal','position','position_identifier'))
            cancel=reconcile.get('last_cancel',{})
            stable_evidence={k:v for k,v in evidence.items() if k not in ('timings','request_ms','retry_after_ms')}
            signature=(stable_evidence,identity,cancel.get('returned'),cancel.get('result'),bool(old_delay))
            previous=self._reconcile_notices.get(o['id'])
            checked=time.monotonic()
            if (force or first_exhausted or previous is None or previous[0]!=signature or
                    (checked-previous[1])*1000>=self.RECONCILE_LOG_INTERVAL_MS):
                self._reconcile_notices[o['id']]=(copy.deepcopy(signature),checked)
                self.save(kind,data)
        if self.uncertain(g):
            if self._waiting_second_confirmation(g) or self._waiting_close_confirmation(g): return False
            reason='订单状态未知，禁止重发；正在分层查询成交和持仓'
            # Background position checks may update alarm text every scan.
            # Do not turn that into a new pause/time stamp on every scan.
            if self.state.get('enabled') or not self.state.get('last_pause'): self.pause(reason,keep_entry=True)
            return False
        return True

    def valuation(self, g, q):
        if g.get('pair',{}).get('type')=='mt5_mt5': return native_valuation(self,g,q)
        orders=self.group_orders(g)
        c=g['costs'];fx=q.get('usdt_usd',c['usdt_usd']);fees=0
        if g.get('status')=='closed':
            # Freeze historical PnL conversion, including when fees arrive later.
            closes=[o for o in orders if o['leg']=='binance'
                    and o['action']=='close' and o.get('result',{}).get('qty',0)>0]
            total=sum(o['result']['qty'] for o in closes)
            historical=sum(o['result']['qty']*o.get('fx',c['usdt_usd']) for o in closes)/total if total else c['usdt_usd']
            fx=g.get('valuation_fx',historical)
        pnl=dict(binance=0.,mt5=0.)
        mt5_rates={action:fee_rate(g,'mt5',action) for action in ('open','close')}
        fee_base=dict(binance=0.,mt5=0.);fee_flags=[]
        owned=self.amounts(g,orders)
        for o in orders:
            r=o.get('result',{});qty=r.get('qty',0);price=r.get('price',0)
            sign=1 if order_sells(g,o['leg'],o['action']) else -1
            order_fx=o.get('fx',g['costs']['usdt_usd'])
            pnl[o['leg']]+=sign*qty*price
            fee=r.get('fee', qty*price*c['binance_taker_percent']/100 if o['leg']=='binance' else qty/g['contract']*mt5_rates[o['action']])*(order_fx if o['leg']=='binance' else 1)
            fees+=fee
            fee_base[o['leg']]+=max(0,fee)
            if qty>0: fee_flags.append(r.get('fee_verified') is True)
        for leg in pnl:
            short=position_side(g,leg)==1
            if owned[leg]: pnl[leg]+=(-1 if short else 1)*owned[leg]*q[leg]['ask' if short else 'bid']
        # Linear USDT futures settle the price difference in USDT. Convert
        # that PnL once, rather than converting both full contract notionals.
        gross=pnl['binance']*fx+pnl['mt5']
        exit_fee_binance=(owned['binance']*q['binance']['bid' if reverse_pair(g) else 'ask']*fx*c['binance_taker_percent']/100 if owned['binance'] else 0)
        exit_fee_mt5=owned['mt5']/g['contract']*mt5_rates['close']
        exit_fee=exit_fee_binance+exit_fee_mt5
        days=max(0,(g.get('closed_ms',stamp())-g['opened_ms'])/86400000)
        if g['mode']!='paper':
            verified=g.get('costs_verified',False)
            checks=g.get('cost_checks',{})
            mt5_swap=g.get('mt5_swap_usd',0) if verified or checks.get('mt5_fees')=='verified' else g.get('live_mt5_swap_usd',0)
            funding=g.get('binance_funding_usd',0) if verified or checks.get('binance_funding')=='verified' else g.get('live_binance_funding_usd',0)
        else:
            verified=False
            mt5_swap=-g['lots']*c['mt5_swap_per_lot_day']*days
            funding=(-1 if reverse_pair(g) else 1)*g['qty']*g.get('open_binance',0)*fx*c['paper_funding_percent_day']/100*days
        carry=mt5_swap+funding
        if g.get('imported'):
            fees+=g['history_fees_usd']
            funding+=g['history_funding_usd']
            carry=mt5_swap+funding
        # User-declared cashback is an estimate, independent of verified
        # platform commissions. Never rebate funding, Swap or negative fees.
        rebate_binance=(fee_base['binance']+max(0,exit_fee_binance))*c.get('binance_rebate_percent',0)/100
        rebate_mt5=(fee_base['mt5']+max(0,exit_fee_mt5))*c.get('mt5_rebate_percent',0)/100
        rebate=rebate_binance+rebate_mt5
        before_rebate=gross-fees-exit_fee+carry
        flat=max(owned.values())<1e-8
        return dict(pnl_schema_version=2,binance_pnl_usdt=round(pnl['binance'],8),mt5_pnl_usd=round(pnl['mt5'],8),valuation_fx=fx,
                    gross=round(gross,8),fees=round(fees,8),estimated_exit_fee=round(exit_fee,8),
                    estimated_exit_fee_binance=round(exit_fee_binance,8),estimated_exit_fee_mt5=round(exit_fee_mt5,8),
                    mt5_swap=round(mt5_swap,8),binance_funding=round(funding,8),carry=round(carry,8),
                    net_before_rebate=round(before_rebate,8),estimated_rebate=round(rebate,8),
                    estimated_rebate_binance=round(rebate_binance,8),estimated_rebate_mt5=round(rebate_mt5,8),
                    rebate_fee_base_binance=round(fee_base['binance'],8),rebate_fee_base_mt5=round(fee_base['mt5'],8),
                    net=round(before_rebate+rebate,8),remaining=owned,
                    costs_verified=verified,
                    fees_verified=verified or (g['mode']=='live' and not g.get('imported') and bool(fee_flags) and all(fee_flags)),
                    estimated=not flat or rebate>0 or (g['mode']!='paper' and not verified))

    def _finish_open(self, c, p, g, q, threshold=None):
        """Continue the second leg after the first leg is confirmed.

        This is also used when a timed-out first-leg response is reconciled a
        moment later. Both the normal window and optional recovery grace are
        anchored to the original start; neither is reset by a new quote.
        """
        if g.get('entry_dispatch')=='parallel':
            orders=[o for o in self.state['orders'] if o['group']==g['id'] and o['action']=='open']
            if len(orders)!=2 or {o['leg'] for o in orders}!={'binance','mt5'}:
                g.update(status='attention',reason='并发开仓意图不完整，须核验原订单；禁止补发开仓')
                self.pause(g['reason']);return True
            if self.uncertain(g):
                if self._waiting_second_confirmation(g):return True
                g['reason']='并发开仓回报待核验；保留原订单查询，禁止重复下单'
                if self.state['enabled']: self.pause(g['reason'],keep_entry=True)
                return True
        first_leg=g.get('first_leg') or ('binance' if c.get('execution',{}).get('entry_leg','binance')=='binance' else 'mt5')
        second_leg=g.get('second_leg') or ('mt5' if first_leg=='binance' else 'binance')
        first_label=('MT5 '+('卖出' if order_sells(g,first_leg,'open') else '买入')+'腿') if native_pair(c) else ('币安' if first_leg=='binance' else 'MT5')
        first=next((o for o in self.state['orders']
                    if o['group']==g['id'] and o['leg']==first_leg and o['action']=='open'),None)
        if first is None: return False
        result=first['result']
        if result.get('status')!='done': return False
        if abs(result.get('qty',0)-index_hedge.target(g,first_leg))>1e-8:
            g['status']='unwinding';g['reason']=f'{first_label} 开仓拒单或部分成交，正在保护性平仓';self.pause(g['reason'])
            self.close_group(g,q);return True
        # Submit the second leg only once. A later pass may finalize its
        # verified original fill, but must never create a duplicate order.
        existing=next((o for o in self.state['orders']
                       if o['group']==g['id'] and o['leg']==second_leg and o['action']=='open'),None)
        both_filled=(existing and existing['result'].get('status')=='done'
                     and abs(existing['result'].get('qty',0)-index_hedge.target(g,second_leg))<1e-8)
        completed_pair=both_filled and (self._completion_enabled(g) or g.get('entry_dispatch')=='parallel')
        if not completed_pair and self._entry_expired(g):
            if self._completion_enabled(g):self._abort_completion(g,q,self._completion_end_code(g))
            else:
                g['status']='unwinding';g['reason']='第一腿成交后超出敞口期限或报价过期，正在保护性平仓';self.pause(g['reason'])
                self.close_group(g,q)
            return True
        second=existing
        if second is None:
            if self._completion_enabled(g) and (g.get('external_attention') or g.get('liquidation_recovery')
                    or any(o['group']==g['id'] and o['action']=='close' for o in self.state['orders'])):
                self._abort_completion(g,q,'COMPLETION_INTERRUPTED');return True
            second_q=q
            provider=getattr(self,'quote_provider',None)
            if provider:
                quote_started=time.monotonic()
                try:
                    try: second_q=provider(g) if g.get('pair',{}).get('endpoints') else provider()
                    finally: self._latency('second_leg_quote_ms',(time.monotonic()-quote_started)*1000)
                except Exception as exc:
                    if self._completion_enabled(g):self._abort_completion(g,q,'COMPLETION_QUOTE');return True
                    g['status']='unwinding';g['reason']='第二腿前无法取得新报价，正在保护性平仓：'+str(exc);self.pause(g['reason']);self.close_group(g,q);return True
            if self._completion_enabled(g):
                if self._entry_expired(g):self._abort_completion(g,second_q,self._completion_end_code(g));return True
                if not valid_group_quote(second_q,g['key'],g['parameters']):
                    self._abort_completion(g,second_q,'COMPLETION_QUOTE');return True
                book=None
                if second_leg=='binance' and self._uses_depth(g):
                    provider=getattr(self,'depth_provider',None)
                    try:book=provider() if provider else None
                    except Exception:pass
                decision=assess_completion(g,first,second_q,stamp(),book)
                self._completion_decision(g,decision)
                if not decision['ready']:
                    self._abort_completion(g,second_q,decision['code']);return True
                if decision.get('depth'):g['liquidity_open']=decision['depth']
                if self._entry_expired(g):self._abort_completion(g,second_q,self._completion_end_code(g));return True
            elif self._entry_expired(g) or not valid_quote(second_q,c):
                g['status']='unwinding';g['reason']='第一腿成交后报价过期或超出敞口期限，正在保护性平仓';self.pause(g['reason']);self.close_group(g,second_q);return True
            second=self.order(g,second_leg,'open',index_hedge.target(g,second_leg),second_q)
        # Keep the normal 100 ms reconciliation backoff and original deadline.
        # No sleep, resubmission, additional write or relaxed fill validation.
        if second['result']['status']!='done' and self._waiting_second_confirmation(g): return True
        self._entry_deadlines.pop(g['id'],None)
        if second['result']['status']=='done' and abs(second['result']['qty']-index_hedge.target(g,second_leg))<1e-8:
            actual=self._record_spread(g,'open',g.get('entry_signal',g['entry']))
            if actual is None:
                # Both legs reported full fills, but the pair basis could not
                # be reconstructed. Keep the hedge untouched and require a
                # reconciliation instead of churning fees with a blind close.
                g['status']='attention';g['reason']='两边已成交但无法计算实际价差，请对账核验';self.pause(g['reason']);return True
            g['status']='open';g['open_binance']=(first if first_leg=='binance' else second)['result']['price']
            if g.get('entry_dispatch')=='parallel':g['reason']=''
            g['entry_signal']=g.get('entry_signal',g['entry']);g['entry']=actual
            self._complete_execution(g,'open')
            if threshold is None: threshold=g.get('entry_threshold',g['parameters']['entry_spread_usd'])
            signal=g['entry_signal']
            spread_slippage=actual-signal
            if self._completion_enabled(g):
                g.setdefault('entry_completion',{}).update(actual_spread=actual,actual_adverse_usd=signal-actual)
            guard_enabled=g['parameters'].get('entry_spread_guard_enabled') is True
            guard_limit=g['parameters'].get('entry_spread_slippage_usd',g['parameters'].get('max_slippage_usd',0))
            try:
                guard_limit=float(guard_limit)
            except (TypeError,ValueError):
                guard_enabled=False;guard_limit=0.
            if (guard_enabled and math.isfinite(guard_limit)
                    and guard_limit>=0 and spread_slippage < -guard_limit-1e-8):
                reason=(f'组合成交价差滑移超限：触发 {signal:.6f}，实际 {actual:.6f}，'
                        f'偏移 {spread_slippage:.6f}，允许恶化 {guard_limit:.6f}；'
                        '已暂停新开仓并使用保护滑点平仓')
                g['entry_spread_guard']=dict(enabled=True,signal=signal,entry_threshold=threshold,actual=actual,
                                             slippage=spread_slippage,limit=guard_limit,time_ms=stamp(),
                                             action='pause_and_protective_close')
                g['execution_warning']=reason
                g['status']='unwinding';g['reason']=reason
                self.pause(reason)
                self.save('entry_spread_guard_triggered',{'group':g['id'],'reason':reason,
                          **g['entry_spread_guard']})
                self.close_group(g,q)
                return True
            if (self._completion_enabled(g) and
                    actual < signal-g['parameters']['entry_completion_slippage_usd']-1e-8):
                self._abort_completion(g,q,'COMPLETION_PRICE');return True
            if actual < threshold and g.get('entry_source')!='manual':
                g['execution_warning']=f'实际成交价差 {actual:.6f} 低于触发阈值 {threshold:.6f}，按实际开仓价差管理；未反向平仓'
            self.save('group_opened',{'group':g['id'],'entry':g['entry']})
            if not self.state['enabled']:
                self.state['alarm']='双边开仓已确认；新开仓仍暂停，核对后可手动启动'
                self.save('entry_recovered',{'group':g['id'],'reason':self.state['alarm']})
        else:
            error=str(second.get('result',{}).get('error') or '')
            suffix='：'+error if error else ''
            second_label=('MT5 '+('卖出' if order_sells(g,second_leg,'open') else '买入')+'腿') if native_pair(c) else ('币安' if second_leg=='binance' else 'MT5')
            g['status']='unwinding';g['reason']=f'{second_label} 拒单、部分成交或状态未知，正在保护性平仓'+suffix;self.pause(g['reason'])
            self.close_group(g,q)
        return True

    @staticmethod
    def _parallel_entry(c):
        mode=c['execution'].get('entry_dispatch','auto')
        if mode=='serial': return False
        if not native_pair(c): return mode=='parallel'
        if mode not in ('auto','parallel'): return False
        endpoints=c.get('pair',{}).get('endpoints',{})
        if set(endpoints)!={'binance','mt5'}: return False
        a,b=(endpoints[leg] for leg in ('binance','mt5'))
        return bool(a.get('id') and b.get('id') and a['id']!=b['id']
                    and a.get('terminal_path') and b.get('terminal_path')
                    and normalize_path(a['terminal_path'])!=normalize_path(b['terminal_path']))

    def _commit_open(self,g,orders,previous_open_ms):
        """The group and every immediately dispatchable intent form one durable unit."""
        self.state['orders'].extend(orders)
        try:
            self.store.commit_many(self.state,[('group_opening',{'group':g['id'],'dispatch_mode':g['entry_dispatch']}),
                *[('order_intent',self._intent_data(o)) for o in orders]])
        except Exception:
            del self.state['orders'][-len(orders):]
            self.state['groups'].remove(g);self.state['last_open_ms']=previous_open_ms
            self._entry_deadlines.pop(g['id'],None);self._execution_timers.pop((g['id'],'open'),None)
            self.state.update(enabled=False,alarm='开仓意图保存失败，两腿均未发送；请检查数据磁盘')
            self._progress('journal_failed',g,action='open')
            raise

    def _parallel_open(self, c, p, g, q, previous_open_ms):
        orders=[self._prepare_order(g,leg,'open',index_hedge.target(g,leg),q) for leg in ('binance','mt5')]
        for o in orders: o['dispatch_mode']='parallel'
        journal_started=time.monotonic()
        self._commit_open(g,orders,previous_open_ms)
        ready=time.monotonic()
        for o in orders:
            o['intent_journal_ms']=round((ready-journal_started)*1000,3)
            self._latency('intent_journal_ms',o['intent_journal_ms'])
        limits={**g['parameters'],'max_quote_age_ms':min(250,g['parameters']['max_quote_age_ms'])}
        can_start=lambda:(time.monotonic()<self._entry_deadlines[g['id']]
                          and valid_group_quote(q,g['key'],limits))
        # No platform reads or state/journal writes run before the common gate.
        wires=copy.deepcopy(orders)
        if g.get('pair',{}).get('exchange')=='lighter':
            for wire in wires:wire['_submit_deadline_monotonic']=self._entry_deadlines[g['id']]
        for index,receipt in dispatch_pair(self.broker,wires,ready,executor=getattr(self,'dispatch_pool',None),
                clock_ms=stamp,can_start=can_start,action='open',on_dispatch=lambda o:self._progress('dispatch',g,o,journal_ms=o['intent_journal_ms'])):
            self._accept_order_result(g,orders[index],receipt)
        local={o['result'].get('error_code') for o in orders}
        if local <= {'DISPATCH_NOT_STARTED','STALE_EXECUTION_QUOTE'} and all(o['result'].get('submitted') is False and o['result'].get('status')=='done'
               and o['result'].get('qty')==0 for o in orders):
            startup_failed='DISPATCH_NOT_STARTED' in local
            reason=('并发开仓线程创建失败，两腿均未发送；检查后手动启动' if startup_failed else
                    '并发派发前报价过期或敞口预算已用完，两腿均未发送；等待下一次机会')
            g.update(status='closed',closed_ms=stamp(),entry_skipped=True,reason=reason)
            g['valuation']=self.valuation(g,q)
            self._entry_deadlines.pop(g['id'],None);self._execution_timers.pop((g['id'],'open'),None)
            self.save('entry_skipped',{'group':g['id'],'reason':reason})
            if startup_failed:self.pause(reason)
            return
        # Read missing-price confirmations only after BOTH submit calls return.
        # Unknown submissions keep their original IDs and normal query backoff.
        for o in orders:
            if self._price_only_full_fill(o):o['reconcile']['next_ms']=stamp()
        if any(self._price_only_full_fill(o) for o in orders):self.resolve(g)
        self._finish_open(c,p,g,q)

    def open(self, c, p, q, grid_index=0, min_entry_spread=None, direction='forward', *, source='auto', request_id=None):
        now=stamp()
        self._last_entry_block=None
        mode=index_hedge.lot_mode(c)
        if p.get('conversion') and native_points.stale(q.get('conversion'), now):
            self._last_entry_block='MT5 外币点值试算已过期，等待后台刷新'
            self.observe_entry(c,q,'PREFLIGHT_BLOCKED',direction=direction,stage='preflight')
            return
        if mode!='equal' or p.get('leg_lots'):
            sizes=p.get('leg_lots',{})
            if (mode!=p.get('pair_lot_mode') or p.get('index_factor')!=index_hedge.factor(c)
                    or sizes.get('binance')!=c['strategy']['mt5_lots'] or q.get('key')!=pair_key(c)
                    or (mode=='manual' and sizes.get('mt5')!=c['strategy']['pair_lots_b'])):
                raise ValueError('双腿手数或配比已变化，请重新连接核验')
        if index_hedge.enabled(c):
            self._last_entry_block=index_hedge.blocked(index_hedge.risk(self,c,q['key'],now,q))
            if self._last_entry_block: return
        entry_started=time.monotonic()
        if direction not in ('forward','reverse'):
            raise ValueError('开仓方向与当前组合不符')
        q=direction_quote(q,{'pair':c.get('pair',{}),'direction':direction})
        threshold=min_entry_spread if min_entry_spread is not None else (-c['strategy'].get('entry_lower_usd',-5) if direction=='reverse' else c['strategy']['entry_spread_usd'])
        guard=getattr(self, 'entry_preflight', None)
        if guard and not guard(q, threshold):
            detail=getattr(self, 'entry_preflight_detail', {})
            self._last_entry_block=detail.get('reason') or self.state.get('alarm') or '开仓预检未通过'
            self.observe_entry(c,q,detail.get('reason_code') or 'PREFLIGHT_BLOCKED',direction=direction,stage='preflight',threshold=-threshold if direction=='reverse' else threshold)
            data={'threshold':threshold, 'reason':detail.get('reason') or self.state.get('alarm') or '等待开仓预检通过',
                  'state':detail.get('state','waiting')}
            previous=getattr(self, '_preflight_log', None)
            checked=time.monotonic()
            if previous is None or previous[0]!=data or checked-previous[1]>=15:
                self.save('entry_preflight_blocked', data)
                self._preflight_log=(data,checked)
            return
        preflight_done=time.monotonic()
        self._preflight_log=None
        depth_group=dict(pair=pair_info(c),direction=direction,entry_source=source,parameters=c['strategy'],costs=c['costs'],contract=p['contract'],
                         symbol=c['symbol'],mt5_symbol=c['mt5']['symbol'],lots=p['lots'])
        attach_commission_reference(self,c,depth_group)
        depth=None
        if self._uses_depth(depth_group):
            depth=self._depth(depth_group,q,p['qty'],'open',threshold if source=='auto' else None)
            if not depth.get('ready'):
                self._last_entry_block=LIQUIDITY_LABELS.get(depth['code'],'盘口检查未通过')+'；本次未发送订单'
                self.observe_entry(c,q,depth['code'],direction=direction,stage='preflight',threshold=-threshold if direction=='reverse' else threshold,liquidity=depth)
                return
        depth_done=time.monotonic()
        self.observe_entry(c,q,'ENTRY_SUBMIT',direction=direction,stage='preflight',threshold=-threshold if direction=='reverse' else threshold,liquidity=depth)
        self.entry_confirmations.reset(pair_key(c))
        first_leg='binance' if c.get('execution',{}).get('entry_leg','binance')=='binance' else 'mt5'
        second_leg='mt5' if first_leg=='binance' else 'binance'
        parallel=self._parallel_entry(c)
        g=dict(id=uuid.uuid4().hex[:12],status='opening',opened_ms=now,qty=p['qty'],lots=p['lots'],contract=p['contract'],
            symbol=c['symbol'],mt5_symbol=c['mt5']['symbol'],mode=c['execution']['mode'],
            parameters=copy.deepcopy(c['strategy']),costs=copy.deepcopy(c['costs']),attempts=0,
            retry_limit=c['execution']['close_retry_limit'],entry=q['entry'],entry_signal=q['entry'],reason='',key=pair_key(c),
            first_leg=first_leg,second_leg=second_leg,entry_threshold=threshold,grid_index=int(grid_index),
            entry_dispatch='parallel' if parallel else 'serial')
        g.update(pair=pair_info(c),direction=direction,entry_source=source)
        if source=='manual':g['parameters']['grid_enabled']=False
        if request_id:g['manual_request_id']=request_id
        if depth:g['liquidity_open']=depth
        if native_pair(c):
            if p.get('leg_lots'):
                g.update(index_factor=p['index_factor'],leg_lots=dict(p['leg_lots']),pair_lot_mode=mode)
            if p.get('conversion'):
                g.update(conversion=copy.deepcopy(q['conversion']),leg_profit_currencies=dict(p['leg_profit_currencies']))
            g.update(leg_contracts=copy.deepcopy(p['leg_contracts']),quantity_unit='lot',direction=direction)
            if c.get('pair',{}).get('endpoints'): g['magic']=c['execution']['magic']
        attach_commission_reference(self,c,g)
        self._begin_execution(g,'open',q,entry_started,now)
        stages=dict(entry_preflight_ms=round((preflight_done-entry_started)*1000,3),
                    entry_depth_ms=round((depth_done-preflight_done)*1000,3),
                    entry_prepare_ms=round((time.monotonic()-depth_done)*1000,3))
        g['execution_open'].update(stages)
        for phase,value in stages.items():self._latency(phase,value)
        self._progress('prechecked',g,action='open',**stages)
        previous_open_ms=self.state['last_open_ms']
        self.state['groups'].append(g);self.state['last_open_ms']=now
        self._entry_deadlines[g['id']]=entry_started+c['strategy']['max_unhedged_ms']/1000
        if parallel:
            self._parallel_open(c,p,g,q,previous_open_ms);return
        first=self.order(g,first_leg,'open',index_hedge.target(g,first_leg),q,opening=True,previous_open_ms=previous_open_ms)
        result=first['result']
        # Only a local pre-submit block on the first leg can be skipped.
        # Exchange rejections, fills and uncertain submissions still pause.
        if (first_leg=='binance' and result.get('submitted') is False
            and result.get('status')=='done' and result.get('qty')==0
            and result.get('error_code') in ('DEPTH_INSUFFICIENT','DEPTH_CHECK_FAILED')
            and not self.uncertain(g) and max(self.amounts(g).values())<1e-8):
            g.update(status='closed',closed_ms=stamp(),entry_skipped=True,
                     reason=result.get('error','盘口预检未通过')+'；本次未下单，冷却后自动重新检查')
            g['valuation']=self.valuation(g,q)
            self.save('entry_skipped',{'group':g['id'],'reason':g['reason'],
                                      'code':result['error_code']})
            self._entry_deadlines.pop(g['id'],None)
            self._execution_timers.pop((g['id'],'open'),None)
            return
        if (result.get('status')!='done' and self._entry_in_progress(g)
                and self._price_only_full_fill(first)
                and time.monotonic()<self._entry_deadlines[g['id']]):
            # A terminal FILLED acknowledgement without a price is incomplete,
            # not permission to hedge. Try one read within the original entry
            # budget before pausing; never re-arm an already paused engine.
            first['reconcile']['next_ms']=stamp()
            if not self.resolve(g): return
            result=first['result']
        if result.get('status')!='done':
            label=('MT5 '+('卖出' if order_sells(g,first_leg,'open') else '买入')+'腿') if native_pair(c) else ('币安' if first_leg=='binance' else 'MT5')
            self.pause(f'{label} 开仓状态未知，进入分层对账',keep_entry=True);return
        self._finish_open(c,p,g,q,threshold)

    def request_close(self, group_id=None, reason='用户平仓'):
        self._interrupt_completions()
        self._close_confirmation_deadlines.clear()
        code=reason_code(reason)
        self.state['last_pause']={'time_ms':stamp(),'reason_code':code,'reason_label':REASON_LABELS[code],
                                  'enabled_before':bool(self.state.get('enabled')),'keep_entry':False}
        self.state['enabled']=False
        found=False
        for g in self.active():
            if group_id is None or g['id']==group_id:
                self._begin_execution(g,'close')
                if g['status']=='attention':
                    g['attempts']=0;g['close_attempts']={'binance':0,'mt5':0}
                # A manual close must not downgrade an ongoing protective
                # unwind to the tighter normal slippage budget.
                if g['status']!='unwinding': g.update(status='closing',reason=reason)
                found=True
        if group_id and not found: raise ValueError('未找到活动交易组')
        started=time.monotonic()
        self.save('close_requested',{'group':group_id,'reason':reason})
        elapsed=round((time.monotonic()-started)*1000,3)
        for g in self.active():
            if group_id is None or g['id']==group_id:
                g['execution_close']['request_journal_ms']=elapsed

    def finalize_flat(self, g, q):
        """Record a completed close once both broker legs report zero exposure."""
        q=direction_quote(q,g)
        if not q or g.get('status') not in ('closing','unwinding') or self.uncertain(g): return False
        if max(self.amounts(g).values())>=1e-8: return False
        actual=self._record_spread(g,'close',g.get('exit_signal',q.get('exit')))
        g.update(status='closed',closed_ms=stamp(),exit=actual if actual is not None else q.get('exit'))
        self._complete_execution(g,'close')
        self._execution_timers.pop((g['id'],'open'),None)
        g['valuation']=self.valuation(g,q)
        g['valuation_fx']=g['valuation']['valuation_fx']
        self.save('group_closed',{'group':g['id'],'net_estimate':g['valuation']['net']})
        return True

    def _close_quote(self, q):
        provider=getattr(self,'close_quote_provider',None)
        if provider:
            try: q=provider(q) if getattr(self,'multi_pair',False) else provider()
            except Exception: q=None
        return q

    def _close_order(self, g, leg, qty, q, refresh=True):
        if refresh: q=self._close_quote(q)
        if not valid_group_quote(q,g['key'],g['parameters']):
            self.state['alarm']='平仓等待有效新报价；成交查询继续，当前尚未双平'
            return
        counts=self._close_budget(g,(leg,))
        if counts is None: return
        counts[leg]=counts.get(leg,0)+1
        g['attempts']=max(counts.values())
        # The existing order-intent commit makes these counters durable before
        # the broker write. Waiting for quotes/history spends no retry budget.
        order=self.order(g,leg,'close',qty,q)
        if (order and order['result'].get('status')=='done'
                and order['result'].get('qty',0)<order['requested']-1e-8
                and abs(self.amounts(g)['mt5']-self.amounts(g)['binance']*index_hedge.ratio(g))>1e-8
                and self.state['enabled']):
            self.pause('单边平仓未完成，继续保护性减仓；新开仓仍暂停')
        return order

    def _close_budget(self, g, legs):
        counts=g.get('close_attempts')
        if counts is None:
            # Preserve exhausted legacy protection until an explicit manual
            # retry. Otherwise reconstruct actual writes, not old loop counts.
            if g['attempts']>=g['retry_limit']:
                self._halt_close(g,legs[0]);return
            counts={side:sum(o['group']==g['id'] and o['leg']==side and o['action']=='close'
                            and o.get('source')!='external'
                            for o in self.state['orders']) for side in ('binance','mt5')}
            g['close_attempts']=counts
        for leg in legs:
            if counts.get(leg,0)>=g['retry_limit']:
                self._halt_close(g,leg);return
        return counts

    def _parallel_close(self, g, qty, q, signal=None):
        # Only a matched, confirmed, program-owned pair reaches this path.
        # Complete both durable intents before either worker may call a broker.
        counts=self._close_budget(g,('mt5','binance'))
        if counts is None: return
        prepare_started=time.monotonic()
        sizes=self.amounts(g) if g.get('leg_lots') else {}
        orders=[self._prepare_order(g,leg,'close',sizes.get(leg,qty),q) for leg in ('mt5','binance')]
        g['execution_close']['close_prepare_ms']=round((time.monotonic()-prepare_started)*1000,3)
        previous=counts.copy();previous_attempts=g['attempts']
        batch=g['execution_close'].get('parallel_batches',0)+1
        g['execution_close']['parallel_batches']=batch
        for o in orders:
            counts[o['leg']]=counts.get(o['leg'],0)+1
            o.update(close_attempt=counts[o['leg']],dispatch_mode='parallel',close_batch=batch)
        g['attempts']=max(counts.values())
        journal_started=time.monotonic()
        self.state['orders'].extend(orders)
        try:
            batch_events=[('order_intent',self._intent_data(o)) for o in orders]
            if signal: batch_events.insert(0,('exit_signal',signal))
            self.store.commit_many(self.state,batch_events)
        except Exception:
            # No dispatch exists yet and the transaction rolled back. Do not
            # let the runtime persist imaginary unknown orders while pausing.
            del self.state['orders'][-len(orders):]
            g['close_attempts']=previous;g['attempts']=previous_attempts
            g['execution_close']['parallel_batches']=batch-1
            raise
        ready=time.monotonic()
        for o in orders:
            o['intent_journal_ms']=round((ready-journal_started)*1000,3)
            self._latency('intent_journal_ms',o['intent_journal_ms'])
        if not valid_group_quote(q,g['key'],g['parameters']):
            # Slow durable writes must not authorize a stale pair. No worker
            # has started; neither platform spends its actual request budget.
            g['close_attempts']=previous;g['attempts']=previous_attempts
            for o in orders: self._accept_order_result(g,o,not_dispatched('STALE_EXECUTION_QUOTE',clock_ms=stamp))
            self.state['alarm']='平仓意图保存后报价过期，等待有效新报价；本批未发送'
            self._observe_exit(g,q,'CLOSE_QUOTE_UNAVAILABLE')
            return
        dispatched=[];startup_failed=False;quote_expired=False
        for index,receipt in dispatch_pair(self.broker,[copy.deepcopy(o) for o in orders],ready,clock_ms=stamp,
                executor=getattr(self,'dispatch_pool',None),can_start=lambda:valid_group_quote(q,g['key'],g['parameters']),
                on_dispatch=lambda o:self._progress('dispatch',g,o,journal_ms=o['intent_journal_ms'])):
            if 'dispatch_monotonic' in receipt:
                dispatched.append(receipt['dispatch_monotonic'])
                if len(dispatched)==2:
                    gap=round(abs(dispatched[1]-dispatched[0])*1000,3)
                    g['execution_close']['last_dispatch_gap_ms']=gap
                    self._latency('close_dispatch_gap_ms',gap)
            code=receipt['result'].get('error_code') if isinstance(receipt['result'],dict) else None
            startup_failed |= code=='DISPATCH_NOT_STARTED'
            if code=='STALE_EXECUTION_QUOTE':
                quote_expired=True
                g['close_attempts']=previous;g['attempts']=previous_attempts
            self._accept_order_result(g,orders[index],receipt)
        if quote_expired:
            self.state['alarm']='平仓线程就绪时报价过期，等待有效新报价；本批未发送'
            self._observe_exit(g,q,'CLOSE_QUOTE_UNAVAILABLE');return
        if startup_failed:
            g.update(status='attention',reason='并发平仓调度失败，本批未发送；检查后重试平仓')
            self.pause(g['reason']);return
        # No original-order reads/cancels until both submit calls returned.
        # Missing-price confirmation keeps the original order and one bounded read.
        for o in orders:
            if self._price_only_full_fill(o): o['reconcile']['next_ms']=stamp()
        if self.uncertain(g): self.resolve(g)
        self._pause_parallel_residual(g)

    def _pause_parallel_residual(self, g):
        if (g.get('execution_close',{}).get('parallel_batches') and not self.uncertain(g)
                and abs(self.amounts(g)['mt5']-self.amounts(g)['binance']*index_hedge.ratio(g))>1e-8
                and self.state['enabled']):
            self.pause('单边平仓未完成，继续保护性减仓；新开仓仍暂停')

    def _halt_close(self, g, leg):
        remaining=self.amounts(g)
        g['status']='attention'
        g['close_halt']=dict(time_ms=stamp(),leg=leg,retry_limit=g['retry_limit'],
                            remaining_mt5=remaining['mt5'],remaining_binance=remaining['binance'])
        self.pause('减仓重试达到上限，仍有敞口；请检查账户后使用“重试平仓”')

    def _defer_profit(self,g,code,q,v,depth=None):
        decision=g.get('exit_decision',{})
        clock=self._execution_timers.get((g['id'],'close'))
        marker=dict(time_ms=g['execution_close']['started_ms'],code=code,
                    signal_spread=decision.get('signal_spread'),signal_net=decision.get('estimated_net'),
                    checked_ms=stamp(),min_net_profit=decision.get('min_net_profit'))
        if clock is not None: marker['recheck_ms']=round((time.monotonic()-clock)*1000,3)
        if g.get('reason')!='整篮子止盈':
            rules=g['parameters']
            marker['target_spread']=(g['entry']-rules['take_contraction_usd'] if rules['target_mode']=='contraction'
                                     else (-1 if reverse_pair(g) else 1)*rules['exit_spread_usd'])
        if not depth or depth.get('ready'):
            marker.update(recheck_spread=q['exit'],recheck_net=v['net'])
            if depth and g.get('reason')!='整篮子止盈':marker['buffered_net']=depth['estimated_net_after_depth']
        g['deferred_exits']=(g.get('deferred_exits',[])+[marker])[-32:]
        self._observe_exit(g,q,code,valuation=v,liquidity=depth)
        reason='止盈盘口或成本缓冲复查未通过，继续等待' if depth else '止盈报价已变化，继续持仓等待条件'
        g.update(status='open',reason=reason)
        self.exit_confirmations.reset(g['id'])
        for field in ('exit_signal','exit_decision','execution_close'):g.pop(field,None)
        self._execution_timers.pop((g['id'],'close'),None)
        self.save('exit_deferred',dict(group=g['id'],reason=reason,marker=marker,
                  signal_spread=q['exit'],estimated_net=v['net'],min_net_profit=g['parameters']['min_net_profit_usd'],
                  liquidity=liquidity_evidence(depth) if depth else {}))

    def close_group(self, g, q, signal=None):
        q=direction_quote(q,g)
        self._begin_execution(g,'close',q)
        if q and 'exit_signal' not in g: g['exit_signal']=q.get('exit')
        timing=g['execution_close']
        if 'signal_spread' not in timing and q:
            timing.update(signal_time_ms=q.get('time_ms'),signal_spread=q.get('exit'))
        # Status reads must precede account ownership checks: a delayed fill
        # changes the expected exposure that those checks compare against.
        if not self.resolve(g):
            self._observe_exit(g,q,'CLOSE_PENDING')
            return
        self._pause_parallel_residual(g)
        q=direction_quote(self._close_quote(q),g)
        if not valid_group_quote(q,g['key'],g['parameters']):
            if signal: self.save('exit_signal',signal)
            self.state['alarm']='平仓等待有效新报价；成交查询继续，当前尚未双平'
            self._observe_exit(g,q,'CLOSE_QUOTE_UNAVAILABLE')
            return
        if g.get('imported') and hasattr(self,'before_import_close'):
            if self.before_import_close() is False: return
            # Account reads can take longer than the quote budget. Wait for another tick.
            if any(stamp()-int(q[leg].get('observed_ms',q[leg].get('time_ms',0)))>g['parameters']['max_quote_age_ms'] for leg in ('binance','mt5')):
                self.state['alarm']='接管平仓核验完成时行情已过期，等待新报价'
                self._observe_exit(g,q,'CLOSE_QUOTE_UNAVAILABLE')
                return
        amounts=self.amounts(g)
        if max(amounts.values())<1e-8:
            self.finalize_flat(g,q);return
        if (self._uses_depth(g) and g.get('reason') in ('逐组止盈','整篮子止盈','接管篮子收窄并盈利')
                and not any(o['group']==g['id'] and o['action']=='close' and o.get('result',{}).get('qty',0)>0
                            for o in self.state['orders'])):
            other=[x for x in self.active() if x['id']!=g['id'] and x['key']==g['key'] and
                   (x['status']=='open' or (x['status']=='closing' and
                    x.get('reason') in ('逐组止盈','整篮子止盈','接管篮子收窄并盈利') and
                    not any(o['group']==x['id'] and o['action']=='close' for o in self.state['orders'])))]
            members=self._profit_candidates(other,q)+[g]
            if g.get('reason')=='整篮子止盈':
                members=[x for x in other if x['parameters']['exit_mode']=='basket' and not x.get('imported')]+[g]
            evidence=self._depth_exits(members,q).get(g['id'],{})
            g['liquidity_close']=evidence
            depth_q=self._depth_quote(g,q,evidence)
            v=self.valuation(g,depth_q)
            buffered=v['net']-g['parameters'].get('liquidity_buffer_usd',.1)*amounts['binance']
            if g.get('reason')=='整篮子止盈':
                ids=g.get('exit_decision',{}).get('basket_members',[])
                basket=([x for x in self.state['groups'] if x['id'] in ids and x['key']==g['key']]
                        if ids else [x for x in members if x['parameters'].get('exit_mode')=='basket' and not x.get('imported')])
                total_qty=sum(x['qty'] for x in basket)
                entry=sum(x['entry']*x['qty'] for x in basket)/total_qty
                buffered=sum(self.valuation(x,depth_q)['net']-x['parameters'].get('liquidity_buffer_usd',.1)*self.amounts(x)['binance'] for x in basket)
                target_ok=all(self.target(x,entry,depth_q['exit']) for x in basket)
                net_ok=all(not x['parameters'].get('require_net_profit') or buffered>=x['parameters']['min_net_profit_usd'] for x in basket)
            else:
                target_ok=self.target(g,g['entry'],depth_q['exit'])
                net_ok=not (g.get('imported') or g['parameters'].get('require_net_profit')) or buffered>=g['parameters']['min_net_profit_usd']
            evidence['estimated_net_after_depth']=buffered
            if not evidence.get('ready') or not target_ok or not net_ok:
                code=evidence.get('code','LIQUIDITY_UNAVAILABLE') if not evidence.get('ready') else 'RECHECK_TARGET' if not target_ok else 'LIQUIDITY_PROFIT'
                if signal: self.save('exit_signal',signal)
                self._defer_profit(g,code,depth_q,v,evidence)
                return
            q={**q,'exit':depth_q['exit']}
        # A normal profit exit can be deferred only before either leg closes.
        # Once any close fills, always finish reducing the other leg instead
        # of leaving exposure while waiting for a more profitable price.
        if (not self._uses_depth(g) and g.get('reason')=='逐组止盈' and g['parameters'].get('exit_mode')=='group'
                and not any(o['group']==g['id'] and o['action']=='close'
                            and o.get('result',{}).get('qty',0)>0 for o in self.state['orders'])):
            v=self.valuation(g,q);s=g['parameters']
            if (v.get('conversion_stale') or not self.target(g,g['entry'],q['exit']) or
                    (s['require_net_profit'] and v['net']<s['min_net_profit_usd'])):
                code='RECHECK_TARGET' if not self.target(g,g['entry'],q['exit']) else 'RECHECK_NET_PROFIT'
                self._defer_profit(g,code,q,v)
                return
        if g.get('leg_lots'):
            # A partial reduction can imply a fractional, untradeable lot on
            # the other symbol. Close only verified, ticket-owned remainders.
            live=[leg for leg in ('mt5','binance') if amounts[leg]>1e-8]
            if len(live)==2 and g['status']=='closing':
                self._parallel_close(g,amounts['mt5'],q,signal)
            else:
                for leg in live:
                    self._close_order(g,leg,amounts[leg],q)
                    if self.uncertain(g): return
            if not self.uncertain(g) and max(self.amounts(g).values())<1e-8: self.finalize_flat(g,q)
            return
        # Remove a pre-existing unmatched excess first. Do not touch the
        # hedged portion until that reduction is confirmed.
        before_m, before_b = amounts['mt5'], amounts['binance']
        if before_m-before_b>1e-8:
            self._close_order(g,'mt5',before_m-before_b,q)
        elif before_b-before_m>1e-8:
            self._close_order(g,'binance',before_b-before_m,q)
        if self.uncertain(g): return
        amounts=self.amounts(g); before_m, before_b=amounts['mt5'],amounts['binance']
        if abs(before_m-before_b)>1e-8:
            # Excess close was rejected/partial. Retry it before the pair.
            return

        if before_m>1e-8 and g.get('status')=='closing' and not g.get('imported'):
            self._parallel_close(g,before_m,q,signal)
        # Imported tickets and protective opening unwinds retain their strict
        # per-ticket serial reduction; unmatched exposure is always handled above.
        elif before_m>1e-8:
            self._close_order(g,'mt5',before_m,q,refresh=False)
            after_m=self.amounts(g)['mt5']
            mt5_closed=max(0,before_m-after_m)
            if mt5_closed>1e-8:
                self._close_order(g,'binance',min(before_b,mt5_closed),q)
        if g.get('imported') and not self.uncertain(g):
            after=self.amounts(g)
            if after['mt5']<before_m-1e-8 and abs(after['mt5']-after['binance'])<1e-8:
                g['attempts']=0;g['close_attempts']={'binance':0,'mt5':0}
        if not self.uncertain(g) and max(self.amounts(g).values())<1e-8:
            self.finalize_flat(g,q)

    def reconcile_pending(self, c):
        # Read-only confirmation must continue even while quotes are stale or
        # restart recovery blocks all writes. resolve() already applies backoff.
        for g in self.active():
            if g['key']!=pair_key(c): continue
            if not self._completion_enabled(g):self._expire_second_confirmation(g)
            if self.uncertain(g): self.resolve(g)
            self._expire_second_confirmation(g)

    def _expire_second_confirmation(self, g):
        # Even without a usable quote, commit the expired/interrupted state.
        # Actual closing still needs confirmed fills and valid execution quotes.
        if g.get('status')!='opening': return
        if not self._completion_enabled(g) and not any(
                o['group']==g['id'] and o['leg']==g.get('second_leg') and o['action']=='open'
                for o in self.state['orders']): return
        if self._completion_enabled(g) and self._entry_deadlines.get(g['id']) is not None:
            orders=[o for o in self.state['orders'] if o['group']==g['id'] and o['action']=='open']
            if len(orders)==2 and all(o['result'].get('status')=='done' and abs(o['result'].get('qty',0)-index_hedge.target(g,o['leg']))<1e-8 for o in orders):
                return
        if self._entry_expired(g):
            if self._completion_enabled(g):
                code=self._completion_end_code(g)
                self._completion_decision(g,{**g.get('entry_completion',{}),'ready':False,'code':code,'action':'protective_close'})
            g['status']='unwinding';g['reason']='开仓确认窗口已结束或流程中断，正在保护性平仓'
            self.pause(g['reason'])

    def tick(self, c, p, q):
        # Index only active groups for this serialized decision. Receipts mutate
        # the same order dicts; an append or journal replacement bypasses the
        # index immediately. Never carry quantities or statuses into another tick.
        orders=self.state['orders']
        if len(orders)<32:
            return self._tick(c,p,q)
        by_group={g['id']:[] for g in self.active()}
        if not by_group:
            return self._tick(c,p,q)
        for order in orders:
            rows=by_group.get(order['group'])
            if rows is not None: rows.append(order)
        self._tick_orders=orders,len(orders),by_group
        try:return self._tick(c,p,q)
        finally:self._tick_orders=None

    def _tick(self, c, p, q):
        self.reconcile_pending(c)
        if self.state['recovery']:
            self.entry_confirmations.reset(pair_key(c))
            self.observe_exit_wait(c,q,'RECOVERY_PENDING')
            self.observe_entry(c,q,'RECOVERY_PENDING')
            return
        if not valid_quote(q,c):
            self.entry_confirmations.reset(pair_key(c))
            if self.active(): self.state['alarm']='报价过期、时钟偏差或品种不符，等待有效行情；已有仓位仍未平仓'
            self.observe_exit_wait(c,q,'QUOTE_UNAVAILABLE')
            self.observe_entry(c,q,'QUOTE_INVALID')
            return
        market_quote=q
        # A pool shares the journal and global capacity, but every group's
        # management/valuation uses only its permanently bound pair of books.
        scoped=lambda:([g for g in self.active() if g['key']==market_quote['key']]
                       if getattr(self,'multi_pair',False) else self.active())
        measure = getattr(self, 'latency', None) is not None
        decision_elapsed = 0.
        exit_event=False
        for g in scoped():
            q=direction_quote(market_quote,g)
            if g['key']!=q['key']: raise ValueError('当前行情与持仓账户或品种不一致')
            if g['status']=='opening':
                confirmed=self.resolve(g)
                deadline=self._entry_deadline(g)
                if confirmed or not self._waiting_second_confirmation(g):
                    # Completion rechecks the first actual fill and current
                    # second price; a late receipt never resets its deadline.
                    if deadline is not None and (confirmed or not self._entry_expired(g)):
                        self._finish_open(c,p,g,q)
                    elif confirmed or any(o['group']==g['id'] and o['leg']==g.get('second_leg')
                                          and o['action']=='open' for o in self.state['orders']):
                        self._entry_deadlines.pop(g['id'],None)
                        g['status']='unwinding';g['reason']='开仓确认窗口已结束或流程中断，正在保护性平仓'
                        self.pause(g['reason'])
            started = time.monotonic() if measure else 0
            g['valuation']=self.valuation(g,q)
            if g['status']!='open' or (g.get('imported') and not g.get('management_enabled')):
                self.exit_confirmations.reset(g['id'])
                self._observe_exit(g,q,{'opening':'OPENING_PENDING','closing':'CLOSE_PENDING',
                    'unwinding':'CLOSE_PENDING','attention':'ATTENTION_REQUIRED'}.get(g['status'],'MANAGEMENT_DISABLED'),
                    valuation=g['valuation'],limits=c['strategy'])
            if measure: decision_elapsed += time.monotonic()-started
        started = time.monotonic() if measure else 0
        index_status=(index_hedge.risk(self,c,market_quote['key'],stamp(),update=True) if index_hedge.enabled(c) else {})
        self.index_status=index_status
        opened=[g for g in scoped() if (c['strategy'].get('control_mode','auto')!='manual' or index_status.get('close')) and
                g['status']=='open' and (not g.get('imported') or g.get('management_enabled'))]
        depth_exits=(self._depth_exits(self._profit_candidates(opened,market_quote),market_quote)
                     if any(self._uses_depth(g) for g in opened) else {})
        for g in opened:
            evidence=depth_exits.get(g['id'])
            if evidence:
                g['liquidity_close']=evidence
                if evidence.get('ready'):
                    g['valuation']=self.valuation(g,self._depth_quote(g,direction_quote(market_quote,g),evidence))
                    evidence['estimated_net_after_depth']=g['valuation']['net']-g['parameters'].get('liquidity_buffer_usd',.1)*self.amounts(g)['binance']
        def profit_quote(g):return self._depth_quote(g,direction_quote(market_quote,g),depth_exits.get(g['id']))
        def profit_net(g):return g['valuation']['net']-(g['parameters'].get('liquidity_buffer_usd',.1)*self.amounts(g)['binance'] if g['id'] in depth_exits else 0)
        def depth_ready(g):
            return not g['valuation'].get('conversion_stale') and depth_exits.get(g['id'],{}).get('ready',g['id'] not in depth_exits)
        total=sum(g.get('valuation',{}).get('net',0) for g in self.active() if not g.get('imported'))
        loss=c['strategy']['total_loss_enabled'] and total<=-c['strategy']['total_max_loss_usd']
        basket=[g for g in opened if g['parameters']['exit_mode']=='basket' and not g.get('imported')]
        basket_exit=set()
        basket_evidence=None
        if basket:
            q=profit_quote(basket[0])
            qty=sum(g['qty'] for g in basket); entry=sum(g['entry']*g['qty'] for g in basket)/qty
            net=sum(profit_net(g) for g in basket)
            # Every current member's saved condition must agree. Explicit
            # existing-basket edits update all current members atomically.
            if all(depth_ready(g) and self.target(g,entry,q['exit']) and (not g['parameters']['require_net_profit'] or net>=g['parameters']['min_net_profit_usd']) for g in basket):
                basket_exit={g['id'] for g in basket}
            if getattr(self,'exit_observations',None) is not None:
                basket_evidence=dict(entry=entry,net=net,members=len(basket),
                    target_blocked_members=sum(not self.target(g,entry,q['exit']) for g in basket),
                    net_blocked_members=sum(g['parameters']['require_net_profit'] and net<g['parameters']['min_net_profit_usd'] for g in basket))
        combined_signal=None
        profit_confirmation={}
        members=tuple(sorted(g['id'] for g in basket));basket_ids=set(members)
        for g in opened:
            q=profit_quote(g);s=g['parameters'];v=g['valuation']
            hit=(g['id'] in basket_exit if g['id'] in basket_ids else
                 depth_ready(g) and self.target(g,g['entry'],q['exit']) and
                 (not s['require_net_profit'] or profit_net(g)>=s['min_net_profit_usd']))
            if g.get('imported'): hit=depth_ready(g) and self.target(g,g['entry'],q['exit']) and profit_net(g)>=s['min_net_profit_usd']
            profit_confirmation[g['id']]=self._confirm_profit_exit(g,q,hit,members if g['id'] in basket_ids else ())
        if basket_exit and not all(profit_confirmation[gid]['ready'] for gid in basket_exit):
            basket_exit=set()
        for g in opened:
            q=profit_quote(g)
            s=g['parameters'];v=g['valuation'];reason=''
            if g.get('imported'):
                if self.target(g,g['entry'],q['exit']) and v['net']>=s['min_net_profit_usd']: reason='接管篮子收窄并盈利'
            elif index_status.get('close'): reason='指数当日亏损上限'
            elif index_status.get('trailing_exit'): reason='指数组合移动止盈'
            elif loss: reason='本策略总浮动亏损上限'
            elif s['group_loss_enabled'] and v['net']<=-s['group_max_loss_usd']: reason='单组亏损上限'
            elif s['max_hold_minutes'] and stamp()-g['opened_ms']>=s['max_hold_minutes']*60000: reason='持仓超时'
            elif g['id'] in basket_exit: reason='整篮子止盈'
            elif s['exit_mode']=='group' and depth_ready(g) and self.target(g,g['entry'],q['exit']) and (not s['require_net_profit'] or profit_net(g)>=s['min_net_profit_usd']): reason='逐组止盈'
            normal_profit=reason in ('逐组止盈','整篮子止盈','接管篮子收窄并盈利')
            if normal_profit and not depth_ready(g):reason=''
            confirmation=profit_confirmation[g['id']]
            if normal_profit and not confirmation['ready']: reason=''
            waiting=not reason and confirmation['matched'] and not confirmation['ready']
            basket_wait=not reason and g['id'] in basket_ids and confirmation['matched'] and confirmation['ready'] and not basket_exit
            depth=depth_exits.get(g['id'])
            depth_code=(depth['code'] if depth and not depth.get('ready') else
                        'LIQUIDITY_PROFIT' if depth and s['require_net_profit'] and profit_net(g)<s['min_net_profit_usd'] else None)
            self._observe_exit(g,q,'WAIT_CONFIRMATION' if waiting else 'WAIT_BASKET_CONFIRMATION' if basket_wait else depth_code,
                valuation=v,basket=basket_evidence,trigger=reason,limits=c['strategy'],liquidity=depth)
            if reason:
                self._begin_execution(g,'close',q)
                decision=dict(signal_spread=q['exit'],entry_spread=g['entry'],
                    contraction=g['entry']-q['exit'],target_contraction=s['take_contraction_usd'],
                    target_spread=s['exit_spread_usd'],min_net_profit=s['min_net_profit_usd'],
                    estimated_net=v['net'],estimated_net_before_rebate=v['net_before_rebate'],
                    estimated_gross=v['gross'],estimated_exit_fee=v['estimated_exit_fee'],
                    estimated_rebate=v['estimated_rebate'],valuation_fx=v['valuation_fx'],
                    require_net_profit=s['require_net_profit'],target_mode=s['target_mode'])
                if g['id'] in basket_exit:
                    decision['basket_estimated_net']=sum(x['valuation']['net'] for x in basket)
                    decision['basket_members']=list(members)
                if index_status: g['index_risk']=dict(index_status)
                if normal_profit: decision['confirmation']={k:confirmation[k] for k in ('count','required','ready')}
                self.exit_confirmations.reset(g['id'])
                g.update(status='closing',reason=reason,exit_signal=q['exit'],exit_decision=decision)
                if measure: decision_elapsed += time.monotonic()-started
                exit_event=True
                event={'group':g['id'],'reason':reason,**decision}
                # One matched Lighter pair can journal signal + both intents in the
                # same FULL transaction. Recheck the book before any disk wait.
                if (reason=='逐组止盈' and self._uses_depth(g) and len(self.active())==1
                        and not self.uncertain(g) and not g.get('close_attempts')
                        and all(abs(x-g['qty'])<1e-8 for x in self.amounts(g).values())):
                    combined_signal=event
                else: self.save('exit_signal',event)
                if reason in ('本策略总浮动亏损上限','单组亏损上限'): self.pause(reason)
                started = time.monotonic() if measure else 0
        if measure: decision_elapsed += time.monotonic()-started
        for g in scoped():
            if g['status'] in ('closing','unwinding'):
                exit_event=True
                if combined_signal and combined_signal['group']==g['id']:
                    self.close_group(g,market_quote,combined_signal)
                else:self.close_group(g,market_quote)
        started = time.monotonic() if measure else 0
        q=market_quote
        s=c['strategy'];all_active=self.active();active=[g for g in all_active if not g.get('imported')];grid_index=0;grid_allowed=True
        effective_upper,effective_lower=native_thresholds(c,q)
        if s.get('grid_enabled') and active:
            # Grid additions are separate paired groups. They only continue
            # a homogeneous grid chain; unrelated/manual groups block adds.
            if all(g.get('parameters',{}).get('grid_enabled') for g in active):
                grid_index=max(int(g.get('grid_index',0)) for g in active)+1
                effective_upper+=grid_index*s['grid_spacing_usd']
                effective_lower-=grid_index*s['grid_spacing_usd']
                grid_allowed=grid_index<=int(s['grid_max_adds'])
            else:
                grid_allowed=False
        direction=entry_direction(c,q,scoped() if getattr(self,'multi_pair',False) else all_active,
                                  thresholds=(effective_upper,effective_lower))
        open_threshold=-effective_lower if direction=='reverse' else effective_upper
        rollover=rollover_status(s) if s.get('rollover_guard_enabled') else {'blocked':False}
        index_block=index_hedge.blocked(index_status)
        study=spread_study.entry_signal(self,c,p,q,stamp())
        study_block=bool(direction and not spread_study.allowed(study,direction))
        if study and direction and not study_block:
            open_threshold=max(open_threshold,study[direction]['floor'])
        confirmation={}
        for d in ('forward','reverse'):
            bound=effective_lower if d=='reverse' else effective_upper
            confirmation[d]=self.entry_confirmations.observe(q['key'],s,q,d,bound,
                enabled=not index_block and spread_study.allowed(study,d) and self.state['enabled'] and s.get('control_mode','auto')=='auto' and s.get('direction_mode','forward') in ('auto',d),level=grid_index)
        confirmed=confirmation.get(direction,{}).get('ready',False)
        should_open = (not index_block and self.state['enabled'] and s.get('control_mode','auto')=='auto' and getattr(self,'entry_candidate_key',q['key'])==q['key'] and not exit_event and all(g['status']=='open' for g in all_active)
            and grid_allowed and len(active)<s['max_groups']
            and sum(g['lots'] for g in all_active)+p['lots']<=s['max_total_lots']+1e-9
            and direction is not None and stamp()-self.state['last_open_ms']>=s['cooldown_seconds']*1000
            and confirmed and not study_block
            and not rollover.get('blocked'))
        if self.state['enabled'] and rollover.get('blocked'):
            self.state['alarm']=rollover['message']
        if measure: self._latency('decision_ms', (decision_elapsed+time.monotonic()-started)*1000)
        if should_open:
            self.open(c,p,q,grid_index=grid_index,min_entry_spread=open_threshold,direction=direction)
        elif getattr(self, 'entry_observations', None) is not None:
            code = ('INDEX_GUARD' if index_block else 'ENTRY_PAUSED' if not self.state['enabled'] else
                    'OTHER_CANDIDATE' if getattr(self,'entry_candidate_key',q['key'])!=q['key'] else
                    'EXIT_PROCESSING' if exit_event else 'ORDER_PENDING' if any(g['status']!='open' for g in all_active) else
                    'GRID_LIMIT' if not grid_allowed else 'GROUP_LIMIT' if len(active)>=s['max_groups'] else
                    'LOTS_LIMIT' if sum(g['lots'] for g in all_active)+p['lots']>s['max_total_lots']+1e-9 else
                    'AMBIGUOUS_THRESHOLD' if direction is None and entry_ambiguous(c,q,scoped() if getattr(self,'multi_pair',False) else all_active) else
                    'DIRECTION_OR_THRESHOLD' if direction is None else
                    'COOLDOWN' if stamp()-self.state['last_open_ms']<s['cooldown_seconds']*1000 else
                    'STUDY_FILTER' if study_block else
                    'WAIT_THRESHOLD' if not confirmation.get(direction,{}).get('matched') else
                    'WAIT_CONFIRMATION' if not confirmed else
                    'ROLLOVER_GUARD' if rollover.get('blocked') else 'DIRECTION_OR_THRESHOLD')
            self.observe_entry(c,q,code,direction=direction,
                               thresholds=(effective_upper,effective_lower),
                               threshold=(-open_threshold if direction=='reverse' else open_threshold) if direction else None)

    @staticmethod
    def target(g, entry, exit_spread):
        s=g['parameters']
        return entry-exit_spread>=s['take_contraction_usd'] if s['target_mode']=='contraction' else exit_spread<=(-s['exit_spread_usd'] if reverse_pair(g) else s['exit_spread_usd'])
