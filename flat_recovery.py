"""Explicitly quarantine old unknown history after fresh, read-only flat checks.

This settles current exposure only. Original order receipts remain unknown and
the archived group has no realized P/L or synthetic closing trade.
"""
import copy
import math
import secrets
import time

from external_closes import fingerprint
from trading_config import pair_key


MIN_AGE_MS = 30 * 60 * 1000
MIN_EMPTY_LOOKUPS = 3
MIN_EMPTY_SPAN_MS = 20000
AUTO_PROBE_INTERVAL = 30.
AUTO_PROOF_TTL = 90.


def _candidate(state, c, group_id=None):
    if (not c or c['execution']['mode']!='live'
            or c.get('pair',{}).get('exchange')!='lighter'
            or c['mt5']['adapter']!='native'):
        raise ValueError('空仓归档须连接原 Lighter 与 MT5 实盘账户')
    if state['enabled']:raise ValueError('请先暂停新开仓')
    active=[g for g in state['groups'] if g['status']!='closed']
    if len(active)!=1:raise ValueError('仅有一组旧待确认记录时才能使用空仓归档；请先处理其他组')
    g=active[0]
    if (group_id is not None and g['id']!=group_id or g.get('key')!=pair_key(c)
            or g.get('imported') or g.get('status') not in ('opening','unwinding','attention')):
        raise ValueError('旧组与当前账户或品种不一致，不能归档')
    orders=[o for o in state['orders'] if o['group']==g['id']]
    unknown=[o for o in orders if o['result'].get('status')!='done']
    now=int(time.time()*1000)
    if not unknown:raise ValueError('该组没有待确认的旧请求，请使用持仓对账')
    for o in orders:
        if o.get('action')!='open':raise ValueError('包含平仓请求，须核对完整成交历史')
        for r in (o.get('result',{}),o.get('initial_result',{})):
            for key in ('qty','price'):
                value=r.get(key,0)
                if type(value) not in (int,float) or not math.isfinite(value) or value!=0:
                    raise ValueError('已有成交证据，不能按未知旧请求归档')
    for o in unknown:
        if (o['leg']!='binance' or o['result'].get('status')!='unknown'
                or type(o.get('created_ms')) is not int or now-o['created_ms']<MIN_AGE_MS):
            raise ValueError('仅支持超过 30 分钟、尚无成交证据的 Lighter 未知请求')
    return g


def candidate(runtime, group_id=None):
    if not runtime.connected or getattr(runtime,'pool',None):
        raise ValueError('空仓归档须连接原 Lighter 与 MT5 实盘账户')
    g=_candidate(runtime.engine.state,runtime.config,group_id)
    if g['id'] in runtime.engine._entry_deadlines:raise ValueError('原开仓任务仍在处理，不能归档')
    return g


def history_missing(state, group):
    orders=[o for o in state['orders'] if o['group']==group['id'] and o['result'].get('status')!='done']
    now=int(time.time()*1000)
    return bool(orders) and all(
        o.get('reconcile',{}).get('empty_lookups',0)>=MIN_EMPTY_LOOKUPS
        and o['reconcile'].get('last_empty_ms',0)-o['reconcile'].get('first_empty_ms',0)>=MIN_EMPTY_SPAN_MS
        and 0<=now-o['reconcile'].get('last_empty_ms',0)<=180000
        and o['reconcile'].get('last_query',{}).get('valid') is True
        and o['reconcile']['last_query'].get('error_code')=='ORDER_LOOKUP_EMPTY'
        and o['result'].get('error_code')=='ORDER_LOOKUP_EMPTY' for o in orders)


def history_key(state, group):
    return tuple(sorted((o['id'],o.get('reconcile',{}).get('first_empty_ms'))
        for o in state['orders'] if o['group']==group['id'] and o['result'].get('status')!='done'))


def availability(runtime):
    try:g=candidate(runtime)
    except ValueError:return {'eligible':False}
    result=dict(eligible=False,group=g['id'],state='checking_history',
        message='正在自动核对旧请求，无需点击平仓或持仓对账。')
    if not history_missing(runtime.engine.state,g):
        records=[o.get('reconcile',{}) for o in runtime.engine.uncertain(g)]
        if any(rec.get('last_query',{}).get('error_code')=='LIGHTER_RATE_LIMIT' for rec in records):
            result.update(state='waiting_budget',message='本机查询次数暂达上限，后台会自动重试。限流期间不能归档，无需点平仓。')
        elif records:
            count=min(MIN_EMPTY_LOOKUPS,min(rec.get('empty_lookups',0) for rec in records))
            result['message']=f'正在自动查询旧订单，已成功查询但未匹配 {count}/{MIN_EMPTY_LOOKUPS} 次。无需点击平仓或持仓对账。'
        return result
    result.update(state='checking_positions',message='历史多轮未匹配；正在后台核验双边持仓与挂单，无需手动查询')
    proof=getattr(runtime,'_flat_recovery_auto',None)
    if (not proof or proof['fingerprint']!=fingerprint(runtime.engine.state)
            or proof.get('history_key')!=history_key(runtime.engine.state,g)
            or proof['connection']!=(runtime.binance,runtime.terminal)
            or proof.get('monitor') is not getattr(runtime,'external_monitor',None)
            or proof['key']!=pair_key(runtime.config)
            or not 0<=time.monotonic()-proof['observed']<=AUTO_PROOF_TTL):return result
    result.update(state=proof['state'],message=proof['message'],checks=proof['checks'],checked_ms=proof.get('checked_ms'))
    result['eligible']=proof['state']=='manual_confirmation' and proof['checks']>=2
    return result


def read_flat(runtime):
    return read_flat_clients(runtime.config,runtime.binance,runtime.terminal)


def read_flat_clients(c, client, terminal):
    """Missing fields, failed authentication and any exposure are failures."""
    proof=client.recovery_flat_snapshot(c['symbol'])
    if (not isinstance(proof,dict) or type(proof.get('account_index')) is not int
            or proof.get('account_index')!=c['lighter']['account_index']
            or proof.get('flat') is not True or proof.get('no_open_orders') is not True
            or proof.get('no_inflight_sends') is not True):
        raise ValueError('Lighter 空仓、挂单或原发送任务尚未核验通过')
    mt5=terminal.call('snapshot')
    account=mt5.get('account',{}) if isinstance(mt5,dict) else {}
    if (str(account.get('account',''))!=str(c['mt5']['account'])
            or account.get('server')!=c['mt5']['server']
            or mt5.get('spec',{}).get('name')!=c['mt5']['symbol']):
        raise ValueError('MT5 账户、服务器或品种与旧组不一致')
    if (not isinstance(mt5.get('positions'),list) or not isinstance(mt5.get('orders'),list)
            or mt5['positions'] or mt5['orders']):
        raise ValueError('MT5 仍有持仓或挂单，或返回字段不完整，不能归档')
    return dict(checked_ms=int(time.time()*1000),exchange_flat=True,exchange_no_orders=True,
                mt5_flat=True,mt5_no_orders=True,no_inflight_sends=True)


def preview(runtime, body):
    runtime._flat_recovery_preview=None
    g=candidate(runtime,body.get('group'))
    if not availability(runtime)['eligible']:
        raise ValueError('正在自动核对，请等待后台完成；只有多轮历史未匹配且双边空仓核验通过后才需人工确认')
    proof=read_flat(runtime)
    token=secrets.token_urlsafe(24)
    runtime._flat_recovery_preview=dict(id=token,group=g['id'],key=pair_key(runtime.config),
        fingerprint=fingerprint(runtime.engine.state),expires=time.monotonic()+60,proof=proof,
        connection=(runtime.binance,runtime.terminal))
    return dict(preview_id=token,group=g['id'],checked_ms=proof['checked_ms'],message=(
        '已读取原账户：Lighter 当前品种无持仓且账户无挂单，MT5 本组合品种无持仓、无挂单，原发送任务已结束。\n'
        '确认后将再次读取平台，归档后自动进行持仓对账。历史成交仍未确认，原回执保留，收益不计入统计。\n'
        '归档只解除这笔旧记录的运行阻塞，不自动启动或发送交易。是否确认？'))


def confirm(runtime, body):
    p=getattr(runtime,'_flat_recovery_preview',None)
    runtime._flat_recovery_preview=None
    if (not p or body.get('preview_id')!=p['id'] or time.monotonic()>=p['expires']
            or p['key']!=pair_key(runtime.config)
            or p['connection']!=(runtime.binance,runtime.terminal)
            or p['fingerprint']!=fingerprint(runtime.engine.state)):
        raise ValueError('空仓预览已失效，请重新核验')
    g=candidate(runtime,p['group'])
    if not availability(runtime)['eligible']:
        raise ValueError('后台核验已失效或出现新查询错误，请等待自动复核后再确认')
    proof=read_flat(runtime)
    engine=runtime.engine;before=copy.deepcopy(engine.state)
    try:
        # 'closed' means no longer managed; archive metadata explicitly keeps
        # this distinct from confirmed fills/closed_ms and financial settlement.
        g.update(status='closed',reason='当前空仓已核验，旧请求历史待查；用户确认归档',
                 flat_archive=dict(**proof,preview_checked_ms=p['proof']['checked_ms'],
                    previous_status=g['status'],previous_reason=g.get('reason',''),
                    previous_valuation=copy.deepcopy(g.get('valuation',{})),
                    historical_status='unknown',user_confirmed=True),valuation={},
                 valuation_status='unverified')
        g.pop('external_attention',None)
        engine.state.update(enabled=False,recovery=False,alarm='旧记录已空仓归档；请持仓对账后手动启动')
        engine.save('old_unknown_flat_archived',dict(groups=[g['id']],**proof))
    except Exception:
        engine.state=before
        raise
    runtime.reconciled=False
    runtime.position_report=None
    runtime.external_close_status=dict(time_ms=proof['checked_ms'],level='warning',
        message='旧组已核验空仓并归档，历史成交待查；请点击持仓对账，完成后可手动启动')
    return dict(message='旧组已空仓归档；历史成交与收益仍待查。请点击持仓对账，通过后手动启动。')
