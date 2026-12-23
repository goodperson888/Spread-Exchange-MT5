"""On-demand, allowlisted execution export using an independent WAL reader."""
import json
import math
import re
import sqlite3
import time
import exchange_fee_reference
from pathlib import Path
from execution_latency import PROCESS_LATENCY
from exit_observations import PROCESS_EXIT_OBSERVATIONS
from entry_observations import PROCESS_ENTRY_OBSERVATIONS
from cost_checks import safe_checks, CODES as COST_CODES
from execution_evidence import reason_code, REASON_LABELS, result_evidence
from commission_reference import safe_references
from reference_diagnostics import PROCESS_REFERENCE_DIAGNOSTICS
from liquidity_guard import safe_evidence as liquidity_evidence
from entry_completion import safe as completion_evidence
from quote_health import PROCESS_QUOTE_HEALTH
from channel_evidence import safe_failure, safe_interruptions, safe_stream_context, stream_evidence
from pipeline_diagnostics import ObservedRLock, PhaseTrace


_CURRENT_CONNECTION = {}
_CURRENT_ORDER_TRANSPORT = None
_CURRENT_RUNTIME_LOCK = None
_CURRENT_QUOTE_PUMP = None


def register_runtime_lock(lock):
    global _CURRENT_RUNTIME_LOCK
    _CURRENT_RUNTIME_LOCK=lock


def pipeline_snapshot():
    result=dict(schema_version=1,collected_ms=int(time.time()*1000))
    if isinstance(_CURRENT_RUNTIME_LOCK,ObservedRLock):result['runtime_lock']=_CURRENT_RUNTIME_LOCK.snapshot()
    from market_push import QuotePump
    pump=_CURRENT_QUOTE_PUMP
    if isinstance(pump,QuotePump):result['quote_intake']=pump.timing_snapshot()
    return result


def register_order_transport(stream):
    global _CURRENT_ORDER_TRANSPORT
    _CURRENT_ORDER_TRANSPORT=stream


def order_transport_snapshot():
    stream=_CURRENT_ORDER_TRANSPORT
    if stream is None:return {}
    sample=stream.status();result={'exchange':'lighter'}
    if sample.get('state') in ('idle','connecting','subscribed','reconnecting','closed'):
        result['state']=sample['state']
    if type(sample.get('ready')) is bool:result['ready']=sample['ready']
    for key in ('reconnects','last_received_ms','terminal_updates','rejected_updates'):
        if type(sample.get(key)) is int and sample[key]>=0:result[key]=sample[key]
    return result


_CONNECTION_UPDATED = 0
CONNECTION_STAGES = dict(WAIT_RUNTIME='等待运行锁',VALIDATE_CONTEXT='核验连接配置',
    EXCHANGE_SPEC='读取交易所合约规格',FX_REFERENCE='读取换算汇率',MT5_SESSION='读取 MT5 会话与账户',
    EXCHANGE_ACCOUNT='核验交易所账户',EXCHANGE_FEES='读取交易所费率',MT5_MARGIN='检查单组保证金',
    EXCHANGE_QUOTE='读取交易所首轮行情',PAIR_PLAN='核验配对数量',JOURNAL_PAUSE='持久化暂停记录',
    FIRST_SAMPLE='写入首笔行情',QUOTE_BRIDGE='启动 EA 报价接收器',PREPARE_WORKERS='准备后台观察',
    INSTALL_CONNECTION='安装新连接',START_WORKERS='启用行情与后台观察',
    CLOSE_PREVIOUS='关闭旧连接',STATUS_SNAPSHOT='生成连接结果',COMPLETE='连接完成')


def register_connection(sample):
    """Publish a tiny immutable connection outcome; never retain config/errors."""
    global _CURRENT_CONNECTION, _CONNECTION_UPDATED
    clean=numbers(sample,'started_ms elapsed_ms stage_started_ms stage_elapsed_ms requested_lots effective_lots effective_qty')
    if sample.get('exchange') in ('binance','lighter'):clean['exchange']=sample['exchange']
    if sample.get('stage') in CONNECTION_STAGES:
        clean.update(stage=sample['stage'],stage_label=CONNECTION_STAGES[sample['stage']])
    if isinstance(sample.get('timings'),list):
        clean['timings']=[dict(stage=row['stage'],**numbers(row,'elapsed_ms')) for row in sample['timings'][-24:]
                          if isinstance(row,dict) and row.get('stage') in CONNECTION_STAGES]
    for key in ('requested_mode','effective_mode'):
        if sample.get(key) in ('paper','live'):clean[key]=sample[key]
    if sample.get('state') in ('connecting','connected','failed'):clean['state']=sample['state']
    if sample.get('error_code') in ('NONE','QUOTE_TIME_REGRESSION','STORAGE_FULL','TIMEOUT','CONNECTION_ERROR','RATE_LIMIT'):
        clean['error_code']=sample['error_code']
    if type(sample.get('connected')) is bool:clean['connected']=sample['connected']
    _CONNECTION_UPDATED=time.monotonic()
    _CURRENT_CONNECTION=clean
    return dict(clean)


def connection_snapshot():
    updated=_CONNECTION_UPDATED
    result=dict(_CURRENT_CONNECTION)
    if result.get('state')=='connecting':
        delta=round(max(0,time.monotonic()-updated)*1000)
        for field in ('elapsed_ms','stage_elapsed_ms'):
            if field in result:result[field]+=delta
    return result


def numbers(row, fields):
    return {key:value for key in fields.split() if isinstance((value:=row.get(key)),(int,float))
            and not isinstance(value,bool) and math.isfinite(value)}


def choice(row, key, allowed):
    return row.get(key) if row.get(key) in allowed else 'unknown'


def symbol(value):
    return value if isinstance(value,str) and re.fullmatch(r'[\w.#+/-]{1,40}',value) else None


def exit_parameters(row):
    result=numbers(row,'take_contraction_usd exit_spread_usd min_net_profit_usd group_max_loss_usd max_hold_minutes exit_confirmation_ticks')
    for key in ('require_net_profit','group_loss_enabled'):
        if type(row.get(key)) is bool:result[key]=row[key]
    if row.get('target_mode') in ('contraction','absolute'):result['target_mode']=row['target_mode']
    if row.get('exit_mode') in ('group','basket'):result['exit_mode']=row['exit_mode']
    return result


def deferred_marker(marker):
    row=numbers(marker,'time_ms signal_spread signal_net checked_ms min_net_profit recheck_ms target_spread recheck_spread recheck_net buffered_net')
    if marker.get('code') in ('RECHECK_TARGET','RECHECK_NET_PROFIT','LIQUIDITY_PROFIT','LIQUIDITY_DEPTH','LIQUIDITY_UNAVAILABLE'):
        row['code']=marker['code']
    return row


def safe_reason(row, key='reason'):
    code=row.get('reason_code')
    if not isinstance(code,str) or code not in REASON_LABELS: code=reason_code(row.get(key))
    return {'reason_code':code,'reason_label':REASON_LABELS[code]}


def pause_evidence(row):
    data={**numbers(row,'time_ms'),**safe_reason(row)}
    for key in ('enabled_before','keep_entry'):
        if type(row.get(key)) is bool: data[key]=row[key]
    if isinstance(row.get('cause'),dict):data['cause']=safe_failure(row['cause'])
    return data


def build_report(state, events):
    groups=state.get('groups',[])[-200:]
    group_ids={g['id']:'G'+str(i+1) for i,g in enumerate(groups)}
    orders=[o for o in state.get('orders',[]) if o.get('group') in group_ids]
    order_ids={o['id']:'O'+str(i+1) for i,o in enumerate(orders)}
    terminal_ids={}
    def terminal_alias(ref):
        identity=ref.get('identity')
        if not isinstance(identity,str) or not identity:return None
        if identity not in terminal_ids:terminal_ids[identity]='T'+str(len(terminal_ids)+1)
        return terminal_ids[identity]
    report={'schema_version':2,'receipt_schema_version':1,'exported_ms':int(time.time()*1000),
        'scope':{'group_limit':200,'event_limit':2000,'groups':len(groups),'orders':len(orders)},
        'notes':[
            '仅含最近200组已持久化执行记录及最近2000条中的执行、启动、暂停白名单事件；导出时正在执行的记录可能尚未完成。',
            '组和订单ID已替换；不含API凭据、账户、服务器、票据、路径或原始错误文本。仍包含价格、数量和交易时间。',
            'signal_spread为组触发价差；quote_spread及quote_context为各腿调用前报价；actual_spread为双边成交均价差，非同时市场报价。',
            'direction=forward 时 actual_spread=A成交均价×汇率−B成交均价；reverse 时取相反数，始终按卖出腿−买入腿归一化；图表统一显示 A−B。MT5 配对时 A、B 均为 MT5 两腿且汇率为1。spread_slippage=实际−触发，平仓正偏移通常更不利。跨终端配对的 endpoints 使用 T1、T2 等匿名代号，已有组始终在原终端核对和平仓。',
            'dispatch_ms是调用交易适配器的本机时间；request_ms包括适配器内部校验及请求，并非纯网络或撮合耗时。',
            'response_received_ms/fill_time_ms为本机收到直接回报时间；reconcile_time_ms为后续查询确认时间。',
            'execution_open/close.elapsed_ms使用单调时钟，含本机同步日志、双腿执行和可能的查询等待，截止组完成确认前；不含最后一次组状态提交。',
            '缺少的字段表示旧版未记录或无法确定，不能当作零；重启后不推算单调耗时；纸面模式不可用于评估实盘速度。',
            '导出按需读取本机数据库，不调用交易平台、不取得交易线程或写日志的锁。',
            'source=external 表示平台外部平仓回补；platform_time_ms是未经时区推算的平台原始时间，reconcile_time_ms是本机发现时间，组closed_ms为本机确认完成时间；两者差不代表程序下单耗时。',
            'estimated_rebate为用户按手续费比例预计的返佣，非实际到账；net_before_rebate不含该项，net含该项并参与退出判断。'
        ],'groups':[],'orders':[],'events':[]}
    report.update(PROCESS_REFERENCE_DIAGNOSTICS.snapshot())
    report['notes'].append('entry_source=manual 表示用户点击提交的双腿开仓，不等待自动阈值及报价确认次数；其余执行保护仍适用。runtime.control_mode 为最后持久化控制模式：auto 全自动，manual_entry 手动开仓并自动退出，manual 策略退出关闭。切换模式不自动启动入场；manual_entry_* 和 control_mode_changed 记录相关事件。')
    report['notes'].append('chart_reference 与 mt5_commission_reference 是本进程最近后台读取的脱敏快照，不代表实时平台状态；历史失败请重试后导出。组内 commission_reference 和 commission_estimates 为开仓时锁定的历史费用参考及每手开仓／平仓估算，实际成交费用优先；未取得可靠样本时使用备用配置，返佣仍为用户预计。')
    report['runtime']={**numbers(state,'boot_ms last_start_ms'),**safe_reason(state,'alarm')}
    for key in ('enabled','recovery'):
        if type(state.get(key)) is bool: report['runtime'][key]=state[key]
    if state.get('mode') in ('live','paper'): report['runtime']['mode']=state['mode']
    if state.get('control_mode') in ('auto','manual_entry','manual'):report['runtime']['control_mode']=state['control_mode']
    if isinstance(state.get('last_pause'),dict): report['runtime']['last_pause']=pause_evidence(state['last_pause'])
    margin=state.get('entry_margin')
    if isinstance(margin,dict):
        clean=numbers(margin,'checked_ms lots group_lots remaining_lots total_lots managed_lots required available')
        if type(margin.get('ready')) is bool: clean['ready']=margin['ready']
        if margin.get('state') in ('ready','insufficient','unavailable','capacity_full'): clean['state']=margin['state']
        if margin.get('phase') in ('connect','start'): clean['phase']=margin['phase']
        report['runtime']['entry_margin']=clean
    report['notes'].extend([
        'flat_archive 表示后台连续复核当前双边空仓及无挂单后，用户经实时预览和再次读取确认归档，原发送任务已结束；status=closed 仅表示退出运行管理，不证明历史未成交。原订单仍可为 unknown；无 closed_ms、无合成平仓成交，历史收益与费用不计入统计。',
        'reconcile.empty_lookups/first_empty_ms/last_empty_ms为原订单连续成功查询仍未匹配的次数及首末时间，旧开仓请求遇本机限流时暂停确认，不增加次数，最近有效记录最多保留180秒，须等下一次成功查询。网络或响应异常会重置；至少3次、跨度至少20秒后才后台核验当前持仓与挂单。flat_recovery_check及old_unknown_auto_check记录空仓复核进度，间隔至少30秒连续两次通过才提供人工归档确认；核验过期、连接变化或历史查询连续性中断后须重新核验。历史未知不等于已确认未成交。',
        'pair.exchange=lighter 表示 Lighter 主网 USDC 永续；兼容字段 leg=binance 代表交易所腿，usdt_usd/commissions_usdt 在该组按 USDC/USD 和 USDC 费用解释。未核验的非零 fee tick 保留估算，不当作实付手续费。',
        'pair.type=mt5_mt5 表示同一 MT5 双品种组合；兼容字段 leg=binance 在此类组中代表 MT5 品种 A，leg=mt5 代表 MT5 品种 B；direction=forward 为卖 A 买 B，reverse 为买 A 卖 B，旧组缺失时为 forward。执行价差按实际卖出腿−买入腿归一化，反向组为 B−A，图表统一显示 A−B；parameters.exit_spread_usd 和 exit_decision.target_spread 仍为配置的 A−B 绝对阈值。quantity_unit=lot 时 requested/qty/remaining 均为手数，leg_contracts 为各自每手合约大小；platform=mt5，native_position_side=1 为空头、0 为多头。双腿配比组按 A−index_factor×B 计算，反向执行为 index_factor×B−A，leg_lots 为各腿目标手数，其他组合直接相减，跨币种组按 conversion 中的 USD 点值估算变动盈亏，realized_usd 为 MT5 已结算利润（不含佣金及 Swap）。并发适配器调用不代表同一 MT5 终端能并发撮合。',
        'result.close_cause为已确认外部成交的固定原因证据：MT5保留原reason数字码，6表示Stop Out；币安仅将已签名LIQUIDATION强平订单与原成交编号、方向、数量、均价精确匹配后标记强平。liquidation_protection_armed仅表示已安排保护性平仓，不证明已经双平；liquidation_recovery记录本机发现/安排时间和当时剩余数量。缺失原因不等于手动平仓，平台原始时间不用于推算本机耗时。',
        'quote_source=cache表示下单前使用后台缓存报价，refresh表示走原同步报价读取路径；不是纯网络耗时。开仓第二腿缓存需两边本机接收时间均在250毫秒内，同时满足用户配置的更严格行情时效和时差限制；缓存不足仍走原查询，不放宽开仓敞口时限。',
        'pnl_schema_version=2将币安线性合约价差盈亏先以USDT计算后换汇；已平仓的换算汇率固定，不对开平两笔名义本金分别换汇。旧记录的价差变化不能直接当作净收益。',
        'exit_decision记录下单前止盈判断的预估收益、预计返佣及阈值，不是成交保证；confirmation记录正常止盈触发时连续达标次数count及要求次数required，旧记录缺失不补值。exit_confirmation_ticks默认1，多次时同一源报价重复读取不计数；手动、止损、超时及保护退出不等待次数。exit_deferred表示第一腿前报价已不满足逐组止盈条件。adverse_slippage按各订单原报价和成交价计算，正值为不利，slippage_exceeded提示超出预算但不否定真实成交。',
        'execution_request复用MT5下单前已读取的报价与请求：price为请求价格，bid/ask为发单前终端报价，point为最小报价单位，deviation_points为请求允许偏差点数，trade_execution_mode为MT5执行模式数字码，filling为成交方式。只保留数值白名单，不含请求账号、终端路径、编号或注释，不额外查询。MT5市价执行的偏差参数不等于保证成交价格上限。MT5_SLIPPAGE_PRECHECK表示本地滑点检查拦截，submitted=false，未调用order_check/order_send；execution_precheck记录已有终端报价、可执行价price、允许边界limit及滑点预算，tick_time_ms仅为平台原始时间。',
        '币安平仓直接回报为完整FILLED数量但缺少均价时，会做一次有请求超时预算的原订单补查；补查失败保持暂停，已暂停状态不自动恢复。',
        'runtime为本机最后已提交状态，不代表导出时实时持仓；启动/暂停历史受最近2000条事件上限约束。',
        'initial_result保留下单直接回报，valid仅指通过本机字段校验，不代表已确认成交；reconcile.last_query及事件保留查询预算、耗时、固定错误分类和平台数字错误码，不导出原始错误或账号标识。',
        'query_timeout_ms是适配器请求超时参数，并非严格总耗时上限；多阶段网络请求可能超出该值。串行开仓启用entry_completion_enabled时，第二腿提交总窗口为max_unhedged_ms+entry_recovery_ms，从最初开仓起算，不续期；并发开仓保持原窗口。未知订单仅按原ID查询，手动暂停、请求平仓和重启均撤销补单权限。',
        'entry_completion记录首腿实际成交价及锁定汇率、第二腿当前报价或盘口均价、原触发价差、允许下限、收紧后的第二腿价格限制和剩余窗口。所有价差均按卖出腿−买入腿归一化；负值仍按大小比较。action=complete表示通过补齐检查，不代表已成交；protective_close表示安排保护平仓，不代表已平。成本为锁定费率及已有回执的估算，Lighter沿用既有盘口成本保护，未对未来资金费作保证。',
        'confirmation为MT5成交核对阶段、各查询返回状态和数量校验字段；has_ticket/has_deal等只表示是否取得编号，不含编号值。first_unconfirmed_query保留第一次未确认的查询；稳定重复事件限频，attempt仍累计实际查询次数。',
        'close_attempts为各平台实际平仓请求次数，retry_limit为每个平台的请求上限；等待报价或查询原订单不占次数。订单close_attempt和slippage_mode记录该次请求计数及普通/保护滑点。close_protection记录发现单边剩余敞口的本机时间和数量，close_halt保留达到重试上限时的平台及剩余数量；后续外部平仓不会抹去这些证据。旧版整轮计数不能还原为每个平台请求次数。',
        'dispatch_mode=parallel表示双边开仓或已配平程序组平仓的两腿意图在一个事务中持久化，再并发调用适配器；同一组close_batch标识同批平仓请求。serial表示串行开仓或逐笔减仓。dispatch_queue_ms为意图全部落盘至该线程调用的单调耗时，last_dispatch_gap_ms为最近一批两个适配器调用的本机时间间隔，不是同时成交保证。未发出的本地拦截记录submitted=false，不计实际请求耗时；线程创建失败须手动重试，报价在落盘后过期则等待新报价。',
        '原生MT5平仓成功回执缺价格、原订单短暂待处理时最多提供300ms本机核对期，期间平仓组继续阻止开新仓；超时或部分成交仍暂停，不恢复已暂停的程序。cost_checks独立记录交易所成交费用、MT5费用和资金费的核验结果，retry_ms为下次重试间隔。deferred_exits保留最近32次止盈复查未通过时的触发和复查依据，buffered_net含盘口安全缓冲。cost_verification_stage为已平仓后台费用核验的固定步骤分类；缺失或待核验不能视为实际费用为零。',
        'fee_pending_reason=FEE_FIELDS_MISSING 表示 Lighter 成交手续费字段未返回，FEE_UNITS_UNVERIFIED 表示费用计量尚未核验。真实成交归属、数量、价格及前后持仓完整核对后，可先结束空仓旧组；缺失 fee 保留锁定费率估算并在独立后台按原成交编号复核，不当作已核验零费用，也不触发重新开仓。',
        'funding_status为后台资金费同步状态：verified表示本次完整查询已返回，不代表整个交易组费用已核验；pending保留上次金额和成功时间。from_ms/to_ms为查询时段，records为该次查询返回记录数。valuation.binance_funding/mt5_swap/carry为收益采用的持仓费拆分。quantity_adjustment为MT5平仓按已核验最小手数及步长调整的数量，单位沿用该订单；只减本组已有仓位，复用下单意图事务，不增加执行前平台查询。',
        'receipt为已有平台回执的白名单字段与原字段类型；missing、null、零值和无法解析分别保留。币安values含avgPrice、cumQuote、executedQty及平台时间，price_source说明归一化价格来源；MT5含直接order_send回执，precheck_receipt单列order_check结果，即使同次调用已由历史确认也保留原回执。编号仅保留有无，不导出请求回显、账户、注释和错误原文。',
        'validation_issues为本机校验失败的固定分类；reconcile.first_cancel/last_cancel记录首次及最近一次撤单调用返回与耗时，returned仅代表调用正常返回，不证明撤单成功；撤单后核验原订单，Lighter已通过完整校验的终态可直接复用，confirmation_source=cancel_terminal时query_ms仅为复用处理耗时，未再查询平台。ack_received_ms为MT5原生下单调用返回的本机时间，早于可能的历史补查。所有新增采集复用已有调用和日志提交，不增加查询；平台原始时间不用于推断时区或本机延迟。',
    ])
    probe=state.get('mt5_history_probe')
    if isinstance(probe,dict):
        report['mt5_history_probe']=probe
        report['notes'].append('mt5_history_probe为只读历史字段探针：订单、成交和持仓编号已替换为别名；用于比较经纪商返回的字段、类型和关联关系。')
    for g in groups:
        row={'id':group_ids[g['id']], 'mode':choice(g,'mode',('paper','live')),
             'status':choice(g,'status',('opening','open','closing','unwinding','attention','closed')),
             'imported':bool(g.get('imported')), 'symbol':symbol(g.get('symbol')),
             'external_close':bool(g.get('external_close')),
             'mt5_symbol':symbol(g.get('mt5_symbol')),
             'first_leg':choice(g,'first_leg',('binance','mt5')),
             'second_leg':choice(g,'second_leg',('binance','mt5')),
             **numbers(g,'opened_ms closed_ms qty lots contract entry entry_signal exit exit_signal entry_threshold grid_index retry_limit')}
        if g.get('reason'): row.update(safe_reason(g))
        if isinstance(g.get('flat_archive'),dict):
            archive=g['flat_archive']
            row['flat_archive']={**numbers(archive,'checked_ms preview_checked_ms'),
                'historical_status':'unknown','user_confirmed':archive.get('user_confirmed') is True,
                'previous_status':choice(archive,'previous_status',('opening','unwinding','attention')),
                'previous_reason':safe_reason({'reason':archive.get('previous_reason')}),
                **{k:archive.get(k) is True for k in ('exchange_flat','exchange_no_orders','mt5_flat','mt5_no_orders','no_inflight_sends')}}
        if isinstance(g.get('flat_recovery_check'),dict):
            check=g['flat_recovery_check']
            row['flat_recovery_check']={**numbers(check,'checked_ms checks'),
                'state':choice(check,'state',('checking_positions','retrying','manual_confirmation'))}
            if check.get('error_code') in ('LIGHTER_RATE_LIMIT','FLAT_CHECK_FAILED'):
                row['flat_recovery_check']['error_code']=check['error_code']
        if g.get('commission_reference'):
            row['commission_reference']=safe_references(g['commission_reference'])
        if g.get('commission_estimates'):
            row['commission_estimates']=numbers(g['commission_estimates'],'binance_open binance_close mt5_open mt5_close')
        if g.get('pair',{}).get('type') in ('mt5_mt5','exchange_mt5'):
            row['pair']={'type':g['pair']['type']}
            if g['pair']['type']=='exchange_mt5': row['pair']['exchange']=g['pair'].get('exchange','binance') if g['pair'].get('exchange','binance') in ('binance','lighter') else 'unknown'
            row['direction']=g.get('direction','forward') if g.get('direction','forward') in ('forward','reverse') else 'unknown'
            row['entry_source']='manual' if g.get('entry_source')=='manual' else 'auto'
            if g['pair'].get('endpoints'):
                row['pair'].update(mode='terminals',endpoints={leg:terminal_alias(ref) for leg,ref in g['pair']['endpoints'].items() if leg in ('binance','mt5')})
        if g.get('quantity_unit')=='lot':
            row['quantity_unit']='lot';row['leg_contracts']=numbers(g.get('leg_contracts',{}),'binance mt5')
        row['parameters']=numbers(g.get('parameters',{}),'entry_spread_usd entry_lower_usd exit_spread_usd take_contraction_usd max_slippage_usd unwind_slippage_usd max_unhedged_ms max_quote_age_ms max_clock_skew_ms')
        if g.get('conversion'):
            row['leg_profit_currencies']={k:v for k,v in g.get('leg_profit_currencies',{}).items()
                if k in ('binance','mt5') and isinstance(v,str) and re.fullmatch('[A-Z]{3}',v)}
            row['conversion']={**numbers(g['conversion'],'checked_ms'),
                'legs':{leg:numbers(g['conversion'].get('legs',{}).get(leg,{}),'mid gain loss') for leg in ('binance','mt5')}}
        if g.get('leg_lots'):
            row['leg_lots']=numbers(g['leg_lots'],'binance mt5')
            row.update(numbers(g,'index_factor'))
            if g.get('pair_lot_mode') in ('manual','factor'): row['pair_lot_mode']=g['pair_lot_mode']
            row['parameters'].update(numbers(g['parameters'],'index_daily_limit index_trail_start index_trail_gap index_low index_high'))
            for k in ('index_open','index_close','index_risk'):
                if k in g:
                    row[k]=numbers(g[k],'mid low high mean width position count friction strength_5 strength_15 strength_60 momentum_5 momentum_15 momentum_60 peak floor realized floating total')
        row['parameters'].update(exit_parameters(g.get('parameters',{})))
        row['parameters'].update(numbers(g.get('parameters',{}),'entry_confirmation_decimals entry_forward_confirmation_ticks entry_reverse_confirmation_ticks'))
        for direction in ('forward','reverse'):
            field=f'entry_{direction}_confirmation_mode'
            if g.get('parameters',{}).get(field) in ('equal','at_or_better'):
                row['parameters'][field]=g['parameters'][field]
        if type(g.get('parameters',{}).get('entry_spread_guard_enabled')) is bool:
            row['parameters']['entry_spread_guard_enabled']=g['parameters']['entry_spread_guard_enabled']
        row['parameters'].update(numbers(g.get('parameters',{}),'entry_spread_slippage_usd'))
        row['parameters'].update(numbers(g.get('parameters',{}),'entry_recovery_ms entry_completion_slippage_usd'))
        if type(g.get('parameters',{}).get('entry_completion_enabled')) is bool:
            row['parameters']['entry_completion_enabled']=g['parameters']['entry_completion_enabled']
        if isinstance(g.get('entry_completion'),dict):row['entry_completion']=completion_evidence(g['entry_completion'])
        row['parameters'].update(numbers(g.get('parameters',{}),'liquidity_max_usage_percent liquidity_buffer_usd'))
        if type(g.get('parameters',{}).get('liquidity_guard_enabled')) is bool:
            row['parameters']['liquidity_guard_enabled']=g['parameters']['liquidity_guard_enabled']
        for action in ('open','close'):
            if isinstance(g.get('liquidity_'+action),dict):row['liquidity_'+action]=liquidity_evidence(g['liquidity_'+action])
        if isinstance(g.get('entry_spread_guard'),dict):
            guard=g['entry_spread_guard']
            row['entry_spread_guard']=numbers(guard,'signal entry_threshold actual slippage limit time_ms')
            row['entry_spread_guard']['action']=choice(guard,'action',('pause_and_protective_close',))
        if g.get('parameters',{}).get('direction_mode') in ('auto','forward','reverse'):
            row['parameters']['direction_mode']=g['parameters']['direction_mode']
        row.update(numbers(g,'exit_rules_revision'))
        if isinstance(g.get('liquidation_recovery'),dict):
            row['liquidation_recovery']=numbers(g['liquidation_recovery'],'detected_ms armed_ms remaining_mt5 remaining_binance')
        if isinstance(g.get('close_attempts'),dict): row['close_attempts']=numbers(g['close_attempts'],'binance mt5')
        if isinstance(g.get('close_protection'),dict):
            row['close_protection']=numbers(g['close_protection'],'started_ms remaining_mt5 remaining_binance')
        if isinstance(g.get('close_halt'),dict):
            row['close_halt']={**numbers(g['close_halt'],'time_ms retry_limit remaining_mt5 remaining_binance'),
                               'leg':choice(g['close_halt'],'leg',('binance','mt5'))}
        row.update(numbers(g,'cost_check_ms'))
        if type(g.get('costs_verified')) is bool: row['costs_verified']=g['costs_verified']
        if g.get('cost_checks'): row['cost_checks']=safe_checks(g['cost_checks'])
        if isinstance(g.get('deferred_exits'),list):
            row['deferred_exits']=[deferred_marker(m) for m in g['deferred_exits'][-32:] if isinstance(m,dict)]
        if g.get('cost_verification_stage') in ('binance_fees','mt5_fees','binance_funding','verified'):
            row['cost_verification_stage']=g['cost_verification_stage']
        row['costs']=numbers(g.get('costs',{}),'usdt_usd binance_rebate_percent mt5_rebate_percent mt5_short_rebate_percent mt5_short_commission_per_lot_side mt5_commission_per_lot_side')
        for key in ('mt5_fee_auto','mt5_short_fee_auto'):
            if type(g.get('costs',{}).get(key)) is bool: row['costs'][key]=g['costs'][key]
        row['valuation']=numbers(g.get('valuation',{}),'pnl_schema_version binance_pnl_usdt mt5_pnl_usd valuation_fx gross fees estimated_exit_fee net_before_rebate estimated_rebate estimated_rebate_binance estimated_rebate_mt5 net binance_funding mt5_swap carry')
        if g.get('conversion'):
            v=g.get('valuation',{})
            row['valuation'].update(numbers(v,'conversion_checked_ms'))
            for k in ('conversion_stale','realized_pending'):
                if type(v.get(k)) is bool: row['valuation'][k]=v[k]
        if isinstance(g.get('funding_status'),dict):
            row['funding_status']={**numbers(g['funding_status'],'checked_ms attempted_ms from_ms to_ms records'),
                                  'state':choice(g['funding_status'],'state',('verified','pending'))}
        if isinstance(g.get('exit_decision'),dict):
            decision=g['exit_decision']
            row['exit_decision']=numbers(decision,'signal_spread entry_spread contraction target_contraction target_spread min_net_profit estimated_net estimated_net_before_rebate estimated_gross estimated_exit_fee estimated_rebate valuation_fx basket_estimated_net')
            if type(decision.get('require_net_profit')) is bool: row['exit_decision']['require_net_profit']=decision['require_net_profit']
            if isinstance(decision.get('basket_members'),list):
                row['exit_decision']['basket_members']=[group_ids[x] for x in decision['basket_members'][:50] if x in group_ids]
            if decision.get('target_mode') in ('contraction','absolute'): row['exit_decision']['target_mode']=decision['target_mode']
            if isinstance(decision.get('confirmation'),dict):
                row['exit_decision']['confirmation']=numbers(decision['confirmation'],'count required')
                if type(decision['confirmation'].get('ready')) is bool:
                    row['exit_decision']['confirmation']['ready']=decision['confirmation']['ready']
        for action in ('open','close'):
            if 'execution_'+action in g:
                row['execution_'+action]=numbers(g['execution_'+action],'started_ms signal_time_ms signal_spread confirmed_ms elapsed_ms parallel_batches last_dispatch_gap_ms dispatch_gap_ms quote_to_execution_ms entry_preflight_ms entry_depth_ms entry_prepare_ms request_journal_ms close_prepare_ms')
        if g.get('entry_dispatch') in ('serial','parallel'):row['entry_dispatch']=g['entry_dispatch']
        report['groups'].append(row)
    for o in orders:
        result=o.get('result',{})
        row={'id':order_ids[o['id']],'group':group_ids[o['group']],
             'leg':choice(o,'leg',('binance','mt5')),'action':choice(o,'action',('open','close')),
             'symbol':symbol(o.get('symbol')),'imported':bool(o.get('imported')),
             'source':'external' if o.get('source')=='external' else 'adopted' if o.get('imported') else 'program',
             **numbers(o,'requested reference limit slippage fx top_qty created_ms dispatch_ms intent_journal_ms dispatch_queue_ms execution_to_dispatch_ms dispatch_quote_age_ms dispatch_quote_alignment_ms signal_spread signal_time_ms quote_spread actual_spread spread_slippage adverse_slippage close_attempt close_batch')}
        if o.get('dispatch_mode') in ('serial','parallel'): row['dispatch_mode']=o['dispatch_mode']
        if isinstance(o.get('liquidity'),dict):row['liquidity']=liquidity_evidence(o['liquidity'])
        if o.get('platform')=='mt5': row['platform']='mt5'
        if isinstance(o.get('endpoint'),dict):row['endpoint']=terminal_alias(o['endpoint'])
        if o.get('quantity_unit')=='lot': row['quantity_unit']='lot'
        row.update(numbers(o,'contract_size native_position_side'))
        if o.get('slippage_mode') in ('normal','protective'): row['slippage_mode']=o['slippage_mode']
        if o.get('quote_source') in ('cache','refresh'): row['quote_source']=o['quote_source']
        if type(o.get('slippage_exceeded')) is bool: row['slippage_exceeded']=o['slippage_exceeded']
        row['result']={'status':choice(result,'status',('done','pending','unknown')),
                       **numbers(result,'qty price fee fee_verified_ms swap realized_usd request_ms response_received_ms fill_time_ms reconcile_time_ms platform_time_ms retcode ack_volume ack_price')}
        row['result'].update(result_evidence(result))
        pending=result.get('fee_pending_reason')
        if isinstance(pending,str) and pending in COST_CODES and pending!='verified':row['result']['fee_pending_reason']=pending
        if result.get('history_fee_verified') is True:row['result']['history_fee_verified']=True
        if result.get('fee_history_source')=='account':row['result']['fee_history_source']='account'
        if isinstance(o.get('initial_result'),dict): row['initial_result']=result_evidence(o['initial_result'])
        if isinstance(o.get('quantity_adjustment'),dict):
            row['quantity_adjustment']=numbers(o['quantity_adjustment'],'requested adjusted minimum step')
        row['quote_context']={leg:numbers(o.get('quote_context',{}).get(leg,{}),
            'bid ask bid_qty ask_qty time_ms observed_ms source_time_ms') for leg in ('binance','mt5')}
        if isinstance(o.get('entry_completion'),dict):row['entry_completion']=completion_evidence(o['entry_completion'])
        row['reconcile']=numbers(o.get('reconcile',{}),'attempts started_ms next_ms cancel_attempts interval_ms empty_lookups first_empty_ms last_empty_ms')
        rec=o.get('reconcile',{})
        if type(rec.get('background')) is bool: row['reconcile']['background']=rec['background']
        if type(rec.get('cancel_sent')) is bool: row['reconcile']['cancel_sent']=rec['cancel_sent']
        for key in ('first_cancel','last_cancel'):
            if isinstance(rec.get(key),dict):
                cancel=rec[key]
                row['reconcile'][key]={**numbers(cancel,'time_ms elapsed_ms'),
                                       'result':result_evidence(cancel.get('result',{}))}
                if type(cancel.get('returned')) is bool: row['reconcile'][key]['returned']=cancel['returned']
        if type(rec.get('exhausted')) is bool: row['reconcile']['exhausted']=rec['exhausted']
        if isinstance(rec.get('last_query'),dict):
            row['reconcile']['last_query']={**result_evidence(rec['last_query']),
                                          **numbers(rec['last_query'],'time_ms query_ms query_timeout_ms')}
        if isinstance(rec.get('first_unconfirmed_query'),dict):
            first=rec['first_unconfirmed_query']
            row['reconcile']['first_unconfirmed_query']={**result_evidence(first),
                                                        **numbers(first,'time_ms query_ms query_timeout_ms')}
        report['orders'].append(row)
    kinds={'order_intent','order_result','order_reconciled','order_reconcile_retry','order_reconcile_exhausted','costs_verified','cost_verification_pending',
           'group_opening','group_opened','group_closed','exit_signal','exit_deferred','entry_skipped','close_attempt','entry_recovered','opening_fee_verified'}
    for event in events:
        data=event.get('data') or {}
        if event.get('kind') in ('control_mode_changed','manual_entry_requested','manual_entry_result'):
            clean={}
            if data.get('control_mode') in ('auto','manual_entry','manual'):clean['control_mode']=data['control_mode']
            if data.get('direction') in ('forward','reverse'):clean['direction']=data['direction']
            if data.get('state') in ('accepted','submitted','blocked','check_required'):clean['state']=data['state']
            gid=group_ids.get(data.get('group'))
            if gid:clean['group']=gid
            report['events'].append(dict(kind=event['kind'],**numbers(event,'time'),data=clean))
            continue
        if event.get('kind')=='native_pair_connect':
            stages=('准备连接','初始化 MT5 执行会话','核验卖出品种规格','核验买入品种规格',
                    '读取账户与交易权限','初始化 MT5 行情会话','读取双品种首轮报价','启用行情与后台观察','双品种行情已连接')
            clean={**numbers(data,'started_ms elapsed_ms'),'state':choice(data,'state',('connecting','connected','failed'))}
            if data.get('stage') in stages: clean['stage']=data['stage']
            clean['timings']=[{'stage':row['stage'],**numbers(row,'elapsed_ms')}
                              for row in data.get('timings',[])[:10] if isinstance(row,dict) and row.get('stage') in stages]
            report['events'].append({'kind':event['kind'],**numbers(event,'time'),'data':clean})
            continue
        if event.get('kind') in ('boot','start','pause','reconciled','paper_reconciled','auto_reconciled_flat','close_requested'):
            row={'kind':event['kind'],**numbers(event,'time'),'data':{}}
            if event['kind']=='pause': row['data'].update(pause_evidence(data))
            elif event['kind']=='boot': row['data'].update(safe_reason({'reason':'程序重启'}))
            elif data.get('reason'): row['data'].update(safe_reason(data))
            if data.get('mode') in ('live','paper'): row['data']['mode']=data['mode']
            gid=group_ids.get(data.get('group'))
            if gid: row['data']['group']=gid
            report['events'].append(row)
            continue
        if event.get('kind')=='old_unknown_auto_check':
            related=[group_ids[x] for x in data.get('groups',[]) if x in group_ids]
            if related:
                check={**numbers(data,'checked_ms checks'),'groups':related,
                    'state':choice(data,'state',('checking_positions','retrying','manual_confirmation'))}
                if data.get('error_code') in ('LIGHTER_RATE_LIMIT','FLAT_CHECK_FAILED'):check['error_code']=data['error_code']
                report['events'].append({'kind':event['kind'],**numbers(event,'time'),'data':check})
            continue
        if event.get('kind') in ('external_position_changed','external_close_backfilled','external_orders_resolved','recovery_flat_confirmed','liquidation_protection_armed','old_unknown_flat_archived'):
            related=[group_ids[x] for x in data.get('groups',[]) if x in group_ids]
            if related: report['events'].append({'kind':event['kind'],**numbers(event,'time'),'data':{'groups':related}})
            continue
        if event.get('kind')=='exit_rules_updated':
            changes=[]
            for change in data.get('changes',[])[:50]:
                gid=group_ids.get(change.get('group'))
                if gid:changes.append({'group':gid,**numbers(change,'revision'),
                                       'before':exit_parameters(change.get('before',{})),
                                       'after':exit_parameters(change.get('after',{})),
                                       'rebates_before':numbers(change.get('rebates_before',{}),'binance_rebate_percent mt5_rebate_percent'),
                                       'rebates_after':numbers(change.get('rebates_after',{}),'binance_rebate_percent mt5_rebate_percent')})
            if changes:report['events'].append({'kind':'exit_rules_updated',**numbers(event,'time'),'data':{'changes':changes}})
            continue
        if event.get('kind')=='entry_spread_guard_triggered':
            gid=group_ids.get(data.get('group'))
            if gid:report['events'].append({'kind':event['kind'],**numbers(event,'time'),
                'data':dict(group=gid,**numbers(data,'signal entry_threshold actual slippage limit time_ms'),
                            **safe_reason(data))})
            continue
        if event.get('kind') not in kinds: continue
        oid=order_ids.get(data.get('id'));gid=group_ids.get(data.get('group'))
        if oid is None and gid is None: continue
        row={'kind':event['kind'],**numbers(event,'time'),
             'data':numbers(data,'attempt close_attempt close_batch query_ms query_timeout_ms signal_spread entry qty net_estimate fee entry_spread contraction target_contraction target_spread min_net_profit estimated_net estimated_net_before_rebate estimated_gross estimated_exit_fee estimated_rebate valuation_fx basket_estimated_net')}
        if data.get('cost_checks'):row['data']['cost_checks']=safe_checks(data['cost_checks'])
        if event['kind']=='exit_deferred' and isinstance(data.get('marker'),dict):
            row['data']['marker']=deferred_marker(data['marker'])
            row['data']['liquidity']=liquidity_evidence(data.get('liquidity'))
        if data.get('dispatch_mode') in ('serial','parallel'): row['data']['dispatch_mode']=data['dispatch_mode']
        if data.get('leg') in ('binance','mt5'): row['data']['leg']=data['leg']
        if data.get('slippage_mode') in ('normal','protective'): row['data']['slippage_mode']=data['slippage_mode']
        if isinstance(data.get('result'),dict): row['data']['result']=result_evidence(data['result'])
        if data.get('reason'): row['data'].update(safe_reason(data))
        if oid: row['data']['order']=oid
        if gid: row['data']['group']=gid
        report['events'].append(row)
    report['entry_observations']=PROCESS_ENTRY_OBSERVATIONS.snapshot(terminal_alias)
    report['notes'].append('entry_observations为本次连接内实际策略评估的开仓证据，内存最多512段；每段记录对应方向的真实可成交价差、当前生效阈值、到价与阻拦原因、首末样本和方向极值。pool_rank表示候选筛选，engine表示执行条件检查，preflight表示下单前复查；ENTRY_SUBMIT仅表示进入开仓流程，不保证成交。反向仍统一使用A Ask−B Bid≤下限；P为本段内匿名配对，端点T与组内别名一致。连续报价确认的规则、当前计数及要求次数随评估样本导出；仅统计策略实际取用的新源报价，不代表所有平台 tick 均被处理。记录不写盘、不新增平台查询；重新连接/重启清空，图表触线但未被策略取用的瞬时行情不能还原。')
    return report


_CURRENT_TRANSPORT=None


def register_transport(stream,pump=None):
    global _CURRENT_TRANSPORT, _CURRENT_QUOTE_PUMP
    _CURRENT_TRANSPORT=stream
    _CURRENT_QUOTE_PUMP=pump


def transport_snapshot(stream):
    """Only fixed transport labels; never export exception text or URLs."""
    if stream is None or not callable(getattr(stream,'status',None)):return {}
    sample=stream.status();result={}
    for key,allowed in [('state',('idle','connecting','subscribed','streaming','reconnecting','unavailable','closed')),
                        ('route',('proxy','direct'))]:
        if sample.get(key) in allowed:result[key]=sample[key]
    for key in ('reconnects','last_received_ms'):
        value=sample.get(key)
        if type(value) is int and value>=0:result[key]=value
    error=str(sample.get('error') or '')
    result['error_code']=('REGION_RESTRICTED' if '20558' in error else 'CLIENT_MISSING' if '未安装' in error else
        'TIMEOUT' if 'Timeout' in error or '超时' in error else 'CONNECTION_ERROR' if error else 'NONE')
    result['exchange']='lighter' if hasattr(stream,'market_id') else 'binance'
    history=getattr(stream,'interruption_snapshot',None)
    if callable(history):result['interruptions']=safe_interruptions(history())
    heartbeat=getattr(stream,'heartbeat_snapshot',None)
    if callable(heartbeat):result['heartbeat']=safe_stream_context(heartbeat())
    if callable(getattr(stream,'activity_snapshot',None)):result['activity']=stream_evidence(stream)
    timing=getattr(stream,'receive_timing',None)
    if isinstance(timing,PhaseTrace):result['receive_timing']=timing.snapshot()
    return result


def export_report(path):
    from trading_store import storage_snapshot
    # Separate read connection: never enter Store.lock or TradingRuntime.lock.
    # WAL readers do not block order-intent commits. Only one click reads data.
    db=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=1)
    try:
        db.execute('BEGIN')
        row=db.execute('SELECT value FROM state WHERE id=1').fetchone()
        events=[{'time':r[0],'kind':r[1],'data':json.loads(r[2])} for r in db.execute(
            'SELECT time,kind,data FROM events ORDER BY id DESC LIMIT 2000')]
        state=json.loads(row[0]) if row else {}
    finally:
        db.close()
    report=build_report(state,events)
    report['market_transport']=transport_snapshot(_CURRENT_TRANSPORT)
    report['pipeline_timing']=pipeline_snapshot()
    report['notes'].append('pipeline_timing与market_transport.receive_timing仅含本机固定操作标签、墙钟时间及单调耗时：接收阶段/解析/盘口应用/通知回调、行情采集、历史写入、REST派发与后台启动/完成、共享锁当前占用及等待者。各阶段保留最近64条慢事件，锁保留96条，REST保留32次完成记录；统计最大值覆盖本对象生命周期。receive包含Socket读取、库内控制帧处理与线程调度等待，不能单独区分平台、代理、网络或本机调度；book_apply旧字段包含回调，新receive_timing分开book与callback。runtime_lock记录外层占用及当前嵌套操作；快照不取得交易锁，不查询平台、不逐报价写数据库。refresh_policy记录提前量、补取间隔与额度预留/退避决策；仅在报价老化或缺失时加快补取，实际派发仍受原额度硬限制及单飞约束，不保证填满所有灰带。报价仍用原接收时间与原有效性限制，不使用新请求时间刷新旧行情。记录跨段不能证明因果；重新连接清空行情诊断，锁诊断随进程清空，淘汰与旧版证据不能追补。')
    report['notes'].append('refresh_policy.urgent 表示报价已失效后的恢复补取：Lighter 日常补取保留12个普通查询位，恢复时保留6个；原普通/交易优先硬额度及退避不变。dispatch_progress保留Lighter本机SDK、签名/发送阶段及已有私有成交推送到达时间；后续核对复用仍在运行的原发送记录，不重发、不增加查询。仅保留本会话最近128次发送，重启或淘汰后不追补；stage为采样瞬间状态，时间差包含本机调度，不能单独确定平台或代理耗时。')
    report['notes'].append('Lighter在签名前后及实际send_tx前复查原请求时限，开仓还复查原报价有效期。expired_before_send及blocked_reason=deadline/quote_expired表示已在本机发送前拦截；submitted=false只在能够证明没有进入发送时记录，可在后续原单核对中回填。nonce_recovery表示未使用的SDK签名序号释放失败，本会话后续下单被拦截，需重新连接。已进入发送的请求仍核对原ID，空查询结果不证明未成交。sdk_failure仅保留nonce/signing/before_send/sending/response/sdk/nonce_recovery等固定阶段、白名单异常类型、可取得的HTTP或SDK数字状态及错误有无，不含错误正文、签名或凭据；缺失不表示没有异常。')
    report['connection']=connection_snapshot()
    if report['connection'].get('exchange')=='lighter':
        from lighter_broker import REQUEST_BUDGET
        report['exchange_request_budget']=REQUEST_BUDGET.status()
        report['order_transport']=order_transport_snapshot()
        report['notes'].append('order_transport为本进程最近建立的 Lighter 私有订单推送通道缓存状态与计数，不增加查询；ready表示订阅就绪，不保证下一笔即时推送。回执confirmation_source区分私有推送、缓存、REST与复用撤单核对终态。lighter_signer_queue_ms为签名通道排队，lighter_sign_ms为本机签名与签名结果解码，lighter_send_tx_ms为SDK原有send_tx调用至返回（含HTTP/平台等待，不是纯网络耗时）。sdk_send包含SDK准备、签名及发送，send_wait为调用者等待HTTP或推送返回，confirmation_wait为后续原单确认；阶段包含或重叠，不能全部相加，也不是撮合耗时。推送先返回或超时后仍在后台结束的发送，尚未结束的阶段可缺失，不能当作零；latency仅汇总初始回执已有阶段。')
    report['exchange_fee_reference']=exchange_fee_reference.snapshot()
    report['notes'].append('exchange_fee_reference为当前连接采用的单边百分比费率及来源：verified=账户核验、manual=手填、fallback=自动读取失败后备用估算、estimate=纸面估算；error_code仅为固定分类。盘口证据中的fee_basis与费用拆分记录当次判断依据，非实际扣费。后台核验仅供后续新组，已有组费用保持锁定；不含账户、凭据、原始回执或错误原文。')
    report['notes'].append('connection为本进程最近一次交易所/MT5连接尝试，stage为当前步骤，timings为已结束步骤耗时，elapsed_ms为本机单调总耗时；失败可保留旧连接。exchange_request_budget为 Lighter 本地滚动限流计数与等待时间，不代表平台额度。runtime是数据库最后提交状态，旧暂停原因不代表本次连接错误；不含配置原文、凭据或错误原文，不增加平台查询。')
    report['notes'].append('长期未知、零成交且本组无已确认剩余敞口的原订单逐步每10/30/60秒后台核对；reconcile.interval_ms和next_ms为本轮调度，background表示已进入旧单低频核对。已知部分成交、挂单及本组已确认敞口继续快速处理。ORDER_LOOKUP_EMPTY只表示查询未匹配原订单，不证明未发送或未成交；LIGHTER_RATE_LIMIT和retry_after_ms为本机查询频率保护。background_limit/background_retry_ms为旧单后台查询的较低预算上限及等待时间，不占用为普通账户检查和近期订单保留的全部额度。')
    report['notes'].append('market_transport为导出时当前连接的内存行情通道状态、重连次数及固定错误分类；Lighter新采集的interruptions最多保留本次行情连接最近32次异常时间、固定原因及后续首轮有效盘口恢复时间。context仅在异常时记录接收阶段、消息类型与长度、是否为空、固定内容形态、解析错误位置、关闭码、原因长度及固定分类、连接及上次消息/盘口时间间隔和序列校验数值；字节载荷以字节计、文本以字符计，无原文或前缀，形态不证明故障来源。REMOTE_CLOSE为收到关闭帧，EMPTY_MESSAGE为空数据消息；关闭码不能单独确定平台或代理故障。data_messages/book_messages/app_pings为本次socket连接的数据消息/有效盘口/应用心跳数，不是连续报价确认次数。heartbeat为当前socket的协议保活计数及本机时间，client_pings/control_pings/control_pongs分别为主动发送ping、收到协议ping及pong次数，heartbeat_rtt_ms只统计匹配本次ping的响应；HEARTBEAT_TIMEOUT表示匹配响应超时。协议心跳不刷新盘口年龄、不触发报价通知，关闭原因分类仅匹配timeout或shutdown字样，不单独证明故障来源。该历史仅在内存，重启或重新连接整个组合清空；不新增平台请求，不含原始错误、代理地址或凭据，旧日志与已淘汰历史不能追补。runtime.last_pause.cause及pause事件为暂停时记录的异常来源、固定错误分类、类型及可取得的HTTP状态码，复用原有暂停事务；行情恢复不会改写该次原因，缺字段不代表没有错误。')
    report['storage']=storage_snapshot(path)
    report['notes'].append('storage为导出时数据所在磁盘的可用空间及数据库/WAL/SHM大小，单位字节；按需读取，不增加下单路径的磁盘检查，不含数据目录路径。')
    aliases={g['id']:'G'+str(i+1) for i,g in enumerate(state.get('groups',[])[-200:])}
    report['exit_observations']=PROCESS_EXIT_OBSERVATIONS.snapshot(aliases)
    report['notes'].append('exit_observations为本次连接内策略实际检查过的退出条件，最多512段；原因、规则或报价有效性改变及每30秒开启新段，first/latest为该段首末证据，samples累计检查次数，min_exit_spread/max_net为段内极值，极值未必同时出现。仅用限量内存，不增加平台请求或日志提交；重启/重新连接清空。报价无效、恢复等待等提前返回不重新估值，缺少net不能当作零。规则中revision对应当时锁定版本，整篮子按加权入场与篮子净收益检查。图表记录与策略取样独立；未被策略取用的瞬时行情、导出前旧版未采集的瞬间及已淘汰段无法还原。内存与持久化快照不是原子快照，未映射组仅统计数量。')
    report['latency']=PROCESS_LATENCY.snapshot()
    report['quote_health']=PROCESS_QUOTE_HEALTH.snapshot()
    report['notes'].append('quote_health.schema_version=2：新采集的无效报价和等待段含 exchange_stream，关联当时的连接状态、路由、消息/盘口计数、上次消息类型、距上次消息/盘口/匹配pong的单调耗时及JSON解析/盘口应用耗时。恢复后记录recovered_ms与recovery（有效组合首见时间、采用WS或REST及当时通道证据），恢复后再次无效另起一段；这些时间不等于断线持续时间。a_quote_role=rest_cache时a_age_ms仅为被排除的REST缓存年龄，实际WS停更看since_last_book_ms。refresh_failure含固定异常类型、分类与HTTP状态；refresh_cause保留可取得的底层超时、DNS、TLS等固定分类，不含原始错误、载荷或地址。refresh_trigger表示提前补取因接近年龄/时间差上限或WS不可用，补取复用原有单飞后台线程和查询额度；Lighter恢复阶段按refresh_policy调整提前量与间隔，失败不使仍可用的WS报价失效。连接在线、pong正常但盘口未更新不能单独确定平台或代理故障；接收前的排队及未同步的平台发送时间不能由本机证据还原。新增证据只在当前连接采集，旧导出不能追补。')
    report['notes'].append('quote_health为当前进程交易所+MT5行情接收端生成的无效报价及刷新等待证据，最多256段；A为交易所腿、B为MT5腿，STALE表示该腿首见报价年龄超限，LOCAL_SKEW表示双边本机接收时间差超限，FUTURE表示本机收到时间异常。stage=waiting_exchange表示未生成价差、等待新鲜交易所报价；refresh_in_flight/refresh_elapsed_ms/refresh_request_ms/refresh_retry_ms分别表示补取中、本次进行中耗时、上次完成请求耗时和重试等待，refresh_requests/failures为本次连接累计次数，refresh_error_code仅固定分类；缓存年龄不是请求耗时。wait_elapsed_ms为持续等待的单调耗时；同状态等待最多每秒采集一次，不算报价确认或策略报价延迟样本。first/latest记录原因、当时限制及两侧年龄；同原因、限制及阶段最多合并30秒，首末之间不保证持续无效，不代表断线时长。P为本字段内部匿名配对编号；不含账号、口令或错误原文。只用限量内存，不增加平台请求或日志提交；重新连接后清空，旧日志与未采集瞬间不能追补。')
    report['notes'].append('latency为当前进程内每阶段最近最多512个样本的中位数、P95、P99、最大值和最新值，重启或重新连接清空，mode区分纸面与实盘；P99少于100个样本时标记p99_low_sample，不可视为稳定结论。不增加平台查询或日志提交。strategy_cycle包含锁内整轮调度，strategy_lock_wait为调度线程取得共享锁的等待；strategy_pass为一次engine.tick，含执行与确认，decision为条件评估及估值。confirmation_lag为计划核对到期后的额外等待，confirmation_query为核对查询阶段耗时，可能复用已有回执。')
    report['notes'].append('quote_pickup为本进程发布双边报价至首次策略取用的单调时钟耗时；quote_wait及两边quote_age沿用本机接收墙钟计算，不能当作跨平台网络延迟。counters中quote_push/poll/unknown为策略首次取用的报价样本传输方式，非收包率；binance/mt5在双MT5模式分别代表A/B腿。')
    report['notes'].append('mt5_push_parse/accept/notify分别为Python读到完整一行后解析校验、缓存更新及唤醒通知耗时；不含操作系统或Socket缓冲区中读出前的排队。binance/mt5_push_to_publish及push_to_strategy为对应腿完整消息读出至组合发布及首次策略取用，复用未变化腿时包含其缓存停留；均使用Python单调时钟。Lighter公开WebSocket在JSON解析前记录收包起点，归入binance_quote_push；这些字段不能测量平台发送前等待或公网单程延迟，不参与报价有效性或连续确认判断。mt5_ea_prepare/send由EA自己的单调时钟测量，随下一条报价报告上一次成功发送，send含编码及SocketSend调用；不是经纪商到终端或跨进程传输延迟，旧EA缺少时留空。')
    report['notes'].append('execution_to_dispatch_ms为本进程本次开/平仓流程开始至该腿调用适配器的单调耗时，execution_open.dispatch_gap_ms为两腿发送间隔；quote_to_execution_ms为触发报价发布至该流程开始的单调耗时。重启缺少计时起点则留空。receipt_handling_wait为收到回报到主线程处理前的等待；result_journal为原有回报落盘耗时。每笔初始回执及其timings可对照actual_spread/spread_slippage，不把后续核验替换后的回执当作初始请求。')
    report['notes'].append('dispatch_quote_age_ms为调用适配器时该腿参考报价的本机年龄，dispatch_quote_alignment_ms为双边参考报价的本机收到时间差；缺少 observed_ms 则留空。两者不使用平台原始时钟，不代表网络传输延迟或成交延迟。')
    report['notes'].append('MT5的terminal_roundtrip包含工作进程内部阶段；worker_submit包含preflight、order_check、order_send和fill_normalize；request还包含适配器处理。上述计时以及strategy_cycle/strategy_pass是包含关系，不能相加；order_send也不等于纯网络耗时。counters中的full_fill/partial_fill/zero_fill/unconfirmed仅统计直接回执，不表示后续对账的最终结果。')
    return report
