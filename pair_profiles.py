"""Credential-free combination presets. Activation is gated by the runtime, not this file."""
import index_hedge
import copy
import re
import uuid
from pair_instruments import pair_info,pool_pair
from entry_confirmation import DEFAULTS as CONFIRMATION_DEFAULTS
from entry_completion import DEFAULTS as COMPLETION_DEFAULTS


def capture(config):
    info=pair_info(config)
    return {**info, **({'mt5_pool':copy.deepcopy(config['mt5_pool'])} if pool_pair(config) else {}), 'symbol':config['symbol'],
            'strategy':copy.deepcopy(config['strategy']), 'costs':copy.deepcopy(config['costs']),
            'risk_alerts':copy.deepcopy(config.get('risk_alerts',{})),
            'execution':{**{k:config['execution'][k] for k in ('mode','entry_leg','poll_ms','magic','close_retry_limit')},
                         'entry_dispatch':config['execution'].get('entry_dispatch','auto'),
                         'mt5_quote_poll_ms':config['execution'].get('mt5_quote_poll_ms',50)}}


def catalogue(config, saved):
    rows=copy.deepcopy(saved.get('profiles',[]))
    active=capture(config)
    rows=[active if x.get('id')==active['id'] else x for x in rows]
    if not any(x.get('id')==active['id'] for x in rows): rows.insert(0,active)
    return dict(active_id=active['id'],profiles=rows)


def clean_profile(body, config):
    p=capture(config)
    p['id']=body.get('id') or uuid.uuid4().hex[:12]
    if not isinstance(p['id'],str) or not re.fullmatch(r'[a-zA-Z0-9_-]{1,40}',p['id']):
        raise ValueError('组合标识无效')
    p['name']=str(body.get('name','')).strip()
    if not 1<=len(p['name'])<=60: raise ValueError('组合名称需为 1～60 个字符')
    p['type']=body.get('type','exchange_mt5')
    p['exchange']=body.get('exchange','binance')
    if p['exchange'] not in ('binance','lighter'): raise ValueError('请选择已支持的交易所')
    if p['type'] not in ('exchange_mt5','mt5_mt5'): raise ValueError('组合类型无效')
    for key in ('short_symbol','long_symbol'):
        value=str(body.get(key,'')).strip()
        if not re.fullmatch(r'[\w.#+/-]{1,40}',value): raise ValueError('请填写终端中的完整品种名')
        p[key]=value
    is_pool=p['type']=='mt5_mt5' and body.get('mode')=='pool'
    p.pop('mode',None);p.pop('mt5_pool',None)
    if (is_pool or p['type']!='mt5_mt5' or p['id']!=pair_info(config)['id'] or
            any(p[k]!=pair_info(config)[k] for k in ('short_symbol','long_symbol'))):
        p.pop('index_factor',None)
        for k in index_hedge.DEFAULTS: p['strategy'].pop(k,None)
    if is_pool:
        from mt5_pool_config import clean_pool
        p['mode']='pool'
        inherited=config.get('mt5_pool') if body.get('id')==pair_info(config)['id'] else None
        p['mt5_pool']=clean_pool(body.get('mt5_pool') or inherited or dict(endpoints=[
            dict(id='t1',name='MT5 A',symbol='XAUUSD'),dict(id='t2',name='MT5 B',symbol='XAUUSD')]))
        upper=p['strategy']['entry_spread_usd']
        p['strategy'].update(direction_mode='auto',entry_lower_usd=min(-max(1,abs(upper)),upper-1),grid_enabled=False,exit_mode='group')
        from mt5_pool_config import seed_rules
        p['mt5_pool']=seed_rules(p['mt5_pool'],p['strategy'])
    if p['type']=='mt5_mt5' and p['short_symbol']==p['long_symbol'] and not is_pool: raise ValueError('两条腿不能是同一品种')
    if p['type']=='exchange_mt5' and not re.fullmatch(r'[A-Z0-9]{2,24}' if p['exchange']=='lighter' else r'[A-Z0-9]{5,24}',p['short_symbol']):
        raise ValueError('请填写交易所完整黄金永续合约名，连接时核验实际标的与数量规则')
    p['symbol']=p['short_symbol'];p['quantity_unit']='lot' if p['type']=='mt5_mt5' else 'oz'
    # New profiles copy reviewed parameters; they never inherit a running/armed state.
    if p['id']!=pair_info(config)['id']:
        p['execution']['magic']=9120000+int(uuid.uuid4().hex[:6],16)%10000000
        if p['type']=='mt5_mt5' and not config.get('pair',{}).get('type')=='mt5_mt5':
            p['strategy']['direction_mode']='auto'
            p['strategy']['entry_lower_usd']=-max(1,abs(p['strategy']['entry_spread_usd']))
    if p['exchange']=='lighter' and config.get('pair',{}).get('exchange','binance')!='lighter':
        p['costs'].update(usdt_usd=1.,usdt_usd_auto=True,binance_fee_auto=True,binance_rebate_percent=0.)
    return p


def activate(config, profile):
    c=copy.deepcopy(config)
    c['pair']={k:profile[k] for k in ('id','name','type','short_symbol')}
    if profile['type']=='exchange_mt5': c['pair']['exchange']=profile.get('exchange','binance')
    c.pop('mt5_pool',None)
    if profile.get('mode')=='pool':
        c['pair']['mode']='pool';c['mt5_pool']=copy.deepcopy(profile['mt5_pool'])
    c['symbol']=profile['short_symbol'];c['mt5']['symbol']=profile['long_symbol']
    # Older saved profiles may predate newly added strategy controls.
    c['strategy']=copy.deepcopy(config.get('strategy',{}));c['strategy'].update(copy.deepcopy(profile.get('strategy',{})))
    saved_strategy=profile.get('strategy',{})
    for k in index_hedge.DEFAULTS:
        if k not in saved_strategy: c['strategy'].pop(k,None)
    c['strategy'].update({k:copy.deepcopy(saved_strategy.get(k,v)) for k,v in COMPLETION_DEFAULTS.items()})
    if 'entry_completion_slippage_usd' not in saved_strategy:
        c['strategy']['entry_completion_slippage_usd']=saved_strategy.get('max_slippage_usd',c['strategy'].get('max_slippage_usd',.5))
    c['strategy'].update({k:copy.deepcopy(saved_strategy.get(k,v)) for k,v in CONFIRMATION_DEFAULTS.items()})
    c['strategy']['entry_spread_guard_enabled']=saved_strategy.get('entry_spread_guard_enabled',False)
    c['strategy']['entry_spread_slippage_usd']=saved_strategy.get('entry_spread_slippage_usd',
        saved_strategy.get('max_slippage_usd',c['strategy'].get('max_slippage_usd',.5)))
    c['costs']=copy.deepcopy(profile.get('costs',config.get('costs',{})))
    c['risk_alerts']=copy.deepcopy(profile.get('risk_alerts',{}))
    c['execution'].update(copy.deepcopy(profile['execution']))
    c['execution']['entry_dispatch']=profile['execution'].get('entry_dispatch','auto')
    c['execution']['mt5_quote_poll_ms']=profile['execution'].get('mt5_quote_poll_ms',50)
    if profile['type']=='mt5_mt5':
        c['costs'].update(usdt_usd=1.,usdt_usd_auto=False,binance_fee_auto=False)
        if c['mt5']['adapter']!='paper': c['mt5']['adapter']='native'
    return c
