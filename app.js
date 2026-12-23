const $ = id => document.getElementById(id);
const bindings = {
  mt5: {adapter:'mt5-adapter', symbol:'mt5-symbol', terminal_path:'terminal-path', mcp_url:'mcp-url', account:'account', server:'mt5-server'},
  strategy: {liquidity_max_usage_percent:'liquidity-usage',liquidity_buffer_usd:'liquidity-buffer',exit_confirmation_ticks:'exit-confirm-ticks',entry_forward_confirmation_ticks:'entry-confirm-ticks',entry_reverse_confirmation_ticks:'entry-confirm-ticks',entry_confirmation_decimals:'entry-confirm-decimals',mt5_lots:'lots', entry_spread_usd:'entry', take_contraction_usd:'take', max_groups:'max-groups', max_quote_age_ms:'max-age', max_clock_skew_ms:'max-clock-skew', max_unhedged_ms:'max-unhedged', max_slippage_usd:'slippage', unwind_slippage_usd:'unwind-slippage', entry_spread_slippage_usd:'entry-spread-slippage', grid_spacing_usd:'grid-spacing', grid_max_adds:'grid-adds'},
  risk_alerts: {binance_warning_distance_percent:'risk-binance-warning',binance_danger_distance_percent:'risk-binance-danger',mt5_warning_margin_level_percent:'risk-mt5-warning',mt5_danger_margin_level_percent:'risk-mt5-danger'},
};
Object.assign(bindings.strategy,{entry_recovery_ms:'entry-recovery-ms',entry_completion_slippage_usd:'entry-completion-slippage'});
const DRAFT_KEY = 'GoldPairLocal.configDraft.v2';
const LEGACY_DRAFT_KEY = 'GoldPairLocal.configDraft.v1';
const SECRET_IDS = new Set(['trading-api-key','trading-api-secret','mt5-mcp-token','lighter-private-key']);
const dirtyFields = new Set();
const dirtySecrets = new Set();
const indexDefaults={enabled:false,factor:1,low:30,high:70,zone:'Asia/Shanghai',start:'00:00',end:'00:00',trail_start:0,trail_gap:0,daily_limit:0,daily_action:'pause'};
const indexField=k=>'index-'+k.replaceAll('_','-');
const sizingIds=['lot-mode','lots','lots-b','index-factor'];
let checkedSizing=null;
function indexForm(){
  if($('lot-mode-field').hidden)return {};
  const mode=value('lot-mode'),fields={pair_lot_mode:mode};
  if(mode==='manual')fields.pair_lots_b=Number(value('lots-b'));
  if(mode==='factor')fields.index_factor=Number(value('index-factor'));
  if(!$('index-settings').hidden)for(const [k,v] of Object.entries(indexDefaults)){
    if(k==='factor')continue;
    const input=$(indexField(k));
    fields['index_'+k]=k==='enabled'?input.checked:typeof v==='number'?(input.value===''?null:Number(input.value)):input.value;
  }
  return fields;
}
function indexConfigure(c){
  const p=c.pair||{},a=p.short_symbol,b=c.mt5.symbol;
  const family=x=>String(x).match(/(?:(?:US|DJI?|DOW)[._-]?30|(?:US|SPX?)[._-]?500|(?:US|NAS|NASDAQ)[._-]?100)(?![0-9])/i)?.[0].match(/[0-9]+/)[0];
  const single=p.type==='mt5_mt5'&&p.mode!=='pool'&&!p.endpoints;
  checkedSizing=null;
  $('lot-mode-field').hidden=$('lot-mode-help').hidden=!single;
  $('lot-mode').value=c.strategy.pair_lot_mode??(c.strategy.index_enabled?'factor':'equal');
  $('lots-b').value=c.strategy.pair_lots_b??c.strategy.mt5_lots;
  const box=$('index-settings');
  box.hidden=!(single&&family(a)&&family(b));
  const preset=family(a)==='30'&&family(b)==='500';
  for(const [k,v] of Object.entries(indexDefaults)){
    const input=$(indexField(k));
    if(k==='enabled')input.checked=!box.hidden&&c.strategy.index_enabled===true;
    else input.value=c.strategy['index_'+k]??(k==='factor'&&preset?7:v);
  }
  $('index-hint').textContent='手数和价差公式由「每组数量与配平」决定。关闭指数监控不改变配比。';
  syncIndex();
}
function syncIndex(){
  const single=!$('lot-mode-field').hidden,mode=value('lot-mode');
  $('index-fields').hidden=$('index-settings').hidden||!$('index-enabled').checked;
  $('lots-b-field').hidden=!single||mode!=='manual';
  $('lot-factor-field').hidden=!single||mode!=='factor';
  if(!single)return;
  const a=value('mt5-short-symbol'),b=value('mt5-symbol');
  const title=(id,text)=>{
    const node=[...($(id).closest?.('label')?.childNodes||[])].find(x=>x.nodeType===3&&x.textContent.trim());
    if(node)node.textContent=text;
  };
  title('lots',mode==='equal'?'每组每腿手数（两腿相同）':`A · ${a} 手数`);
  title('lots-b',`B · ${b} 手数`);
  $('lots').min='0.000001';$('lots').max='10000';$('lots').step='any';
  $('pair-active-detail').textContent='同一 MT5 · '+({equal:'双腿相同手数',manual:'自定义双腿手数',factor:'按系数换算手数'}[mode]);
  $('lot-mode-help').textContent=mode==='equal'?'价差为 A − B。相同手数不一定代表相同点值。':
    (mode==='manual'?'按两腿实际点值反推 K。':'填写 A 手数和 K，按两腿每手点值换算 B 手数。')+
    '总手数上限按 A 计，B 允许的价格滑点为设定值 ÷ K。请核对入场与退出阈值，重新连接后生效。';
}
const sectionFields = {
  mt5: new Set([...Object.values(bindings.mt5), 'mt5-mcp-token']),
  lighter:new Set(['lighter-account-index','lighter-api-key-index','lighter-private-key','lighter-proxy']),
  binance: new Set(['symbol','recv-window','binance-proxy','trading-api-key','trading-api-secret']),
  execution: new Set(['exec-mode','entry-leg','entry-dispatch','mt5-quote-poll-ms','poll-ms','magic','close-retries']),
  strategy: new Set([...sizingIds,...Object.keys(indexDefaults).map(indexField),...Object.values(bindings.strategy),'entry-completion-on','entry-confirm-mode','entry-spread-guard-on','liquidity-guard-on','grid-enabled','cooldown','max-total','exit-mode','target-mode','native-dynamic-reference','native-reference-window','native-entry-deviation',
    'absolute-exit','direction-mode','entry-lower','require-net','min-net','group-loss-on','group-loss','total-loss-on','total-loss','max-hold','rollover-guard-on','rollover-utc-hour','rollover-utc-minute','rollover-guard-minutes']),
  risk_alerts: new Set(Object.values(bindings.risk_alerts)),
};
let credentialsDirty = false;
let configPairId='legacy',configPairName='当前组合',configContext='';
let saveQueue = Promise.resolve();
let revision = 0, busy = false, loaded = false, hasResult = false, planTimer, planGeneration=0, saveTimer, autoSaving=false, publicIpValue='';
let pollBusy = false;
window.goldPairUiBusy = false;
let uiBusyCount=0;
function setUiBusy(delta) {
  uiBusyCount=Math.max(0,uiBusyCount+delta);window.goldPairUiBusy=uiBusyCount>0;
  window.dispatchEvent(new Event('gold-busy-changed'));
}
const value = id => $(id).value.trim();
const message = (id, text, error=false) => {
  $(id).textContent = text;
  $(id).classList.toggle('error', error);
};
for (const button of document.querySelectorAll('[data-toggle-secret]')) {
  button.addEventListener('click', () => {
    const input=$(button.dataset.toggleSecret);
    const showing=input.type==='password';
    input.type=showing?'text':'password';
    button.setAttribute('aria-pressed',String(showing));
    const name=input.id==='trading-api-key'?'API Key':input.id==='trading-api-secret'?'Secret Key':'MCP Token';
    const label=(showing?'隐藏 ':'显示 ')+name;
    button.setAttribute('aria-label',label);
    button.title=label;
  });
}
async function api(path, body) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 30000);
  try {
  const response = await fetch(path, {
    signal: controller.signal,
    method: body === undefined ? 'GET' : 'POST',
    headers: {'Content-Type':'application/json', 'X-Local-App':'GoldPairLocal'},
    body: body === undefined ? undefined : JSON.stringify(body),
    cache: 'no-store',
  });
  const result = await response.json();
  if (!response.ok || result.ok === false) throw new Error((result.errors || [result.error || '请求失败']).join('；'));
  return result;
  } catch (error) {
    if (error.name === 'AbortError') throw new Error('请求超过 30 秒，请检查连接后重试；页面输入已保留。');
    throw error;
  } finally { clearTimeout(timer); }
}
function mt5Form() {
  return Object.fromEntries(Object.entries(bindings.mt5).map(([key,id]) => [key, value(id)]));
}
function formConfig() {
  const mt5=mt5Form();
  mt5.mcp_token=value('mt5-mcp-token');
  const entryCompletion={entry_completion_enabled:$('entry-completion-on').checked};
  return {
    mode:'paper', symbol:window.GoldPairPairs?.native({pair:window.GoldPairPairs.info()})?window.GoldPairPairs.info().short_symbol:value('symbol').toUpperCase(), mt5,
    risk_alerts:Object.fromEntries(Object.entries(bindings.risk_alerts).map(([key,id])=>[key,Number(value(id))])),
    lighter:{account_index:value('lighter-account-index')===''?null:Number(value('lighter-account-index')),api_key_index:Number(value('lighter-api-key-index')||3),api_private_key:value('lighter-private-key'),proxy_url:value('lighter-proxy')},
    binance:{recv_window_ms:Number(value('recv-window')),proxy_url:value('binance-proxy'),api_key:value('trading-api-key'),api_secret:value('trading-api-secret')},
    strategy:{...indexForm(),...Object.fromEntries(Object.entries(bindings.strategy).map(([key,id]) => [key, Number(value(id))])),entry_forward_confirmation_mode:value('entry-confirm-mode')||'at_or_better',entry_reverse_confirmation_mode:value('entry-confirm-mode')||'at_or_better',liquidity_guard_enabled:$('liquidity-guard-on').checked,entry_spread_guard_enabled:$('entry-spread-guard-on').checked,control_mode:value('control-mode')||'auto',direction_mode:value('direction-mode')||'forward',entry_lower_usd:Number(value('entry-lower')||-5),dynamic_reference_enabled:$('native-dynamic-reference').checked,reference_window_minutes:Number(value('native-reference-window')||240),entry_deviation_usd:Number(value('native-entry-deviation')||0),grid_enabled:$('grid-enabled').checked,
      ...entryCompletion,cooldown_seconds:Number(value('cooldown')),max_total_lots:Number(value('max-total')),exit_mode:value('exit-mode'),target_mode:value('target-mode'),exit_spread_usd:Number(value('absolute-exit')),
      require_net_profit:$('require-net').checked,min_net_profit_usd:Number(value('min-net')),group_loss_enabled:$('group-loss-on').checked,group_max_loss_usd:Number(value('group-loss')),
      total_loss_enabled:$('total-loss-on').checked,total_max_loss_usd:Number(value('total-loss')),max_hold_minutes:Number(value('max-hold')),
      rollover_guard_enabled:$('rollover-guard-on').checked,rollover_utc_hour:Number(value('rollover-utc-hour')),rollover_utc_minute:Number(value('rollover-utc-minute')),rollover_guard_minutes:Number(value('rollover-guard-minutes'))},
    execution:{mode:value('exec-mode'), quote_source:'market', entry_leg:value('entry-leg'), entry_dispatch:value('entry-dispatch')||'auto', mt5_quote_poll_ms:Number(value('mt5-quote-poll-ms')||50), poll_ms:Number(value('poll-ms')), magic:Number(value('magic')), close_retry_limit:Number(value('close-retries'))},
    costs:{usdt_usd_auto:$('auto-fx').checked,usdt_usd:Number(value('usdt-fx')),binance_fee_auto:$('auto-binance-fee').checked,binance_taker_percent:Number(value('binance-fee')), mt5_commission_per_lot_side:Number(value('mt5-fee')),binance_rebate_percent:Number(value('binance-rebate')),mt5_rebate_percent:Number(value('mt5-rebate')), mt5_swap_per_lot_day:Number(value('mt5-swap')), paper_funding_percent_day:Number(value('paper-funding')),
      mt5_fee_auto:$('auto-mt5-fee').checked,mt5_short_fee_auto:$('auto-mt5-short-fee').checked,
      mt5_short_commission_per_lot_side:Number(value('mt5-short-fee')||0),mt5_short_rebate_percent:Number(value('mt5-short-rebate')||0),mt5_short_swap_per_lot_day:Number(value('mt5-short-swap')||0)},
  };
}
function editableField(id) {
  const input=$(id);
  return input && !input.readOnly && !SECRET_IDS.has(id) && !id.startsWith('study-') && !id.startsWith('chart-') && id!=='record-pair-filter' &&
    !id.startsWith('pair-') && !id.startsWith('pool-') && !id.startsWith('exit-rule-') && !id.startsWith('adoption-') &&
    ['INPUT','SELECT'].includes(input.tagName);
}
function draftFields() {
  return Object.fromEntries([...dirtyFields].filter(editableField).map(id=>
    [id,$(id).type==='checkbox'?$(id).checked:$(id).value]));
}
function restoreFields(fields) {
  for(const [id,value] of Object.entries(fields||{})) {
    if(!editableField(id)) continue;
    if($(id).type==='checkbox') $(id).checked=value===true;
    else $(id).value=String(value??'');
    dirtyFields.add(id);
  }
}
function saveDraft() {
  if(!dirtyFields.size) return;
  try {
    // Preserve raw strings (including temporarily empty numbers) and only
    // edited fields. Credentials never enter this browser draft; they are
    // saved only through the local config endpoint.
    const previous=readDraft();
    localStorage.setItem(DRAFT_KEY,JSON.stringify({pair_id:configPairId,fields:{...previous?.fields,...draftFields()}}));
  } catch (_) {
    message('config-status','浏览器草稿不可用，请等待“已保存到本机”后再刷新。',true);
  }
}
function readDraft(pairId=configPairId) {
  try { const draft=JSON.parse(localStorage.getItem(DRAFT_KEY)||'null');
    return draft&&(draft.pair_id===pairId||(!draft.pair_id&&pairId==='legacy'))?draft:null; }
  catch (_) { return null; }
}
function clearDraft() {
  try { localStorage.removeItem(DRAFT_KEY); localStorage.removeItem(LEGACY_DRAFT_KEY); } catch (_) {}
}
function removeDraftFields(ids) {
  try {
    const draft=JSON.parse(localStorage.getItem(DRAFT_KEY)||'null');
    if (!draft?.fields) return;
    for (const id of ids) delete draft.fields[id];
    if (Object.keys(draft.fields).length) localStorage.setItem(DRAFT_KEY,JSON.stringify(draft));
    else localStorage.removeItem(DRAFT_KEY);
  } catch (_) {}
}
function showCredentialSources(c) {
  const picker=$('pair-credential-picker'),note=$('pair-credential-note'),select=$('pair-credential-source');
  const exchange=c.pair?.exchange||'binance',native=c.pair?.type==='mt5_mt5';
  const options=native?[]:c.credential_choices||[];
  picker.hidden=!options.length;
  select.dataset.exchange=exchange;
  select.replaceChildren();
  if(options.length)select.replaceChildren(new Option('请选择来源组合',''),...options.map(p=>new Option(p.name,p.id)));
  note.hidden=native||(!options.length&&!c.credential_source_name);
  note.textContent=c.credential_source_name?`已从「${c.credential_source_name}」复制${exchange==='lighter'?' Lighter':'币安'}凭据。两组分别保存，后续修改互不影响。`:
    '可从已有组合复制一套完整凭据，也可以自行填写。终端和代理仍使用本组合设置。';
}
function populate(c) {
  const context=JSON.stringify([c.pair?.id||'legacy',c.pair?.type||'exchange_mt5',c.pair?.exchange||'binance',c.symbol,c.mt5?.symbol]);
  if(context!==configContext) {
    message('binance-result','当前组合的交易所连接尚未检查。');
    publicIpValue='';message('public-ip-result','尚未检测。');
    hasResult=false;clearTimeout(planTimer);planGeneration++;
    $('mt5-symbols')?.replaceChildren?.();
    configContext=context;
  }
  configPairId=c.pair?.id||'legacy';configPairName=c.pair?.name||`${c.symbol} × ${c.mt5.symbol}`;
  for (const [section, fields] of Object.entries(bindings)) {
    for (const [key, id] of Object.entries(fields)) $(id).value = c[section]?.[key] ?? '';
  }
  $('entry-completion-on').checked=c.strategy?.entry_completion_enabled!==false;
  $('entry-recovery-ms').value=c.strategy?.entry_recovery_ms??5000;
  $('entry-completion-slippage').value=c.strategy?.entry_completion_slippage_usd??c.strategy?.max_slippage_usd??.5;
  if($('lighter-account-index')) {
    $('lighter-account-index').value=c.lighter?.account_index??'';
    $('lighter-api-key-index').value=c.lighter?.api_key_index??3;
    $('lighter-proxy').value=c.lighter?.proxy_url??'';
    $('lighter-private-key').value='';
    $('lighter-key-status').textContent=c.lighter?.api_private_key_configured?'API 私钥已保存在本机；留空保存会保留原密钥。':'尚未保存 API 私钥；纸面行情无需私钥。';
  }
  $('recv-window').value = c.binance.recv_window_ms;
  $('binance-proxy').value = c.binance.proxy_url ?? '';
  $('trading-api-key').value = c.binance.api_key ?? '';
  $('trading-api-secret').value = c.binance.api_secret ?? '';
  $('mt5-mcp-token').value = c.mt5?.mcp_token ?? '';
  $('symbol').value = c.symbol;
  $('exec-mode').value = c.execution?.mode ?? 'paper';
  $('entry-leg').value = c.execution?.entry_leg ?? 'binance';
  $('entry-dispatch').value = c.execution?.entry_dispatch ?? 'auto';
  $('mt5-quote-poll-ms').value = c.execution?.mt5_quote_poll_ms ?? 50;
  // 只支持 paper 和 live 两种模式
  $('poll-ms').value = c.execution?.poll_ms ?? 250;
  $('magic').value = c.execution?.magic ?? 9121701;
  $('close-retries').value = c.execution?.close_retry_limit ?? 3;
  const s=c.strategy || {}, costs=c.costs || {};
  const confirmationDirection=s.direction_mode==='reverse'?'reverse':'forward';
  $('entry-confirm-mode').value=s[`entry_${confirmationDirection}_confirmation_mode`]??'at_or_better';
  $('entry-confirm-ticks').value=s[`entry_${confirmationDirection}_confirmation_ticks`]??1;
  const confirmationMismatch=(s.entry_forward_confirmation_mode??'at_or_better')!==(s.entry_reverse_confirmation_mode??'at_or_better')||(s.entry_forward_confirmation_ticks??1)!==(s.entry_reverse_confirmation_ticks??1);
  $('entry-confirm-legacy').hidden=!confirmationMismatch;
  $('entry-confirm-legacy').textContent=confirmationMismatch?'旧配置的两种买卖组合确认设置不同；当前显示所选买卖组合的设置，自动模式显示卖首个平台／买另一个的设置。保存后统一两边，重新连接生效。':'';
  $('entry-confirm-decimals').value=s.entry_confirmation_decimals??2;
  $('exit-confirm-ticks').value=s.exit_confirmation_ticks??1;
  $('liquidity-guard-on').checked=s.liquidity_guard_enabled!==false;
  $('liquidity-usage').value=s.liquidity_max_usage_percent??80;
  $('liquidity-buffer').value=s.liquidity_buffer_usd??0.1;
  $('control-mode').value=s.control_mode||'auto';$('direction-mode').value=s.direction_mode||'forward';$('entry-lower').value=s.entry_lower_usd??-5;$('native-dynamic-reference').checked=Boolean(s.dynamic_reference_enabled);$('native-reference-window').value=s.reference_window_minutes??240;$('native-entry-deviation').value=s.entry_deviation_usd??1;$('entry-spread-guard-on').checked=s.entry_spread_guard_enabled===true;
  $('pair-parameter-scope').textContent=`参数属于「${configPairName}」；连接、策略、执行、费用及风险提醒均按组合保存。已有组保留原规则。`;
  const extra={cooldown_seconds:'cooldown',max_total_lots:'max-total',exit_mode:'exit-mode',target_mode:'target-mode',exit_spread_usd:'absolute-exit',min_net_profit_usd:'min-net',group_max_loss_usd:'group-loss',total_max_loss_usd:'total-loss',max_hold_minutes:'max-hold',rollover_utc_hour:'rollover-utc-hour',rollover_utc_minute:'rollover-utc-minute',rollover_guard_minutes:'rollover-guard-minutes'};
  for(const [key,id] of Object.entries(extra)) $(id).value=s[key] ?? $(id).value;
  for(const [key,id] of Object.entries({require_net_profit:'require-net',group_loss_enabled:'group-loss-on',total_loss_enabled:'total-loss-on',grid_enabled:'grid-enabled'})) $(id).checked=Boolean(s[key]);
  $('rollover-guard-on').checked=Boolean(s.rollover_guard_enabled);
  for(const [key,id] of Object.entries({usdt_usd:'usdt-fx',binance_taker_percent:'binance-fee',mt5_commission_per_lot_side:'mt5-fee',binance_rebate_percent:'binance-rebate',mt5_rebate_percent:'mt5-rebate',mt5_swap_per_lot_day:'mt5-swap',paper_funding_percent_day:'paper-funding'})) $(id).value=costs[key] ?? $(id).value;
  $('auto-fx').checked=costs.usdt_usd_auto ?? true;
  $('auto-binance-fee').checked=costs.binance_fee_auto ?? true;
  $('auto-mt5-fee').checked=costs.mt5_fee_auto ?? false;
  $('auto-mt5-short-fee').checked=costs.mt5_short_fee_auto ?? false;
  for(const [key,id] of [['contract_size_oz','contract'],['volume_min','volume-min'],['volume_step','volume-step']])
    $(id).value=c.mt5?.[key]??'';
  $('lots').min=c.mt5?.volume_min??'';$('lots').max=c.mt5?.volume_max??'';$('lots').step=c.mt5?.volume_step??'any';
  if($('connection-scope'))$('connection-scope').textContent=`当前组合「${configPairName}」 · 终端和代理按组合保存。`;
  showCredentialSources(c);
  message('mt5-result',c.mt5.account||c.mt5.server?'已恢复本组合的目标账户与规格，请重新检查连接。':'本组合尚未绑定账户，请核对终端路径并检查 MT5。');
  credentialsDirty=false; dirtySecrets.clear();
  syncConditionalFields();
  window.GoldPairPairs?.configure(c);
  window.GoldPairPool?.configure(c);
  indexConfigure(c);
}
function visible(id, show) { $(id).classList.toggle('is-hidden', !show); }
function syncConditionalFields(source='') {
  let live=value('exec-mode')==='live';
  const same=window.GoldPairPairs?.info()?.type==='mt5_mt5';
  const pool=window.GoldPairPool?.enabled();
  $('native-direction-settings').hidden=pool;$('entry-lower-field').hidden=pool;$('native-reference-settings').hidden=!same||pool;
  $('entry-confirmation-settings').hidden=Boolean(pool);$('exit-confirmation-settings').hidden=Boolean(pool);
  $('entry').min='-100000';
  const mcpAdapter=value('mt5-adapter')==='mcp';
  const incompatible=live && mcpAdapter;
  const compatibility=$('mode-compatibility');
  if (compatibility) {
    if(pool) {
      compatibility.textContent='多 MT5 使用各自的 Windows 原生终端；纸面模式读取真实行情，两腿相同手数并核验相同合约大小。';
      compatibility.classList.toggle('error',value('mt5-adapter')!=='native');
    } else if(same) {
      compatibility.textContent='同一 MT5 双品种使用 Windows 原生终端；纸面模式也需读取该终端的两路真实行情，默认双腿相同手数，也可自定义配比。';
      compatibility.classList.toggle('error',value('mt5-adapter')!=='native');
    } else if (incompatible) {
      compatibility.textContent='当前组合不能实盘：MT5 MCP 只提供只读行情。页面保留你的选择；需要实盘时请改用 Windows MT5 原生终端。';
      compatibility.classList.add('error');
    } else if (live) {
      compatibility.textContent='实盘组合：Windows MT5 原生终端 + '+(window.GoldPairVenueUI?.id()==='lighter'?'Lighter 官方签名 API':'币安 API')+'。';
      compatibility.classList.remove('error');
    } else {
      compatibility.textContent='纸面模式可使用 MT5 MCP 真实行情，也可使用原生终端；不会发送真实订单。';
      compatibility.classList.remove('error');
    }
  }
  $('api-keys-section').style.display=live&&window.GoldPairVenueUI?.id()!=='lighter'?'grid':'none';
  window.GoldPairVenueUI?.visibility(live);
  visible('legacy-paper-actions',!live);visible('legacy-paper-panel',!live);
  visible('legacy-tools',!live);
  visible('paper-funding-field',!live);visible('mt5-swap-field',!live);
  visible('auto-binance-fee-field',live);visible('mcp-fields',mcpAdapter);visible('native-path-fields',!mcpAdapter);
  if(same) {
    visible('paper-funding-field',false);visible('auto-binance-fee-field',false);visible('legacy-tools',false);
  }
  visible('mt5-short-swap-field',!live);
  visible('contraction-field',value('target-mode')==='contraction');
  visible('absolute-field',value('target-mode')==='absolute');
  visible('min-net-field',$('require-net').checked);
  $('min-net-label').textContent=value('exit-mode')==='basket'?'整篮子最低净收益（USD）':'单组最低净收益（USD）';
  visible('group-loss-field',$('group-loss-on').checked);
  visible('total-loss-field',$('total-loss-on').checked);
  visible('grid-spacing-field',$('grid-enabled').checked);
  visible('grid-adds-field',$('grid-enabled').checked);
  $('entry-spread-guard-on').closest?.('label')?.classList.toggle('is-hidden',Boolean(pool));
  visible('entry-spread-guard-field',!pool&&$('entry-spread-guard-on').checked);
  $('usdt-fx').disabled=$('auto-fx').checked;
  $('binance-fee').disabled=live&&$('auto-binance-fee').checked;
}
function controls() {
  for (const id of ['save-config','clear-credentials','check-binance','check-mt5','check-public-ip','paper-toggle','paper-step','paper-reset']) if($(id)) $(id).disabled = busy || !loaded;
  $('copy-public-ip').disabled = busy || !loaded || !publicIpValue;
  updateSaveButton();
}
function updateSaveButton() {
  const button=$('save-config');
  if(!button)return;
  const dirty=dirtyFields.size>0||credentialsDirty;
  button.textContent=dirty?'未保存 · 点击保存':'已保存';
  button.classList.toggle('primary',dirty);
  button.classList.toggle('saved',!dirty);
  button.setAttribute('aria-label',dirty?'保存修改并应用到本机':'配置已保存');
  button.title=dirty?'保存修改。阈值类参数保存后可立即应用；手数、账户和执行通道类参数需重新连接后生效。':'当前配置已保存到本机';
}
async function action(button, job) {
  if (busy || window.goldPairUiBusy || !loaded) return;
  busy = true; setUiBusy(1); controls();
  const buttonElement = $(button);
  const label = buttonElement.textContent;
  buttonElement.textContent = button === 'check-mt5' ? '检查中，最多等待约 18 秒…' : button === 'check-binance' ? '正在检查行情与权限…' : button === 'check-public-ip' ? '正在检测出口…' : '处理中…';
  buttonElement.classList.add('processing');
  try { await job(); }
  catch (error) { message(button === 'check-mt5' ? 'mt5-result' : button === 'check-binance' ? 'binance-result' : button === 'check-public-ip' ? 'public-ip-result' : ['paper-step','paper-toggle','paper-reset'].includes(button) ? 'plan-result' : 'config-status', error.message, true); }
  finally { busy = false; setUiBusy(-1); buttonElement.textContent = label; buttonElement.classList.remove('processing'); controls(); }
}
function saveConfigPayload(payload, sections=null) {
  clearTimeout(saveTimer);
  if(!loaded) return Promise.reject(Error('配置尚未读取完成，请稍候再保存或连接。'));
  saveDraft();
  // All full-form saves share one queue so an older response cannot replace
  // a newer edit or clear its draft.
  const submittedRevision=revision;
  payload={...payload,expected_pair_id:configPairId};
  saveQueue=saveQueue.catch(()=>{}).then(async()=>{
    const at=submittedRevision;
    message('config-status','正在保存到本机…');
    await api('/api/config',payload);
    if(at===revision) {
      if (sections===null) {
        dirtyFields.clear(); credentialsDirty=false; dirtySecrets.clear(); clearDraft();
      } else {
        const savedIds=new Set(sections.flatMap(section=>[...(sectionFields[section]||[])]));
        for (const id of savedIds) dirtyFields.delete(id);
        for (const id of savedIds) dirtySecrets.delete(id);
        credentialsDirty=dirtySecrets.size>0;
        removeDraftFields(savedIds);
        saveDraft();
      }
      message('config-status',sections===null?`已保存「${configPairName}」的参数到本机。`:'已保存本次检查所需配置到本机。');
      updateSaveButton();
    } else { saveDraft(); queueAutoSave(); }
    window.dispatchEvent(new Event('gold-config-saved'));
    return at;
  });
  return saveQueue;
}
function saveConfig() { return saveConfigPayload(formConfig()); }
function saveConfigSections(sections) {
  const full=formConfig(), payload={};
  for (const section of sections) if (full[section]!==undefined) payload[section]=full[section];
  if (sections.includes('binance')||sections.includes('lighter')) payload.symbol=full.symbol;
  return saveConfigPayload(payload,sections);
}
function queueAutoSave() {
  clearTimeout(saveTimer);
  saveTimer=setTimeout(autoSaveConfig,800);
}
async function autoSaveConfig() {
  if(!loaded || busy || autoSaving) { queueAutoSave(); return; }
  if(!dirtyFields.size && !credentialsDirty) return;
  autoSaving=true;
  try { await saveConfig(); }
  catch(error) { message('config-status','尚未保存到本机：'+error.message+'；未保存输入保留在浏览器草稿中。',true); }
  finally { autoSaving=false; }
}
$('save-config').onclick=()=>action('save-config',saveConfig);
$('pair-credential-apply').onclick=()=>action('pair-credential-apply',async()=>{
  const select=$('pair-credential-source'),source=select.value,exchange=select.dataset.exchange;
  if(!source)throw Error('请先选择凭据来源组合');
  const pairId=configPairId,at=revision;
  await saveQueue;
  if(dirtyFields.size||credentialsDirty)await saveConfig();
  if(revision!==at||pairId!==configPairId)throw Error('配置已变化，请重新选择凭据来源');
  await api('/api/pairs/reuse-credentials',{expected_pair_id:pairId,exchange,source_id:source});
  const {config}=await api('/api/config');
  if(revision!==at||(config.pair?.id||'legacy')!==pairId)throw Error('配置已变化，请刷新后核对当前组合');
  populate(config);
  message('binance-result','已复用凭据，请检查当前组合的交易所连接，再重新连接生效。');
  window.dispatchEvent(new Event('gold-config-saved'));
});
$('clear-credentials').onclick=()=>action('clear-credentials',async()=>{
  await saveQueue;
  await api('/api/config',{clear_credentials:true,expected_pair_id:configPairId});
  $('trading-api-key').value='';$('trading-api-secret').value='';$('mt5-mcp-token').value='';$('lighter-private-key').value='';$('lighter-key-status').textContent='API 私钥已清除。';
  credentialsDirty=false; dirtySecrets.clear();
  showCredentialSources((await api('/api/config')).config);
  message('config-status','已清除当前组合的交易所密钥和 MCP Token。');
});
function showResult(r) {
  if(r.pair_check) { showPairResult(r);return; }
  const lines = [r.message];
  if (r.identity) lines.push('实际账户：' + r.identity.account + ' · ' + r.identity.server + ' · ' + r.identity.currency);
  if (r.symbol_resolution) lines.push('品种名称已按终端匹配：'+r.symbol_resolution.requested+' → '+r.symbol_resolution.resolved);
  if (!r.symbol && r.symbol_scan) {
    const scan=r.symbol_scan;
    lines.push(`自动识别诊断：已扫描 ${scan.total_symbols} 个品种，通过货币字段校验 ${scan.validated_candidates} 个；名称或描述相关 ${scan.diagnostic_matches} 个，展示 ${scan.shown} 个。`);
    lines.push('以下候选仅供诊断，不表示已通过黄金合约校验。');
  }
  const diagnostics=r.symbol_diagnostics?[r.symbol_diagnostics]:(r.symbol_diagnostic_candidates||[]);
  if (!r.symbol && diagnostics.length) {
    const raw=value=>value===null||value===undefined?'未返回':value===''?'空值':JSON.stringify(value);
    for (const d of diagnostics) {
      lines.push('品种诊断（MT5 实际返回）：'+raw(d.name)+'；描述 '+raw(d.description));
      lines.push('基础货币 currency_base：'+raw(d.currency_base)+'；盈利货币 currency_profit：'+raw(d.currency_profit));
      lines.push('预付款货币 currency_margin：'+raw(d.currency_margin)+'（与基础货币分开核对）');
      lines.push('自定义品种 custom：'+raw(d.custom)+'；合约量 trade_contract_size：'+raw(d.trade_contract_size)+'（尚未确认计量单位）');
      lines.push('计算模式 trade_calc_mode：'+raw(d.trade_calc_mode)+'；交易模式 trade_mode：'+raw(d.trade_mode));
      lines.push('手数规则：最小 '+raw(d.volume_min)+' / 步长 '+raw(d.volume_step)+' / 最大 '+raw(d.volume_max));
      for (const reason of d.reasons||[]) lines.push('未通过：'+reason);
    }
    lines.push('请把这段品种诊断复制或截图用于核对；品种名称和合约量本身不能确认配平单位。');
  }
  if (r.symbol && r.symbol.name) lines.push('黄金品种：' + r.symbol.name + '；每手 ' + r.symbol.contract_size_oz + ' 盎司；最小 ' + r.symbol.volume_min + ' / 步长 ' + r.symbol.volume_step + ' / 最大 ' + r.symbol.volume_max + ' 手');
  if (r.symbol && r.symbol_verification?.passed) {
    lines.push('黄金 CFD 兼容校验通过：基础货币实际返回 '+JSON.stringify(r.symbol_diagnostics?.currency_base)+'；已用 MT5 多空、涨跌四项盈亏预估核对黄金换算。');
    lines.push('校验未发送订单，仅在连接检查时执行。');
    if (r.symbol_verification.price_source==='hypothetical_prices') lines.push('换算核验使用假设价格；这不代表已获取可交易行情，请在 MT5 显示该品种并等待有效报价。');
  }
  const detailedQuote=r.quote_diagnostics && (!r.symbol || !r.quote || r.quote.age_ms > 5000 || r.quote.age_ms < -1000);
  if (detailedQuote) {
    const d=r.quote_diagnostics, raw=value=>value===null||value===undefined?'无效或未返回':String(value);
    lines.push('报价诊断：Bid '+raw(d.bid)+' / Ask '+raw(d.ask)+'；MT5 原始时间戳 '+raw(d.time_ms)+'；与本机时间差 '+raw(d.age_ms)+' 毫秒。');
    const delta=d.raw_time_delta_ms??d.age_ms;
    if (typeof delta==='number' && Number.isFinite(delta)) {
      const total=Math.abs(delta), hours=Math.floor(total/3600000), minutes=Math.floor(total%3600000/60000);
      const duration=(hours?hours+' 小时 ':'')+(minutes?minutes+' 分 ':'')+(total%60000/1000).toFixed(3)+' 秒';
      const hint=d.possible_offset_hours?`（接近 ${Math.abs(d.possible_offset_hours)} 小时，原因待确认）`:'';
      lines.push('时间基准：MT5 原始时间比本机'+(delta<0?'快 ':'慢 ')+duration+hint+'；该差值不是已测得的网络延迟。');
    }
  }
  if (r.quote && !detailedQuote) lines.push('检查时 Bid ' + r.quote.bid + ' / Ask ' + r.quote.ask + '；原始时间与本机差 ' + r.quote.age_ms + ' 毫秒；持续更新需由实时行情检查确认。');
  if (r.quote) { 
    $('mt5-bid').value = r.quote.bid; 
    $('mt5-ask').value = r.quote.ask;
  }
  for (const reason of r.blockers || []) lines.push('待处理：' + reason);
  for (const warning of r.warnings || []) lines.push('时间提示：' + warning);
  message('mt5-result', lines.join('\n'), !r.connected || !r.identity_matches || !r.symbol);
  const verified=new Set(r.candidates||[]);
  const names=[...new Set([...verified,...diagnostics.map(d=>d.name).filter(name=>typeof name==='string'&&name)])];
  $('mt5-symbols').replaceChildren(...names.map(name => {
    const option = document.createElement('option'); option.value = name;
    if(!verified.has(name)) option.label=name+'（待校验，仅供诊断）';
    return option;
  }));
  
  // 设置hasResult状态
  hasResult = Boolean(r.connected && r.identity_matches && r.symbol);
}
function showPairResult(r) {
  const lines=[r.message];
  if(r.identity)lines.push(`实际账户：${r.identity.account} · ${r.identity.server} · ${r.identity.currency} · ${r.identity.margin_mode===2?'对冲账户':'不支持的账户模式'}`);
  for(const [leg,side,bid,ask] of [['binance','品种 A','bid','binance-ask'],['mt5','品种 B','mt5-bid','mt5-ask']]) {
    const row=r.pair_checks?.[leg];
    if(!row)continue;
    lines.push(`${side} ${row.name}：${row.passed?'通过':'未通过'}`);
    const s=row.spec,q=row.quote;
    if(s)lines.push(`每手合约数量 ${s.contract_size_oz}；最小 ${s.volume_min} / 步长 ${s.volume_step} / 最大 ${s.volume_max} 手；盈亏币种 ${s.currency_profit}`);
    if(q) {
      lines.push(`检查时 Bid ${q.bid??'无效'} / Ask ${q.ask??'无效'}；原始时间与本机差 ${q.age_ms??'未知'} 毫秒`);
      if(q.valid_price){$(bid).value=q.bid;$(ask).value=q.ask;}
    }
    if(s?.usd_points)lines.push(`${s.currency_profit} → USD · MT5 试算每手每点：盈利 ${Number(s.usd_points.gain.toPrecision(8))} / 亏损 ${Number(s.usd_points.loss.toPrecision(8))} USD`);
    else if(row.verification?.passed)lines.push('USD 线性盈亏计算：多空、涨跌四项校验通过');
    for(const error of row.errors||[])lines.push(`${side}待处理：${error}`);
  }
  if(r.leg_lots)lines.push('双腿配比已核验 · K = '+r.index_factor+' · A '+r.leg_lots.binance+' 手 / B '+r.leg_lots.mt5+' 手');
  if(r.pair_lot_rules) {
    const rule=r.pair_lot_rules;
    lines.push(`两腿共同手数规则：最小 ${rule.min} / 步长 ${rule.step} / 最大 ${rule.max} 手${r.pair_lots!==undefined?'；当前每腿 '+r.pair_lots+' 手':''}`);
    $('lots').min=rule.min;$('lots').max=rule.max;$('lots').step=rule.step;
  }
  const shown=new Set(Object.values(r.pair_checks||{}).flatMap(row=>(row.errors||[]).map(error=>`${row.side} ${row.name}：${error}`)));
  for(const reason of r.blockers||[])if(!shown.has(reason))lines.push('待处理：'+reason);
  for(const warning of r.warnings||[])lines.push('提示：'+warning);
  lines.push('单次检查不代表持续行情已就绪；连接行情与对账后会继续检查报价更新。');
  hasResult=Boolean(r.connected&&r.identity_matches&&r.pair_ready);
  message('mt5-result',lines.join('\n'),!hasResult);
  $('mt5-symbols').replaceChildren();
}
function showPlan(p, executable=false) {
  const notional=p.binance_notional_usdt;
  message('plan-result', 'MT5 ' + (p.mt5_symbol || value('mt5-symbol')) + '：' + (p.mt5_lots ?? p.lots) + ' 手 ↔ ' + value('symbol').toUpperCase() + '：' + (p.binance_qty_xau ?? p.qty) + ' XAU\n黄金数量 ' + (p.gold_qty_oz ?? p.qty) + ' 盎司；' + (notional == null ? '连接行情后显示名义金额' : '当前名义金额约 ' + Number(notional).toFixed(2) + ' USDT（不是保证金）') + '\n' + (executable ? '已按 MT5 与币安实际数量规则校验。' : p.note));
  $('plan-state').textContent=executable?'双边规则已校验':'配平已自动计算';
  $('plan-state').classList.remove('warning');
}
function previewSizing(runtime){
  const mode=value('lot-mode'),a=Number(value('lots')),b=Number(value('lots-b')),k=Number(value('index-factor'));
  const pair=window.GoldPairPairs.info(),nameA=pair.short_symbol,nameB=value('mt5-symbol');
  const dirty=[...dirtyFields].some(id=>sizingIds.includes(id)||sectionFields.mt5.has(id));
  const plan=runtime?.plan;
  if(plan?.leg_contracts&&!runtime.config_pending&&!dirty&&runtime.pair?.id===configPairId&&
     (plan.pair_lot_mode||'equal')===mode&&plan.lots===a&&
     (mode!=='manual'||plan.leg_lots?.mt5===b)&&(mode!=='factor'||plan.index_factor===k))checkedSizing=plan;
  const badge=$('plan-state'),fmt=x=>String(Number(x.toPrecision(10)));
  const show=(label,text,bad=false)=>{
    badge.textContent=label;badge.classList.toggle('warning',bad);message('plan-result',text,bad);
  };
  if(!(a>0)||mode==='manual'&&!(b>0)||mode==='factor'&&!(k>0))return show('配比需调整','手数和价差系数必须大于 0。',true);
  const lotsB=mode==='equal'?a:mode==='manual'?b:checkedSizing?.leg_lots?.mt5;
  const weight=mode==='equal'?1:mode==='factor'?k:checkedSizing?.index_factor;
  const sizes=`A ${nameA} ${a} 手 / B ${nameB} ${lotsB?fmt(lotsB)+' 手':'待换算'}`;
  const formula=weight?`${nameA} − ${mode==='equal'?'':fmt(weight)+' × '}${nameB}`:'K 待核验';
  if(!checkedSizing)return show('等待 MT5 核验',`${sizes} · ${formula}\n请检查 MT5 双品种或重新连接，核对每手点值和两腿步长。`);
  const fx=checkedSizing.conversion;
  const va=fx?.legs.binance.mid??checkedSizing.leg_contracts.binance,vb=fx?.legs.mt5.mid??checkedSizing.leg_contracts.mt5;
  const note=fx?'\n'+Object.values(checkedSizing.leg_profit_currencies).join(' / ')+' → USD · 按 MT5 试算折算，K 在连接期间固定，盈亏随汇率变化。':'';
  if(fx&&checkedSizing.conversion_error)return show('点值刷新异常',checkedSizing.conversion_error+'；超过 15 秒未重获试算结果将暂停新开仓和普通止盈。',true);
  const worth=Math.abs(a*va*weight-lotsB*vb)>1e-8?'两腿点值不同，无法按单一价差换算盈亏':`价差每变动 1 点，毛盈亏约 ${fmt(a*va)} USD`;
  show('双腿手数已核验',`${sizes} · 手数比 1 : ${fmt(lotsB/a)}\n${formula}（K = ${fmt(weight)}） · ${worth}\n每手每点 A ${fmt(va)} / B ${fmt(vb)} USD${note}`);
}
function previewPlan(runtime) {
  if(window.GoldPairPool?.preview())return;
  if(window.GoldPairPairs?.info()?.type==='mt5_mt5') {
    return previewSizing(runtime);
  }
  ++planGeneration;
  const lots=Number(value('lots')), contract=Number(value('contract'));
  const minimum=Number(value('volume-min')), step=Number(value('volume-step'));
  const badge=$('plan-state');
  if(!value('lots') || !Number.isFinite(lots) || lots<=0) {
    badge.textContent='请填写有效手数'; badge.classList.add('warning');
    message('plan-result','每组 MT5 手数必须大于 0。',true); return;
  }
  if(!Number.isFinite(contract) || contract<=0) {
    badge.textContent='等待 MT5 规格';
    message('plan-result',`当前输入 ${lots} 手；请到连接设置检查 MT5，读取每手盎司和数量步长。`);return;
  }
  const aligned=step>0 && Math.abs(lots/step-Math.round(lots/step))<1e-7;
  if(lots<minimum-1e-9 || !aligned || Number($('lots').max)>0 && lots>Number($('lots').max)+1e-9) {
    badge.textContent='手数需调整';badge.classList.add('warning');
    message('plan-result',`当前输入 ${lots} 手不符合 MT5 规格：最小 ${minimum} 手，步长 ${step} 手${$('lots').max?'，最大 '+$('lots').max+' 手':''}。`,true);return;
  }
  const qty=Number((lots*contract).toPrecision(12)), bid=Number(value('bid'));
  badge.textContent='当前输入预览';badge.classList.remove('warning');
  message('plan-result',`MT5 ${value('mt5-symbol')}：${lots} 手 ↔ ${value('symbol').toUpperCase()}：${qty} XAU\n黄金数量 ${qty} 盎司${bid>0?' · 名义金额约 '+(qty*bid).toFixed(2)+(window.GoldPairVenueUI?.id()==='lighter'?' USDC':' USDT'):''}\n按已保存的 MT5 规格预览；交易所规则以重新连接后的校验为准。`);
}
async function calculatePlan(save=true) {
  if(window.GoldPairPairs?.info()?.type==='mt5_mt5') { previewPlan();return; }
  if (!hasResult) return;
  const generation=planGeneration, at=revision;
  try {
    if (save) await saveConfig();
    const {plan:p} = await api('/api/paper/plan', {binance_bid:Number(value('bid') || 0)});
    if(generation===planGeneration && at===revision) showPlan(p, false);
  } catch (error) {
    if(generation!==planGeneration || at!==revision)return;
    $('plan-state').textContent='配平需调整';
    $('plan-state').classList.add('warning');
    message('plan-result', error.message, true);
  }
}
$('check-binance').onclick = () => action('check-binance', async () => {
  await saveConfigSections(['binance','lighter','execution']);
  const {result:r}=await api('/api/binance/check',{expected_pair_id:configPairId,
    api_key:$('trading-api-key').value.trim(),api_secret:$('trading-api-secret').value.trim()
  });
  const lines=[r.message,`${r.symbol} ${r.status||''} · ${r.base_asset}/${r.quote_asset} · ${r.transport}`,
    `Bid/Ask ${r.quote.bid} / ${r.quote.ask} · ${r.exchange?.currency||'USDT'}/USD ${Number(r.usdt_usd.value).toFixed(6)}`];
  if(r.account) {
    lines.push(`账户状态：canTrade=${r.account.can_trade?'true':'false'} · ${r.account.asset_mode_label} · ${r.exchange?.currency||'USDT'} 可用 ${Number(r.account.available).toFixed(2)} · ${r.exchange?.currency||'USDT'} 钱包 ${Number(r.account.wallet).toFixed(2)}`);
    if(r.account.position_mode_label) lines.push(`持仓模式：${r.account.position_mode_label}（程序会按对应 positionSide 下单）`);
    if(r.account.asset_mode==='multi') lines.push('其他保证金资产余额与未实现盈亏已核验为 0；程序不会切换模式或划转资产。');
  }
  if(r.permissions?.enable_futures!==undefined) lines.push(`API 权限：合约权限=${r.permissions.enable_futures?'已开启':'未开启'} · 读取权限=${r.permissions.enable_reading?'已开启':'未开启'} · IP 白名单限制=${r.permissions.ip_restricted?'已开启':'未开启'}`);
  if(r.permission_warning) lines.push(`API 权限明细未能读取：${r.permission_warning}`);
  if(r.fees) lines.push(`账户费率：Maker ${r.fees.maker==null?'未核验':Number(r.fees.maker).toFixed(4)+'%'} / Taker ${Number(r.fees.taker).toFixed(4)}%`);
  if(r.fee_warning) lines.push('费率提示：'+r.fee_warning);
  if(r.transport_warning) lines.push('提示：'+r.transport_warning);
  lines.push('本次仅做连接检查，未发送任何订单。');
  $('bid').value=r.quote.bid;$('binance-ask').value=r.quote.ask;
  message('binance-result',lines.join('\n'),false);
});
$('check-public-ip').onclick = () => action('check-public-ip', async () => {
  await saveConfigSections(['binance']);
  const {result:r}=await api('/api/binance/public-ip',{});
  publicIpValue=r.ip;
  message('public-ip-result',`${r.ip} · ${r.route_label}。可填入币安 API 白名单；代理分流或出口变化后需重新检测。`,false);
  $('public-ip-result').classList.add('ok');
});
$('copy-public-ip').onclick = async () => {
  if(!publicIpValue) return;
  try {
    await navigator.clipboard.writeText(publicIpValue);
    message('public-ip-result',`${publicIpValue} · 已复制。请粘贴到币安 API 的 IP 白名单。`,false);
    $('public-ip-result').classList.add('ok');
  } catch (error) { message('public-ip-result','复制失败，请手动选择上方 IP。',true); }
};
$('check-mt5').onclick = () => action('check-mt5', async () => {
  hasResult = false;
  const existingAccount=value('account'), existingServer=value('mt5-server'), existingSymbol=value('mt5-symbol');
  const at = revision;
  // Persist the selected execution mode with the adapter. Otherwise changing
  // live/native to paper/paper would be validated against the stale mode.
  const same=window.GoldPairPairs?.info()?.type==='mt5_mt5';
  await saveConfigSections(same?['mt5','execution','strategy']:['mt5','execution']);
  const {result} = await api('/api/mt5/check', {expected_pair_id:configPairId,mcp_token:$('mt5-mcp-token').value.trim()});
  if (at !== revision) {
    message('mt5-result', '检查期间连接配置有修改，请重新检查当前配置。');
    return;
  }
  showResult(result);
  
  // 检查成功后自动应用结果
  if (result.connected && result.identity_matches && result.symbol && (!same||result.pair_ready)) {
    await api('/api/mt5/apply', {expected_pair_id:configPairId});
    const mt5 = result.symbol;
    // 应用账户和服务器信息
    if (result.identity) {
      if (!existingAccount) $('account').value = result.identity.account;
      if (!existingServer) $('mt5-server').value = result.identity.server;
    }
    // 应用品种名称
    if (mt5.name && mt5.name !== existingSymbol) {
      $('mt5-symbol').value = mt5.name;
    }
    // 应用规格信息
    for (const [key,id] of [['contract_size_oz','contract'], ['volume_min','volume-min'], ['volume_step','volume-step']]) $(id).value = mt5[key];
    if(same&&result.pair_specs?.binance&&result.pair_specs?.mt5)checkedSizing={
      leg_lots:result.leg_lots,index_factor:result.index_factor,conversion:result.conversion,leg_profit_currencies:result.leg_profit_currencies,
      leg_contracts:{binance:result.pair_specs.binance.contract_size_oz,mt5:result.pair_specs.mt5.contract_size_oz}};
    const rule=same?result.pair_lot_rules:null;
    $('lots').step = rule?.step??mt5.volume_step; $('lots').min = rule?.min??mt5.volume_min; $('lots').max = rule?.max??mt5.volume_max;
    syncIndex();
    message('config-status', same?'已核对两腿并应用终端账户与规格；两腿手数规则已校验，仍未启用交易。':'已自动应用终端账户、服务器和黄金规格。仍未启用交易。');
    await calculatePlan(true);
  }
});
$('paper-reset').onclick = () => action('paper-reset', async () => {
  const {state:s} = await api('/api/paper/reset', {});
  message('plan-result', '纸面持仓已重置，共 ' + s.groups.length + ' 组。');
});
$('paper-toggle').onclick = () => action('paper-toggle', async () => {
  await saveConfig();
  const state = await api('/api/status');
  const currentState = state.state.running;
  
  if (currentState) {
    await api('/api/paper/stop', {});
    message('plan-result', '纸面引擎已停止；模拟持仓保留，可以继续编辑参数。');
  } else {
    const {message:m} = await api('/api/paper/start', {});
    message('plan-result', m);
  }
});
$('paper-step').onclick = () => action('paper-step', async () => {
  await saveConfig();
  const {action:a, metrics:m, state:s, closed:c} = await api('/api/paper/step', {
    binance_bid:Number(value('bid')), binance_ask:Number(value('binance-ask')),
    mt5_bid:Number(value('mt5-bid')), mt5_ask:Number(value('mt5-ask')),
  });
  const floating = s.groups.reduce((sum, g) => sum + g.gross_pnl_usdt, 0);
  const closed = c.length ? '；本次平仓毛利润 ' + c.reduce((sum, g) => sum + g.gross_pnl_usdt, 0).toFixed(2) + ' USDT' : '';
  const names = {hold:'等待', open_paper_group:'模拟开仓', close_paper_group:'模拟平仓'};
  message('plan-result', '纸面动作：' + (names[a] || a) + '；入场（卖币安 Bid − 买 MT5 Ask） ' + m.entry_spread.toFixed(3) + '；退出（买回币安 Ask − 卖 MT5 Bid） ' + m.exit_spread.toFixed(3) + '；浮动毛盈亏 ' + floating.toFixed(2) + ' USDT；持仓组 ' + s.groups.length + closed + '\n本模块尚未计入手续费、资金费率、隔夜费及返佣。');
});
for(const input of document.querySelectorAll('input:not([readonly]), select')) {
  const changed=()=>{
    if(['trade-control-mode','control-mode','manual-close-group','speed-count','speed-dispatch'].includes(input.id))return;
    if(input.id.startsWith('study-')||input.id.startsWith('chart-')||input.id.startsWith('pool-')||input.id==='record-pair-filter'||input.id.startsWith('pair-')||input.id.startsWith('adoption-')||input.id.startsWith('exit-rule-')) return;
    revision++;
    if(['trading-api-key','trading-api-secret','lighter-private-key','lighter-account-index','lighter-api-key-index'].includes(input.id)){
      $('pair-credential-note').hidden=true;
      if(SECRET_IDS.has(input.id))$('pair-credential-picker').hidden=true;
    }
    if(SECRET_IDS.has(input.id)) {
      credentialsDirty=true; dirtySecrets.add(input.id);
      message('config-status','连接凭据已修改，等待保存到本机…'); queueAutoSave(); updateSaveButton();
    } else {
      dirtyFields.add(input.id);
      // Normalize dependent fields before capturing the draft.
      if(['exec-mode','mt5-adapter'].includes(input.id)) {
        syncConditionalFields(input.id);
        dirtyFields.add('exec-mode'); dirtyFields.add('mt5-adapter');
      } else syncConditionalFields();
      saveDraft();
      message('config-status','有修改，等待保存到本机…'); queueAutoSave();
      updateSaveButton();
    }
    if(input.id==='binance-proxy') {
      publicIpValue=''; controls();
      $('public-ip-result').classList.remove('ok');
      message('public-ip-result','代理配置已修改，请重新检测币安出口 IP。');
    }
    if(Object.values(bindings.mt5).includes(input.id) || input.id==='mt5-mcp-token' ||
       (window.GoldPairPairs?.info()?.type==='mt5_mt5'&&[...sizingIds,'exec-mode','index-enabled'].includes(input.id))) {
      checkedSizing=null;hasResult=false; controls();
      message('mt5-result','连接配置已修改，请重新检查 MT5；显示的规格为上次保存值。');
    }
    if(input.id.startsWith('index-')||input.id==='lot-mode')syncIndex();
    if(['index-enabled',...sizingIds,'exec-mode','symbol',...sectionFields.mt5].includes(input.id)) {
      previewPlan();
      clearTimeout(planTimer);
      if(hasResult) planTimer=setTimeout(()=>calculatePlan(true),500);
    }
    window.dispatchEvent(new Event('gold-form-changed'));
  };
  input.addEventListener('input',changed);
  input.addEventListener('change',changed);
}
let configLoading=false;
async function loadInitialConfig() {
  if(loaded || configLoading) return;
  configLoading=true;
  try {
    const {config}=await api('/api/config');
    const pending=draftFields(),draft=readDraft(config.pair?.id||'legacy');
    let legacy=null;
    try { if(!config.pair?.id||config.pair.id==='legacy')legacy=JSON.parse(localStorage.getItem(LEGACY_DRAFT_KEY)||'null')?.config; } catch(_) {}
    populate(legacy ? {...config,...legacy,mt5:{...config.mt5,...legacy.mt5}} : config);
    if(legacy) for(const input of document.querySelectorAll('input, select'))
      if(editableField(input.id)) dirtyFields.add(input.id);
    // Always load untouched saved fields, even if the user typed while GET
    // was in flight. Current edits win over the draft and the saved config.
    restoreFields(draft?.fields); restoreFields(pending);
    syncConditionalFields(); syncIndex(); loaded=true; controls(); previewPlan();
    if(dirtyFields.size) {
      revision++; saveDraft(); queueAutoSave();
      message('config-status','已恢复未保存的输入，正在继续保存；其余字段已读取本机配置。');
    } else message('config-status','已读取本机配置；修改后会标记为未保存，并在后台保留草稿。');
    updateSaveButton();
    window.dispatchEvent(new Event('gold-config-ready'));
  } catch(error) { message('config-status','读取本机配置失败：'+error.message+'；暂不提交表单，稍后自动重试。',true); }
  finally { configLoading=false; }
}
async function refresh() {
  if (document.hidden || pollBusy) return;
  pollBusy = true;
  try {
    const j = await api('/api/status');
    message('connection', '本机应用已连接');
    message('state', '服务 ' + j.host + ':' + j.port + ' · 旧版纸面引擎' + (j.state.running ? '已启动（需手动推进）' : '已停止') + '；自动执行状态见下方。');
    
    // 更新纸面引擎按钮状态
    const paperToggleButton = $('paper-toggle');
    if (j.state.running) {
      paperToggleButton.textContent = '停止纸面引擎';
      paperToggleButton.classList.remove('primary');
    } else {
      paperToggleButton.textContent = '启动纸面引擎';
      paperToggleButton.classList.add('primary');
    }
    
  } catch (error) { message('connection','本机服务未连接',true); }
  finally { pollBusy = false; }
}
function startPage() {
  loadInitialConfig(); refresh(); setInterval(()=>{loadInitialConfig();refresh();},5000);
}
// Later scripts install pair/venue modules. Wait until all parser scripts have
// run so a fast local config reply cannot leave the default Binance form active.
if(document.readyState==='loading')document.addEventListener('DOMContentLoaded',startPage,{once:true});
else startPage();
window.addEventListener('pagehide',saveDraft);
window.addEventListener('beforeunload',saveDraft);
