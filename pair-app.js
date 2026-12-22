'use strict';
(() => {
  const node=id=>document.getElementById(id);
  let catalogue=null,current=null,running=null,working=false;
  const native=c=>c?.pair?.type==='mt5_mt5';
  function label(id,value) {
    const parent=node(id)?.closest('label');
    if(!parent)return;
    const text=[...parent.childNodes].find(x=>x.nodeType===3&&x.textContent.trim());
    if(text)text.textContent=value;
  }
  function configure(config) {
    current=config;
    const same=native(config),a=same?config.pair.short_symbol:config.symbol,b=config.mt5.symbol;
    node('pair-active-name').textContent=config.pair?.name||`${a} × ${b}`;
    node('pair-active-detail').textContent=same?'同一 MT5 · 双品种':'币安永续 × MT5 · 黄金数量配平';
    node('pair-direction').textContent=same?`${a} / ${b} · ${{auto:'两种买卖组合自动选择',reverse:`买 ${a}／卖 ${b}`,forward:`卖 ${a}／买 ${b}`}[config.strategy.direction_mode||'forward']}`:`卖 ${a} · 买 ${b} · 币安 × MT5`;
    node('exchange-symbol-field').hidden=same;node('exchange-network').hidden=same;
    node('exchange-heading').textContent=same?'执行模式与优先腿':'币安连接配置';
    node('exchange-settings').querySelector('.eyebrow').textContent=same?'02 · 执行设置':'02 · 币安永续';
    node('setup-heading').textContent=same?'核对同一账户的两个 MT5 品种':'选择验证方式，然后检查';
    node('check-mt5').textContent=same?'检查 MT5 双品种':'检查 MT5 连接';
    node('mt5-short-symbol-field').hidden=!same;node('mt5-pair-help').hidden=!same;
    node('mt5-short-symbol').value=same?a:'';
    node('long-symbol-label').textContent=same?'MT5 品种 B（组合内设置）':'MT5 品种';
    node('mt5-symbol').placeholder=same?'请在组合管理中填写完整品种名':'留空尝试识别，如 XAUUSDm';
    node('mt5-adapter').options[0].disabled=same;
    node('exec-mode').options[0].textContent=same?'纸面模拟（原生 MT5 真实行情）':'纸面模拟（可用 MCP）';
    for(const [id,text] of [
      ['connection-notice','检查连接不会下单。同一 MT5 双品种的纸面与实盘均须在 Windows 原生 MT5 运行。'],
      ['mt5-push-help','EA 只推送行情，不下单。双品种需在品种 A、B 各自图表挂载 EA，载入同一个 .set 参数文件；未接入的腿继续使用原生轮询。']]) {
      const item=node(id);item.dataset.original??=item.textContent;item.textContent=same?text:item.dataset.original;
    }
    const help=node('mt5-connection-help');help.dataset.original??=help.textContent;
    help.textContent=same?'两腿共用一个已登录的 Windows MT5 终端及 USD 对冲账户。纸面模式也读取两路真实行情。':help.dataset.original;
    node('mt5-spec-help').textContent=same?'下方只读规格为品种 B；检查结果分别列出两腿规格与对应手数规则。':'最小手数、步长和每手盎司数均从真实 MT5 读取。';
    node('risk-heading').textContent=same?'MT5 账户保证金风险':'双边强平风险';
    const costs=node('cost-source');costs.dataset.original??=costs.textContent;
    costs.textContent=same?'实盘两腿成交佣金与 Swap 分别后台核验；启用佣金参考后，新组分别采用开仓／平仓历史估算，样本不足用手填备用值。返佣仍按填写比例预计。':costs.dataset.original;
    node('check-binance').hidden=same;node('native-pair-costs').hidden=!same;
    for(const id of ['auto-fx','usdt-fx','auto-binance-fee','binance-fee','binance-rebate','paper-funding'])node(id).closest('label').hidden=same;
    node('mt5-short-swap').closest('label').hidden=config.execution.mode==='live';
    node('entry-confirm-label').textContent=same?'两种买卖组合共用确认方式':'开仓确认方式';
    node('live-entry-label').textContent=same?`卖 ${a}／买 ${b}`:'入场价差';
    node('live-exit-label').textContent=same?`买 ${a}／卖 ${b}`:'退出价差';
    node('market-overview').querySelectorAll('small')[0].textContent=same?`${a} Bid − ${b} Ask`:'卖币安 Bid − 买 MT5 Ask';
    node('market-overview').querySelectorAll('small')[1].textContent=same?`${a} Ask − ${b} Bid`:'买回币安 Ask − 卖 MT5 Bid';
    if(same)for(const option of node('direction-mode').options)option.textContent=({auto:'两种买卖组合自动选择',forward:`卖 ${a}／买 ${b}`,reverse:`买 ${a}／卖 ${b}`})[option.value]||option.textContent;
    node('risk-binance-heading').closest('.risk-card').hidden=same;
    for(const id of ['risk-binance-warning','risk-binance-danger','recv-window'])node(id).closest('label').hidden=same;
    label('bid',same?'品种 A Bid（原始报价）':'参考币安 Bid（USDT）');
    label('binance-ask',same?'品种 A Ask（原始报价）':'币安 Ask（USDT）');
    label('mt5-bid',same?'品种 B Bid（原始报价）':'MT5 Bid（USD）');
    label('mt5-ask',same?'品种 B Ask（原始报价）':'MT5 Ask（USD）');
    label('contract',same?'品种 B 每手合约数量':'每手盎司');
    label('volume-min',same?'品种 B 最小手数':'最小手数');
    label('volume-step',same?'品种 B 手数步长':'手数步长');
    label('entry',same?`卖 ${a}／买 ${b} · 开仓上限（价差点）`:'自动开仓阈值（USD/盎司）');
    if(same)label('entry-lower',`买 ${a}／卖 ${b} · 开仓下限（价差点）`);
    label('lots',same?'每组每腿手数（两腿相同）':'每组 MT5 手数');
    label('mt5-fee',same?'品种 B 备用佣金（USD/手/单边）':'MT5 备用佣金（USD/手/单边）');
    label('auto-mt5-fee',same?'后台获取品种 B 佣金参考':'后台获取 MT5 佣金参考');
    label('mt5-rebate',same?'品种 B 佣金返佣比例（%）':'MT5 佣金返佣比例（%）');
    label('exit-rule-binance-rebate',same?'本组品种 A 佣金返佣（%）':'本组币安手续费返佣（%）');
    label('exit-rule-mt5-rebate',same?'本组品种 B 佣金返佣（%）':'本组 MT5 佣金返佣（%）');
    for(const input of document.querySelectorAll('label'))for(const text of input.childNodes) {
      if(text.nodeType===3) {
        if(same&&/USD\/(?:盎司|报价单位)/.test(text.textContent)) {
          text.originalSpreadUnit=text.textContent.includes('USD/盎司')?'USD/盎司':'USD/报价单位';
          text.textContent=text.textContent.replace(text.originalSpreadUnit,'价差点');
        } else if(!same&&text.originalSpreadUnit)text.textContent=text.textContent.replace('价差点',text.originalSpreadUnit);
      }
    }
    node('adoption-panel').hidden=same;
    node('entry-leg').options[0].textContent=same?'品种 A 优先（买卖随本组方向）':'币安优先（先卖币安，再买 MT5）';
    node('entry-leg').options[1].textContent=same?'品种 B 优先（买卖随本组方向）':'MT5 优先（先买 MT5，再卖币安）';
    for(const [id,key] of [['mt5-short-fee','mt5_short_commission_per_lot_side'],['mt5-short-rebate','mt5_short_rebate_percent'],['mt5-short-swap','mt5_short_swap_per_lot_day']])node(id).value=config.costs[key]??0;
    // Named combinations own the symbols edited in the combination manager.
    for(const id of ['exchange-symbol-field','mt5-symbol']) {
      const input=id==='mt5-symbol'?node(id):node('symbol');
      if(input)input.disabled=Boolean(config.pair?.id&&config.pair.id!=='legacy');
    }
    window.GoldPairVenueUI?.configure(config);
    syncConditionalFields();
  }
  function status(result) {
    running=result;
    const summary=node('risk-summary'),risk=result.liquidation_risk;
    if(summary) {
      const sides=result.pair?.type==='mt5_mt5'?[risk?.mt5]:[risk?.binance,risk?.mt5];
      summary.textContent=sides.map(x=>x?.message||x?.state||'等待账户快照').join(' · ');
      summary.classList.toggle('error',sides.some(x=>['danger','warning'].includes(x?.level)));
    }
    const list=node('record-pair-filter');
    if(list) {
      const selected=list.value,items=new Map();
      for(const g of result.state?.groups||[])items.set(g.pair?.id||'legacy',g.pair?.name||`${g.symbol} × ${g.mt5_symbol}`);
      const signature=JSON.stringify([...items]);
      if(list.dataset.signature!==signature) {
        list.dataset.signature=signature;
        list.replaceChildren(new Option('全部组合','all'),...[...items].map(([id,name])=>new Option(name,id)));
        list.value=items.has(selected)?selected:'all';
      }
    }
  }
  function preview() {
    const same=node('pair-template').value==='native';
    const pool=same&&node('pair-native-mode').value==='pool';
    node('pair-native-mode-field').hidden=!same;
    node('pair-exchange-field').hidden=same;
    node('pair-short').readOnly=false;
    node('pair-short').closest('label').hidden=pool;node('pair-long').closest('label').hidden=pool;
    if(pool){node('pair-preview').textContent='2～3 个独立 MT5 同时读取黄金报价，自动选择买入与卖出终端。每组两腿同手数、相同合约大小。保存并切换后，到连接设置填写各终端路径、品种及独立组合参数。';return;}
    node('pair-preview').textContent=(same?`品种 A：${node('pair-short').value||'待选'} / 品种 B：${node('pair-long').value||'待选'}\n`:`卖 ${node('pair-short').value||'待选 A'} / 买 ${node('pair-long').value||'待选 B'}\n`)+
      (same?'默认每组两腿使用相同手数，分别校验步长。可在策略中分别指定手数，或按价差系数换算。':'按 MT5 实际合约大小换算交易所黄金数量，并校验交易所数量规则。');
  }
  function choose(id) {
    const p=catalogue?.profiles.find(x=>x.id===id);
    node('pair-list').value=p?.id||'';
    node('pair-name').value=p?.name||'';
    node('pair-template').value=p?.type==='mt5_mt5'?'native':'exchange';
    node('pair-exchange').value=p?.exchange||'binance';
    node('pair-native-mode').value=p?.mode==='pool'?'pool':'same';
    node('pair-short').value=p?.short_symbol||'XAUUSDT';node('pair-long').value=p?.long_symbol||'';
    node('pair-activate').disabled=!p||p.id===catalogue.active_id;
    node('pair-delete').disabled=!p||p.id===catalogue.active_id;
    const s=p?.strategy,c=p?.costs;
    node('pair-parameters-preview').textContent=s?`此组合已保存：${s.pair_lot_mode==='manual'?'B '+s.pair_lots_b+' 手 · A':(s.pair_lot_mode==='factor'||(!s.pair_lot_mode&&s.index_enabled))?'K = '+s.index_factor+' · A':'每腿'} ${s.mt5_lots} 手 · 最多 ${s.max_groups} 组 · 总手数 ${s.max_total_lots} · 开仓上限 ${s.entry_spread_usd}${p.type==='mt5_mt5'?' / 下限 '+(s.entry_lower_usd??-5)+' / '+(p.mode==='pool'?'按各终端对独立规则':{auto:'两种买卖组合自动选择',reverse:`买 ${p.short_symbol}／卖 ${p.long_symbol}`,forward:`卖 ${p.short_symbol}／买 ${p.long_symbol}`}[s.direction_mode||'forward']):''} · 收窄 ${s.take_contraction_usd} · 最低净收益 ${s.min_net_profit_usd} USD · ${p.type==='mt5_mt5'?'A/B 单边佣金 '+(c.mt5_short_commission_per_lot_side||0)+' / '+c.mt5_commission_per_lot_side:'吃单费率 '+c.binance_taker_percent+'%'}。设为当前组合后在主页面编辑，仅保存到此组合。`:'新组合将初次复制当前参数，保存后可切换并独立调整。';
    preview();
  }
  async function refresh(id) {
    catalogue=await api('/api/pairs');
    node('pair-list').replaceChildren(new Option('新建组合…',''),...catalogue.profiles.map(p=>new Option(p.name+(p.id===catalogue.active_id?'（当前）':''),p.id)));
    choose(id??catalogue.active_id);
  }
  async function work(fn) {
    if(working||window.goldPairUiBusy)return;
    working=true;setUiBusy(1);busy=true;clearTimeout(saveTimer);
    const buttons=[...node('pair-manager').querySelectorAll('button')];
    const disabled=buttons.map(b=>b.disabled);buttons.forEach(b=>b.disabled=true);
    node('pair-manager-result').classList.remove('error');
    try {await saveQueue;await fn();}
    catch(error){node('pair-manager-result').textContent=error.message;node('pair-manager-result').classList.add('error');}
    finally {
      working=false;busy=false;setUiBusy(-1);buttons.forEach((b,i)=>b.disabled=disabled[i]);
      const selected=catalogue?.profiles.find(p=>p.id===node('pair-list').value);
      node('pair-activate').disabled=!selected||selected.id===catalogue?.active_id;
      node('pair-delete').disabled=!selected||selected.id===catalogue?.active_id;
    }
  }
  node('pair-manage').onclick=()=>work(async()=>{
    if(!loaded)throw Error('本机配置尚未加载，请稍后重试');
    if(dirtyFields.size||credentialsDirty)await saveConfig();
    await window.GoldPairPool?.save();
    await refresh();node('pair-manager-result').classList.remove('error');
    node('pair-manager-result').textContent='选择组合仅预览；设为当前组合后需要重新连接和对账。';
    node('pair-manager').showModal();
  });
  node('pair-manager-close').onclick=()=>node('pair-manager').close();
  node('pair-list').onchange=()=>choose(node('pair-list').value);
  node('pair-new').onclick=()=>choose('');
  node('pair-template').onchange=()=>{
    node('pair-short').value=node('pair-template').value==='native'?'':node('pair-exchange').value==='lighter'?'XAU':'XAUUSDT';
    preview();
  };
  node('pair-exchange').onchange=()=>{node('pair-short').value=node('pair-exchange').value==='lighter'?'XAU':'XAUUSDT';preview();};
  node('pair-native-mode').onchange=preview;
  for(const id of ['pair-short','pair-long'])node(id).oninput=preview;
  node('pair-save').onclick=()=>work(async()=>{
    const result=await api('/api/pairs/save',{id:node('pair-list').value||undefined,name:node('pair-name').value,
      type:node('pair-template').value==='native'?'mt5_mt5':'exchange_mt5',
      exchange:node('pair-exchange').value,
      mode:node('pair-template').value==='native'&&node('pair-native-mode').value==='pool'?'pool':undefined,
      short_symbol:node('pair-template').value==='native'&&node('pair-native-mode').value==='pool'?'XAUUSD':node('pair-short').value,
      long_symbol:node('pair-template').value==='native'&&node('pair-native-mode').value==='pool'?'XAUUSD':node('pair-long').value});
    const saved=result.profiles.find(x=>x.id===result.saved_id);
    if(saved?.id===result.active_id){const response=await api('/api/config');populate(response.config);}
    await refresh(saved?.id);node('pair-manager-result').textContent='组合已保存；未启动自动交易。';
  });
  node('pair-activate').onclick=()=>work(async()=>{
    const selected=node('pair-list').value;
    const p=catalogue.profiles.find(x=>x.id===selected);
    if(!p)throw Error('请先保存组合');
    if((p.type==='exchange_mt5'&&(p.exchange||'binance')!==node('pair-exchange').value)||p.name!==node('pair-name').value||(p.mode!=='pool'&&(p.short_symbol!==node('pair-short').value||p.long_symbol!==node('pair-long').value))||
       (p.type==='mt5_mt5')!==(node('pair-template').value==='native')||
       (p.mode==='pool')!==(node('pair-template').value==='native'&&node('pair-native-mode').value==='pool'))throw Error('组合有未保存修改，请先保存');
    await api('/api/pairs/activate',{id:selected});
    const response=await api('/api/config');
    clearDraft();dirtyFields.clear();populate(response.config);previewPlan();updateSaveButton();
    const c=response.config;
    const hint=c.credential_source_name?`已从「${c.credential_source_name}」复制同平台凭据。`:c.credential_choices?.length?'请在连接设置中选择凭据来源，或自行填写。':'';
    await refresh(selected);node('pair-manager-result').textContent=`已切换当前组合，自动交易未启动。${hint}请检查连接并对账。`;
    window.dispatchEvent(new Event('gold-pair-activated'));
  });
  node('pair-delete').onclick=()=>work(async()=>{
    await api('/api/pairs/delete',{id:node('pair-list').value});await refresh();
    node('pair-manager-result').textContent='非当前组合配置已删除，历史交易记录保留。';
  });
  window.GoldPairPairs={configure,status,native,info:()=>current?.pair,labels:g=>g?.pair?.type==='mt5_mt5'?{a:'MT5 品种 A',b:'MT5 品种 B',unit:'手'}:{a:g?.pair?.exchange==='lighter'?'Lighter':'币安',b:'MT5',unit:'盎司'}};
})();
