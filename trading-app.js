'use strict';
(() => {
  const el = id => document.getElementById(id);
  const text = (id, value, error=false) => {
    value=exchangeCopy(value,last);
    el(id).textContent=value; el(id).classList.toggle('error',error);
    if(id==='trading-result'&&el('records-feedback')) {
      el('records-feedback').textContent=value;el('records-feedback').classList.toggle('error',error);
    }
  };
  const unconfirmed = (g,orders) => orders.filter(o=>o.group===g.id&&o.result?.status!=='done');
  const blockingOrders=state=>(state?.orders||[]).filter(o=>o.result?.status!=='done'&&!(state.groups||[]).some(g=>g.id===o.group&&g.flat_archive));
  const expandedRules=new Set();
  const recordPages={groups:1,orders:1,'binance-positions':1,'mt5-positions':1,'binance-orders':1};
  const recordPageSize=10;
  const valuationPending=(g,orders)=>Boolean(g.flat_archive)||g.status!=='closed'&&(!last?.connected||g.valuation_status==='unverified'||g.status!=='open'||g.external_attention||unconfirmed(g,orders).length>0||last?.state?.recovery||last.capabilities?.mode==='live'&&!last.capabilities.reconciled);
  const n = x => Number(x).toLocaleString('zh-CN',{maximumFractionDigits:3});
  const precise=x=>Number.isFinite(x)?(x!==0&&Math.abs(x)<.000001?x.toPrecision(3):Number(x.toFixed(6)).toString()):'—';
  const date = t => t ? new Date(t).toLocaleTimeString() : '—';
  const dateTime = t => t ? new Date(t).toLocaleString('zh-CN') : '—';
  const isNative=g=>g?.pair?.type==='mt5_mt5';
  const reverse=g=>g?.direction==='reverse';
  const canonical=(g,value)=>reverse(g)?-value:value;
  const legLabel=(g,leg)=>g?.pair?.endpoints?.[leg]?.name||(isNative(g)?(leg==='binance'?'MT5 品种 A':'MT5 品种 B'):(leg==='binance'?(g?.pair?.exchange==='lighter'?'Lighter':'币安'):'MT5'));
  const exchangeCopy=(value,source)=>source?.pair?.exchange==='lighter'&&typeof value==='string'?value.replaceAll('币安','Lighter').replaceAll('USDT','USDC'):value;
  function nativeLabels(source=last) {
    if(!isNative(source?.pair?source:last)) {
      const p=source?.pair||last?.pair||{},a=legLabel({pair:p},'binance')+' '+(p.short_symbol||source?.symbol||''),b='MT5 '+(p.long_symbol||source?.mt5_symbol||'');
      return {a:a.trim(),b:b.trim(),sell:`卖 ${a.trim()}／买 ${b.trim()}`,buy:`买 ${a.trim()}／卖 ${b.trim()}`,
        entryFormula:`${a.trim()} Bid × 汇率 − ${b.trim()} Ask`,exitFormula:`${a.trim()} Ask × 汇率 − ${b.trim()} Bid`};
    }
    const p=source?.quote?.pair||source?.pair||last?.quote?.pair||last?.pair||{},a=p.endpoints?.binance?.name||p.short_symbol||source?.symbol||'首选品种',b=p.endpoints?.mt5?.name||p.long_symbol||source?.mt5_symbol||'另一品种';
    const weight=p.index_factor?p.index_factor+' × ':'';
    return {a,b,sell:`卖 ${a}／买 ${b}`,buy:`买 ${a}／卖 ${b}`,entryFormula:`${a} Bid − ${weight}${b} Ask`,exitFormula:`${a} Ask − ${weight}${b} Bid`};
  }
  function nameOptions(id,names) {
    for(const option of el(id)?.options||[])if(names[option.value])option.textContent=names[option.value];
  }
  function comparisonValue(value,s) {
    const factor=10**(s.entry_confirmation_decimals??2),scaled=Math.abs(value)*factor;
    return Math.sign(value)*Math.floor(scaled+.5+Number.EPSILON*scaled*2)/factor;
  }
  function entryMatched(s,d,value,bound) {
    if(!Number.isFinite(value)||!Number.isFinite(bound))return false;
    if(s[`entry_${d}_confirmation_mode`]==='equal')return comparisonValue(value,s)===comparisonValue(bound,s);
    return d==='reverse'?value<=bound:value>=bound;
  }
  function entryDistance(s,d,value,bound) {
    return s[`entry_${d}_confirmation_mode`]==='equal'?Math.abs(comparisonValue(value,s)-comparisonValue(bound,s)):Math.max(0,d==='reverse'?value-bound:bound-value);
  }
  function ambiguousEntry(q,held=false) {
    const s=last?.strategy_runtime||{};
    const upper=Number.isFinite(q?.entry_threshold)?q.entry_threshold:s.entry_spread_usd;
    const lower=Number.isFinite(q?.entry_lower_threshold)?q.entry_lower_threshold:s.entry_lower_usd;
    return !held&&s.direction_mode==='auto'&&Number.isFinite(q?.entry)&&Number.isFinite(q?.exit)&&entryMatched(s,'forward',q.entry,upper)&&entryMatched(s,'reverse',q.exit,lower);
  }
  const recordSelection=g=>!el('record-pair-filter')?.value||el('record-pair-filter').value==='all'||(g.pair?.id||'legacy')===el('record-pair-filter').value;
  const usd = x => Number.isFinite(Number(x)) ? `${Number(x)>=0?'+':''}${Number(x).toFixed(2)} USD` : '—';
  const escape = value => String(value ?? '').replace(/[&<>'"]/g, x => ({'&':'&amp;','<':'&lt;','>':'&gt;',"'":'&#39;','"':'&quot;'}[x]));
  const recordHint=(label,detail,key)=>`<span class="record-hint" tabindex="0" data-record-hint="${escape(detail)}" data-record-hint-key="${escape(key)}" aria-label="${escape(label+'：'+detail)}">${escape(label)}</span>`;
  function recordPage(key,items,label) {
    recordPages[key]??=1;
    const pages=Math.max(1,Math.ceil(items.length/recordPageSize));
    const page=recordPages[key]=Math.min(pages,Math.max(1,recordPages[key]));
    const start=(page-1)*recordPageSize;
    const button=(name,to,disabled)=>`<button type="button" data-record-table="${key}" data-record-page="${to}" aria-label="${label}${name}"${disabled?' disabled':''}>${name}</button>`;
    return {key,items:items.slice(start,start+recordPageSize),controls:`<nav class="records-pagination" aria-label="${label}分页">`+
      `<span>共 ${items.length} 条 · 每页 ${recordPageSize} 条${items.length?` · 当前 ${start+1}–${Math.min(start+recordPageSize,items.length)} 条`:''}</span><div>`+
      button('首页',1,page===1)+button('上一页',page-1,page===1)+`<span>第 ${page} / ${pages} 页</span>`+
      button('下一页',page+1,page===pages)+button('末页',pages,page===pages)+'</div></nav>'};
  }
  const recordTable=(html,page)=>`<div class="records-scroll" data-record-scroll="${page.key}">${html}</div>${page.controls}`;
  // Keep the native scroll surface and unchanged cells alive through live P&L updates.
  let groupPage=null;
  function updateGroupTable(page,rows) {
    const container=el('groups'),body=container.querySelector?.('[data-record-scroll="groups"] tbody');
    if(body&&groupPage&&body.rows.length===rows.length&&groupPage.controls===page.controls){
      let changed=false;
      for(let i=0;i<rows.length;i++){
        if(rows[i]===groupPage.rows[i])continue;
        const row=body.rows[i],next=document.createElement('tbody');
        next.innerHTML=rows[i];
        const cells=Array.from(next.rows[0].cells);
        if(row.cells.length!==cells.length)row.replaceWith(next.rows[0]);
        else cells.forEach((cell,j)=>{if(!row.cells[j].isEqualNode(cell))row.cells[j].replaceWith(cell);});
        changed=true;
      }
      groupPage={controls:page.controls,rows};
      return changed;
    }
    groupPage={controls:page.controls,rows};
    const html=recordTable(`<table class="records-table"><thead><tr><th>交易组 / 时间</th><th>状态</th><th>配平量 / 开仓金额</th><th>交易收益与手续费</th><th>资金费 / Swap</th><th>净收益</th><th>剩余敞口 / 原因</th><th>操作</th></tr></thead><tbody>${rows.join('')}</tbody></table>`,page);
    if(body){
      // A new trade or a page change can change the number of rows.
      body.innerHTML=rows.join('');
      container.querySelector('.records-pagination').outerHTML=page.controls;
    }else setRecordContent('groups',html);
    return true;
  }
  function setRecordContent(id,html) {
    const container=el(id),focused=document.activeElement;
    const scrolls=new Map([...container.querySelectorAll('[data-record-scroll]')].map(x=>[x.dataset.recordScroll,{top:x.scrollTop,left:x.scrollLeft}]));
    container.innerHTML=html;
    for(const pane of container.querySelectorAll('[data-record-scroll]')) {
      const saved=scrolls.get(pane.dataset.recordScroll);
      if(saved){pane.scrollTop=saved.top;pane.scrollLeft=saved.left;}
    }
    if(focused?.dataset?.recordTable) {
      const buttons=[...container.querySelectorAll('button[data-record-page]')].filter(x=>x.dataset.recordTable===focused.dataset.recordTable&&!x.disabled);
      (buttons.find(x=>x.textContent===focused.textContent)||buttons[0])?.focus({preventScroll:true});
    }
  }
  let activeRecordHint=null;
  function hideRecordHint() {el('record-tooltip').hidden=true;activeRecordHint=null;}
  function showRecordHint(target) {
    const tooltip=el('record-tooltip'),rect=target.getBoundingClientRect();
    tooltip.textContent=target.dataset.recordHint;tooltip.hidden=false;
    const width=tooltip.offsetWidth,height=tooltip.offsetHeight;
    tooltip.style.left=Math.max(12,Math.min(rect.left,window.innerWidth-width-12))+'px';
    tooltip.style.top=Math.max(12,rect.bottom+8+height<window.innerHeight?rect.bottom+8:rect.top-height-8)+'px';
    activeRecordHint=target.dataset.recordHintKey;
  }
  for(const name of ['pointerover','focusin'])el('view-records').addEventListener(name,event=>{
    const target=event.target.closest?.('[data-record-hint]');
    if(target)showRecordHint(target);else hideRecordHint();
  });
  el('view-records').addEventListener('pointerleave',hideRecordHint);
  el('view-records').addEventListener('focusout',event=>{if(!event.relatedTarget?.closest?.('[data-record-hint]'))hideRecordHint();});
  document.addEventListener('keydown',event=>{if(event.key==='Escape')hideRecordHint();});
  window.addEventListener('scroll',hideRecordHint,true);
  window.addEventListener('resize',hideRecordHint);
  window.addEventListener('gold-workspace-changed',hideRecordHint);
  el('view-records').addEventListener('click',event=>{
    const button=event.target.closest?.('button[data-record-page]');
    if(!button||button.disabled||!last||!Object.hasOwn(recordPages,button.dataset.recordTable))return;
    hideRecordHint();
    const key=button.dataset.recordTable;
    recordPages[key]=Number(button.dataset.recordPage)||1;
    if(key==='groups')renderIncome(latestLive||last.quote);
    else if(key==='orders')setRecordContent('orders',orderRows(last.state?.orders||[],last.state?.groups||[]));
    else renderPositions(last.position_report);
    const container=el(key==='groups'?'groups':key==='orders'?'orders':'platform-positions');
    const buttons=[...container.querySelectorAll('button[data-record-page]')].filter(x=>x.dataset.recordTable===key&&!x.disabled);
    const replacement=buttons.find(x=>x.textContent===button.textContent)||buttons[0];
    replacement?.focus({preventScroll:true});
    container.querySelector?.(`[data-record-scroll="${key}"]`)?.scrollTo?.({top:0});
  });
  const eventLabels={old_unknown_auto_check:'旧请求后台空仓核验',old_unknown_flat_archived:'旧记录已核验空仓并归档（历史待查）',opening_fee_verified:'开仓成交手续费已核验',boot:'程序启动',start:'启动自动开仓',pause:'暂停自动开仓',entry_preflight_blocked:'开仓预检暂未通过',entry_skipped:'跳过本次开仓',group_opening:'准备开仓',group_opened:'双边开仓完成',group_closed:'交易组已结束',order_intent:'准备发送订单',order_result:'订单回报',order_reconciled:'订单对账完成',entry_recovered:'延迟回报已确认，双边开仓完成',order_reconcile_retry:'订单对账重试',order_reconcile_exhausted:'快速确认结束，继续低频对账',close_requested:'请求平仓',close_attempt:'尝试平仓',exit_deferred:'止盈复查未通过，继续等待',exit_signal:'触发退出条件',entry_threshold_applied:'开仓阈值已更新',reconciled:'持仓对账通过',paper_reconciled:'纸面持仓对账通过',auto_reconciled_flat:'空仓自动对账通过',costs_verified:'费用已核验',cost_verification_pending:'等待费用核验',exit_rules_updated:'已有组退出规则已修改',external_orders_resolved:'原订单成交已核对',recovery_flat_confirmed:'已确认旧组双边平仓',external_position_changed:'发现平台持仓变化，已暂停交易',external_close_backfilled:'平台外部平仓记录已回补',adoption_management:'已有仓位管理状态变更',adoption_closing_costs_checked:'接管仓位平仓费用已核验'};
  eventLabels.index_peak='指数组合持仓净收益峰值更新';
  eventLabels.liquidation_protection_armed='平台确认强平，安排保护性平仓';
  const eventFields={request_ms:'下单回报耗时（毫秒）',query_ms:'订单查询耗时（毫秒）',query_timeout_ms:'查询超时预算（毫秒）',error_kind:'错误分类',reason_code:'暂停原因代码',reason_label:'暂停原因',time_ms:'记录时间（毫秒）',enabled_before:'暂停前开仓已启用',keep_entry:'保留原确认时限',threshold:'开仓阈值',reason:'原因',state:'状态',group:'交易组',id:'订单标识',leg:'平台',action:'操作',qty:'数量',price:'价格',status:'回报状态',error:'说明',result:'回报',mode:'模式',entry:'开仓价差',value:'数值',attempt:'尝试次数',net:'净收益',net_estimate:'预估净收益',signal_spread:'触发价差',binance_qty:'交易所数量',mt5_lots:'MT5手数',position_mode:'持仓模式',enabled:'启用',code:'原因代码',ticket:'订单号',submitted:'已发送',raw_status:'交易所状态',error_code:'错误码',fee:'手续费',changes:'修改项',before:'原规则',after:'新规则',revision:'规则版本',contraction:'触发收窄量',target_contraction:'目标收窄量',target_spread:'目标退出价差',min_net_profit:'最低净收益',estimated_net:'触发预估净收益',estimated_net_before_rebate:'触发不含返佣净收益',estimated_gross:'触发预估毛收益',estimated_exit_fee:'触发预计平仓费',estimated_rebate:'触发预计返佣',valuation_fx:'收益换算汇率',entry_spread:'开仓价差',basket_estimated_net:'篮子触发预估净收益',target_mode:'止盈方式',take_contraction_usd:'收窄量',exit_spread_usd:'退出价差',require_net_profit:'要求最低净收益',min_net_profit_usd:'最低净收益',group_loss_enabled:'单组亏损限制启用',group_max_loss_usd:'单组最大亏损',max_hold_minutes:'从原开仓计持仓时限（分钟）'};
  const eventValues={waiting:'等待检查',checking:'检查中',expired:'已过期',failed:'失败',ready:'通过',done:'已结束',pending:'待确认',unknown:'未知',binance:'交易所',mt5:'MT5',open:'开仓',close:'平仓',paper:'纸面',live:'实盘',hedge:'双向持仓',one_way:'单向持仓',contraction:'价差收窄',absolute:'绝对退出价差'};
  const confirmationLabels={positions_unavailable:'持仓读取暂不可用',identity_unresolved:'订单归属尚未确认',
    deals_missing:'未查到与本单严格匹配的成交',pending_unavailable:'当前委托查询暂不可用',order_pending:'平台委托尚未结束',
    order_history_missing:'历史订单尚未返回',order_identity_mismatch:'历史订单归属不一致',order_not_terminal:'历史订单尚未结束',
    fill_volume_invalid:'历史订单数量字段异常',fill_volume_mismatch:'历史订单数量与成交明细不一致',
    deals_ambiguous:'成交明细存在歧义',deal_fields_invalid:'成交数量或价格字段无效',query_exception:'成交查询返回字段异常'};
  Object.assign(eventFields,{confirmation:'MT5成交核对',stage:'核对阶段',reads:'查询路径',api:'读取接口',
    fee_verified:'成交手续费已核验',fee_verified_ms:'费用核验时间',
    has_ticket:'已取得订单号',has_deal:'已取得成交号',has_position:'已取得持仓票据',has_position_identifier:'已取得持仓标识',
    position_matches:'匹配持仓数',deal_matches:'匹配成交数',order_matches:'匹配历史订单数',order_state:'平台订单状态',
    volume_initial:'订单初始手数',volume_current:'订单剩余手数',deal_lots:'明细成交手数',filled_lots:'订单成交手数',
    rows:'返回记录数',valid:'通过本机字段校验'});
  function eventDetails(value,key='') {
    if(value&&typeof value==='object') return Object.entries(value).map(([k,v])=>`${eventFields[k]||k}：${eventDetails(v,k)}`).join('；');
    if(typeof value==='boolean')return value?'是':'否';
    if(key==='stage')return confirmationLabels[value]||(value==='confirmed'?'成交已核对':String(value??'—'));
    return ['state','status','leg','action','mode','position_mode','target_mode'].includes(key)?(eventValues[value]||String(value??'—')):String(value??'—');
  }
  function renderEvents(events) {
    const rows=[];
    for(const event of events.slice(0,100)) {
      const previous=rows[rows.length-1], signature=event.kind+JSON.stringify(event.data||{});
      if(previous&&previous.signature===signature&&Math.abs(previous.time-event.time)<15000) {previous.count++;continue;}
      rows.push({...event,signature,count:1});
    }
    const content=rows.map(x=>{
      const data=x.data||{};
      const detail=x.kind==='entry_preflight_blocked'
        ?`开仓阈值 ${data.threshold??'—'} USD/盎司；${data.reason||'旧日志未记录具体原因，请查看开仓阈值下方的预检状态'}；本次未下单，等待预检通过`
        :eventDetails(data);
      return `${dateTime(x.time)}  ${eventLabels[x.kind]||'技术事件（'+x.kind+'）'}${x.count>1?'（合并 '+x.count+' 条）':''}\n${detail}`;
    }).join('\n\n')||'暂无交易事件';
    const node=el('trade-events');
    if(node.textContent!==content) {
      const offset=node.scrollTop;node.textContent=content;node.scrollTop=offset;
    }
  }
  let chart, timer, busy=false, pauseBusy=false, last=null, resetChartZoom=true, actionError='', reconcileError=false, connectionUncertain=false, connectionRequestBusy=false;
  let connectionRequestedAt=0;
  const currentConnection=attempt=>Number(attempt?.started_ms)>=connectionRequestedAt;
  let chartView=null, stream=null, streamReady=false, paintPending=false, lastPaintAt=0, chartSamples=[], plotGeneration=0, latestLive=null, statusBusy=false;
  let chartHover=null,chartTooltipPending=false;
  let pendingQuotes=[], paintTimer=null, paintFrame=null, plotController=null;
  let latestWait=null,progressState=null,progressRefresh=null;
  let historyDirty=true, historyKey=null, historyLoadedAt=0, historyRevision=0;
  let referenceHistory=null,historyWarning='';
  function invalidateHistory(){historyDirty=true;historyRevision++;}
  // Keep the browser-side high-frequency window bounded; longer history comes
  // from the local SQLite chart endpoint and is already downsampled for display.
  const quoteBuffer=window.GoldPairQuotes?new window.GoldPairQuotes.ChartBuffer(30000,20000):null;
  let appliedMinutes=1440;
  const chartMinutes=()=>Number(el('chart-window').value)||appliedMinutes;
  const durationLabel=m=>m%1440===0?`${m/1440} 天`:m%60===0?`${m/60} 小时`:`${m} 分钟`;
  function windowStart(){return Date.now()-chartMinutes()*60000;}
  let resumeFrom=null,zoomTimer=null,replayNote='';
  const detailRequests={resume:null,zoom:null};
  function flushQuotes(){
    if(pendingQuotes.length&&quoteBuffer){
      chartSamples=quoteBuffer.merge(pendingQuotes,windowStart(),last?.quote?.key);
      pendingQuotes=[];
    }
  }
  function cancelDetails(reset=false){
    clearTimeout(zoomTimer);
    for(const kind of ['resume','zoom']){detailRequests[kind]?.abort();detailRequests[kind]=null;}
    if(reset){resumeFrom=null;replayNote='';}
  }
  async function chartDetail(kind,start,end){
    const key=last?.quote?.key;
    if(!key||!quoteBuffer||document.hidden||el('view-trading')?.hidden)return;
    const since=Math.max(windowStart(),Date.now()-86400000,Math.floor(start)),until=Math.min(Date.now(),Math.ceil(end));
    if(since>until){if(kind==='resume')resumeFrom=null;return;}
    const controller=new AbortController();detailRequests[kind]?.abort();detailRequests[kind]=controller;
    try{
      const data=await request('/api/trading/chart-detail?since='+since+'&until='+until,undefined,controller);
      if(detailRequests[kind]!==controller||document.hidden||key!==last?.quote?.key||key!==data.key)return;
      // These compact points are chart-only. Never replay a trade, refresh a quote
      // clock or feed old observations into the manual execution panel.
      const rows=data.samples.map(row=>({...row,key,...(row.gap_before?{gap_before:{...row.gap_before,key}}:{})}));
      if(kind==='resume'){
        resumeFrom=null;
        chartSamples=quoteBuffer.merge(rows,windowStart(),key);
        replayNote=rows.length?' 已补读 '+date(since)+' 至 '+date(until)+' 的本机记录，按时间去重。':' 该时段暂无额外的本机记录。';
      }else chartSamples=quoteBuffer.replaceFocus(rows,windowStart(),key);
      paintSoon();
    }catch(error){
      if(detailRequests[kind]===controller&&kind==='resume'){
        replayNote=' 后台时段精细补读失败，仍显示已加载的采样。';resumeFrom=null;paintSoon();
      }
    }finally{if(detailRequests[kind]===controller)detailRequests[kind]=null;}
  }
  function zoomDetail(){
    clearTimeout(zoomTimer);detailRequests.zoom?.abort();detailRequests.zoom=null;
    // Wait for the user to stop dragging; never reload the full chart on zoom.
    zoomTimer=setTimeout(()=>{
      if(!chartView||el('chart-focus').value==='profit'||document.hidden)return;
      chartDetail('zoom',chartView.start,chartView.end);
    },300);
  }
  function clearChartHover(){
    const active=chartHover||chartTooltipPending;
    chartHover=null;chartTooltipPending=false;
    if(active)chart?.dispatchAction?.({type:'hideTip'});
  }
  function restoreChartHover(){
    if(!chartTooltipPending)return;
    chartTooltipPending=false;
    const hover=chartHover;
    if(!hover)return;
    if(document.hidden||el('view-trading')?.hidden||hover.key!==last?.quote?.key){clearChartHover();return;}
    const x=chart.convertToPixel?.({xAxisIndex:0},hover.time);
    if(!Number.isFinite(x)||!chart.containPixel?.({gridIndex:0},[x,hover.y])){clearChartHover();return;}
    // Keep the inspected time and popup position while the live axis advances.
    // Restore after rendering, rather than a timeout that could reopen a left chart.
    chart.dispatchAction?.({type:'showTip',x,y:hover.y,position:[hover.x+12,hover.y+12]});
  }
  let incomeTimer=null,lastIncomePaint=0;
  function paintSoon(){
    if(el('view-trading')?.hidden) {
      // Coalesce quote bursts on the records tab. Status/action renders stay immediate.
      if(!document.hidden&&el('view-records')?.hidden===false&&incomeTimer===null){
        const delay=150-(Date.now()-lastIncomePaint);
        if(delay<=0)renderIncome(currentQuote());
        else incomeTimer=setTimeout(()=>{
          incomeTimer=null;
          if(!document.hidden&&!el('view-records').hidden)renderIncome(currentQuote());
        },delay);
      }
      return;
    }
    if(document.hidden||paintPending)return;paintPending=true;
    const run=()=>{
      paintPending=false;paintTimer=null;paintFrame=null;
      if(document.hidden)return;
      flushQuotes();
      lastPaintAt=Date.now();renderClosePreview();drawChart(chartSamples);renderIncome(currentQuote());
    };
    const delay=Math.max(0,(chartSamples.length>3000||chartHover?100:50)-(Date.now()-lastPaintAt));
    if(delay) paintTimer=setTimeout(run,delay);
    else if(window.requestAnimationFrame) paintFrame=window.requestAnimationFrame(run);
    else paintTimer=setTimeout(run,16);
  }
  function currentQuote(){
    const key=last?.quote?.key||last?.quote_wait?.key;
    return latestLive&&(!key||latestLive.key===key)&&latestLive.time_ms>(last?.quote?.time_ms||0)?latestLive:last?.quote;
  }
  function currentQuoteWait(){
    const key=last?.quote?.key||last?.quote_wait?.key,q=currentQuote();
    const wait=[last?.quote_wait,latestWait].filter(w=>w&&(!key||w.key===key))
      .reduce((latest,w)=>!latest||w.time_ms>latest.time_ms?w:latest,null);
    return last?.connected&&wait&&(!q||wait.key===q.key&&wait.time_ms>q.time_ms)?wait:null;
  }
  function quoteWaitText(wait,brief=false){
    const name=legLabel(wait,'binance'),health=wait.quote_health||{},refresh=wait.refresh||{};
    const state=refresh.in_flight?'REST 补取中':refresh.error_code==='READ_FAILED'?'REST 读取失败，等待重试':'等待 REST 刷新';
    return `等待 ${name} 新鲜盘口 · ${state}`+(brief?'':
      (Number.isFinite(refresh.elapsed_ms)?` ${n(refresh.elapsed_ms)} ms`:'')+
      (Number.isFinite(refresh.retry_ms)&&refresh.retry_ms>0&&!refresh.in_flight?` ${n(refresh.retry_ms)} ms`:'')+
      (Number.isFinite(health.a_age_ms)?` · 上次缓存年龄 ${n(health.a_age_ms)} ms（已排除）`:'')+
      (quoteChannelDetails(health).length?' · '+quoteChannelDetails(health).join(' / '):''));
  }
  function streamLabel(){
    const badge=el('chart-live-status');if(!badge)return;
    const q=currentQuote();
    const waiting=currentQuoteWait();
    const stale=q&&!freshPair(q);
    badge.textContent=!last?.connected?'未连接 · 图表保留历史':waiting?quoteWaitText(waiting,true):stale?'行情过期或双边不同步':streamReady?'图表长连接 · 收到报价即更新':'图表重连中 · 历史保留';
    badge.classList.toggle('warning',!!waiting||!streamReady||stale||!last?.connected);
    if(waiting)el('quote-latency').textContent=quoteWaitText(waiting);
    else if(q){
      const age=x=>Math.max(0,Date.now()-(x?.observed_ms||x?.time_ms||0)),sourceTime=x=>x?.source_time_ms||x?.time_ms||0;
      const sourceGap=Math.abs(sourceTime(q.mt5)-sourceTime(q.binance));
      el('quote-latency').textContent=`${legLabel(q,'mt5')} ${q.mt5_transport||'行情'} · ${legLabel(q,'binance')} ${q.binance_transport||'行情'} · 报价年龄：品种 B ${age(q.mt5)} ms / 品种 A ${age(q.binance)} ms · 本机收到时间差 ${Math.abs((q.mt5?.observed_ms||0)-(q.binance?.observed_ms||0))} ms · 原始时间差 ${sourceGap>=60000?'约 '+n(sourceGap/60000)+' 分钟（不代表传输延迟）':sourceGap+' ms'}${q.exchange_stream_status?.error?' · '+q.exchange_stream_status.error:''}${q.valid===false?' · '+quoteHealthText(q.quote_health,q):''}`;
    }else el('quote-latency').textContent='等待报价';
  }
  function freshPair(q){
    const s=last?.strategy_runtime||{},now=Date.now();
    const times=['binance','mt5'].map(leg=>q?.[leg]?.observed_ms??q?.[leg]?.time_ms);
    return q?.valid!==false&&times.every(t=>Number.isFinite(t)&&now-t>=-1000&&now-t<=(s.max_quote_age_ms??3000))&&Math.abs(times[0]-times[1])<=(s.max_clock_skew_ms??2000);
  }
  function handleProgress(events){
    const labels={dispatch:'正在提交',accepted:'平台已接受，待成交',waiting:'等待核对',filled:'已成交',partial:'部分成交',empty:'零成交',unsent:'未发送',
      prechecked:'预检通过，正在保存',group_opened:'双边开仓已确认',group_closed:'交易组已平',journal_failed:'保存失败，未发单',exit_deferred:'平仓条件已变化',entry_skipped:'本次未开仓',exit_signal:'触发平仓，正在复查',close_requested:'已请求平仓'};
    for(const ev of events){
      if(!last?.connected||ev.key&&ev.key!==last?.quote?.key)continue;
      const box=el('execution-progress');
      if(box&&ev.group&&labels[ev.stage]){
        const action=ev.action||(['exit_signal','group_closed','exit_deferred','close_requested'].includes(ev.stage)?'close':'open');
        if(progressState?.time>ev.time_ms)continue;
        if(progressState?.id!==ev.group||progressState.action!==action)progressState={id:ev.group,action,legs:{}};
        progressState.time=ev.time_ms;
        if(ev.leg){
          const amount=Number.isFinite(ev.qty)?` ${n(ev.qty)}/${n(ev.requested)}`:'';
          progressState.legs[ev.leg]=`${legLabel(last,ev.leg)} ${labels[ev.stage]}${amount}${Number.isFinite(ev.journal_ms)?` · 保存 ${ev.journal_ms} ms`:''}${Number.isFinite(ev.request_ms)?` · 请求 ${ev.request_ms} ms`:''}`;
        }
        box.hidden=false;
        box.textContent=[`#${ev.group} · ${action==='open'?'开仓':'平仓'} · ${date(ev.time_ms)}`,
          ...Object.values(progressState.legs),ev.leg?'':labels[ev.stage]].filter(Boolean).join('\n');
      }
    }
    if(events.length&&!progressRefresh){
      const refresh=()=>{
        progressRefresh=null;if(document.hidden)return;
        if(statusBusy||busy){progressRefresh=setTimeout(refresh,150);return;}
        status(false).catch(()=>{});
      };
      progressRefresh=setTimeout(refresh,80);
    }
  }
  function startStream(){
    if(document.hidden||!window.EventSource||stream)return;
    stream=new window.EventSource('/api/trading/stream');
    const source=stream;
    stream.onopen=()=>{streamReady=true;streamLabel();};
    stream.onerror=()=>{streamReady=false;streamLabel();};
    stream.addEventListener('quotes',event=>{
      if(document.hidden||source!==stream)return;
      try {
        const payload=JSON.parse(event.data),key=last?.quote?.key;
        if(payload.progress)handleProgress(payload.progress);
        const rows=(payload.samples||[]).filter(q=>!key||q.key===key);
        if(rows.length){
          const waiting=rows.filter(q=>q.kind==='quote_wait'&&q.valid===false).at(-1);
          if(waiting&&(!latestWait||waiting.time_ms>=latestWait.time_ms))latestWait=waiting;
          if(latestLive&&rows[0].time_ms-latestLive.time_ms>10000){
            if(resumeFrom===null)resumeFrom=latestLive.time_ms;
            invalidateHistory();
          }
          for(const row of rows)pendingQuotes.push(row);
          if(pendingQuotes.length>30000)pendingQuotes=pendingQuotes.slice(-30000);
          const quotes=rows.filter(q=>Number.isFinite(q.entry)&&Number.isFinite(q.exit));
          if(quotes.length&&(!latestLive||quotes.at(-1).time_ms>=latestLive.time_ms))latestLive=quotes.at(-1);
          const previous=last?.manual_entry_preview;
          if(previous?.quote_valid&&rows.some(r=>r.key===previous.key&&r.valid===false&&r.time_ms>=previous.quote_time_ms))
            previous.quote_valid=false;
          const live=payload.live;
          if(live&&live.key===key&&live.time_ms===currentQuote()?.time_ms&&last?.connected){
            if(last.strategy_runtime)last.strategy_runtime.entry_confirmation=live.entry_confirmation;
            if(live.preview)last.manual_entry_preview={...last.manual_entry_preview,...live.preview};
            if(live.closes)for(const g of last.state.groups){
              if(g.key===key&&g.status==='open'&&g.pair?.exchange==='lighter')g.close_liquidity_preview=live.closes[g.id]||{state:'unavailable'};
            }
            if(live.evaluation?.length)last.entry_evaluation={...last.entry_evaluation,current:live.evaluation};
          }
          if(!busy&&!window.goldPairUiBusy&&(waiting||live))renderManualControls(last?.config_pending||Boolean(connectionConfigNotice())||pendingControls);
          showQuote(currentQuote());
          paintSoon();
        }
        streamLabel();
        if(payload.reset)invalidateHistory();
        if(historyDirty&&!plotController&&!el('view-trading')?.hidden&&(payload.reset||Date.now()-historyLoadedAt>15000))plot().catch(error=>text('trading-result','恢复历史失败：'+error.message,true));
      } catch(error){text('trading-result','行情推送解析失败：'+error.message,true);}
    });
  }
  let adoptionPreview=null, adoptionReportTime=null, adoptionGroupId=null, adoptionRevision=0;

  async function request(path, body, controller=new AbortController()) {
    const timeout=setTimeout(()=>controller.abort(),30000);
    try {
      const response = await fetch(path, {signal:controller.signal,method:body === undefined?'GET':'POST',headers:{'Content-Type':'application/json','X-Local-App':'GoldPairLocal'},body:body===undefined?undefined:JSON.stringify(body),cache:'no-store'});
      const result = await response.json();
      if (!response.ok || result.ok===false) throw Error((result.errors || [result.error || '请求失败']).join('；'));
      return result;
    } catch(error) {
      if(error.name==='AbortError') {
        const timeoutError=Error('请求超过 30 秒，操作结果尚未确认，请检查网络或 MT5 终端。');
        timeoutError.requestTimedOut=true;throw timeoutError;
      }
      throw error;
    } finally { clearTimeout(timeout); }
  }
  function lock(value, activeId, label) {
    busy=value;
    for(const id of ['trading-connect','trading-reconcile','trading-toggle','trading-close','apply-entry','adoption-read','adoption-preview','adoption-confirm','adoption-manage','exit-rule-apply','trade-mode-apply','manual-open-forward','manual-open-reverse','chart-manual-close']) {
      el(id).disabled=value;
      el(id).classList.toggle('processing', value);
    }
    if(!value) el('adoption-confirm').disabled=!adoptionPreview;
    const active=activeId&&el(activeId);
    if(active?.tagName==='BUTTON') {
      if(value) { active.dataset.label=active.textContent; active.dataset.pendingLabel=label||'处理中…'; active.textContent=active.dataset.pendingLabel; }
      else if(active.textContent===active.dataset.pendingLabel) active.textContent=active.dataset.label||active.textContent;
    }
  }
  async function action(work, activeId, label) {
    const urgent=['trading-close','group-close','chart-manual-close'].includes(activeId);
    if(busy||window.goldPairUiBusy&&!urgent)return; actionError='';reconcileError=false;
    lock(true,activeId,label);
    if(typeof setUiBusy==='function')setUiBusy(1);else window.goldPairUiBusy=true;
    text('trading-result', label||'正在处理，请稍候…');
    const adoptionAction=activeId?.startsWith('adoption-');
    if(adoptionAction)text('adoption-feedback',label||'正在处理…');
    try {
      await work();
      if(adoptionAction)text('adoption-feedback',activeId==='adoption-confirm'?'已登记接管；旧仓管理尚未启动，本次没有下单。':'操作完成，请查看下方预览或管理状态。');
    } catch(error) {
      reconcileError=activeId==='trading-reconcile';actionError='本次操作未完成：'+error.message; text('trading-result',actionError,true);
      if(activeId==='trading-connect'&&last)render(last);
      if(adoptionAction)text('adoption-feedback',actionError,true);
      if(activeId==='exit-rule-apply'){exitPreview=null;text('exit-rule-result',actionError,true);}
    }
    finally {
      if(typeof setUiBusy==='function')setUiBusy(-1);else window.goldPairUiBusy=false;
      lock(false,activeId);updateWorkflow();renderExitEditor();
    }
  }
  function exitConfirmationHint(g) {
    const progress=g.exit_confirmation||{},required=Number(g.parameters?.exit_confirmation_ticks??1);
    if(g.status!=='open'||required<=1)return '';
    const count=Number.isInteger(progress.count)?progress.count:0;
    return `<br><span class="muted" title="价差和要求的净收益须连续达标；重复读取同一报价不计数，未达标重新累计。手动平仓及保护退出不等待。">止盈确认 ${n(count)}/${n(required)}</span>`;
  }
  function closeCapacityHint(g) {
    if(g.pair?.exchange!=='lighter'||g.status==='closed')return '';
    const p=g.close_liquidity_preview;
    const title=(reverse(g)?'按本机最新 Lighter 买盘累计计算卖出平多的数量；':'按本机最新 Lighter 卖盘累计计算买回空单的数量；')+'普通或保护滑点沿用本组规则。盘口占用上限仅作参考，手动平仓不等待盈利条件；点击时行情可能变化，仍可能部分成交。本提示不触发平台查询。';
    let label='Lighter 平仓盘口待更新';
    if(p?.state==='flat')label='Lighter 已无待平数量';
    else if(p&&['ready','insufficient'].includes(p.state)) {
      label=`Lighter 滑点内可${reverse(g)?'卖出平多':'买回'} ${n(p.available)} XAU<br>允许滑点 ${n(p.slippage_usd)} USD；本组待平 ${n(p.requested)} XAU<br>按 ${n(p.max_usage_percent)}% 占用参考 ${n(p.allowed)} XAU · ${p.ready?'可覆盖':'覆盖不足'}`;
      if(Number.isFinite(p.vwap))label+=`<br>整笔预计均价 ${n(p.vwap)} USDC`;
    }
    return `<br><span class="muted close-capacity" title="${title}">${label}</span>`;
  }
  function completionRules(g) {
    const s=g.parameters||{},d=g.entry_completion;
    let rule=g.entry_dispatch==='parallel'?'并发开仓保持原确认窗口':s.entry_completion_enabled===true
      ?`按价差补第二腿：允许恶化 ${n(s.entry_completion_slippage_usd)} 价差点；正常 ${n(s.max_unhedged_ms)} ＋恢复 ${n(s.entry_recovery_ms)} ms（原开仓起算）`
      :'按价差补第二腿：关闭';
    if(d) {
      const labels={COMPLETION_READY:'补齐检查通过',COMPLETION_PRICE:'价差恶化超限',COMPLETION_DEPTH:'第二腿盘口不足或无效',
        COMPLETION_COST:'盘口成本保护未通过',COMPLETION_QUOTE:'报价不可用',COMPLETION_EXPIRED:'恢复窗口结束',COMPLETION_INTERRUPTED:'流程中断，禁止补单'};
      rule+=`<br>补齐记录：${labels[d.code]||'待核对'}；触发 ${n(d.signal_spread)}，允许下限 ${n(d.minimum_spread)}，预计配对 ${n(d.estimated_spread)}，剩余 ${n(d.remaining_ms)} ms`;
    }
    return rule;
  }
  function nativeGroupRow(g,orders,states) {
    const v=g.valuation||{},s=g.parameters||{},costs=g.costs||{},pending=unconfirmed(g,orders);
    const guarded=valuationPending(g,orders),value=x=>guarded?'待核对':usd(x);
    const a=escape((g.pair?.endpoints?.binance?.name?g.pair.endpoints.binance.name+' · ':'')+g.symbol),b=escape((g.pair?.endpoints?.mt5?.name?g.pair.endpoints.mt5.name+' · ':'')+g.mt5_symbol),remaining=v.remaining||{};
    const sizeLabel=g.leg_lots?'A '+n(g.leg_lots.binance)+' 手 / B '+n(g.leg_lots.mt5)+' 手':'双腿各 '+n(g.lots)+' 手';
    const basis=g.index_factor?'A−'+n(g.index_factor)+'×B':'A−B';
    const direction=reverse(g)?`买 ${a} / 卖 ${b}`:`卖 ${a} / 买 ${b}`;
    const reason=[g.reason||'无额外原因',g.execution_warning,
      g.exit_decision?`退出触发：${g.reason}；触发 ${basis} 价差 ${n(canonical(g,g.exit_decision.signal_spread))}；触发预估净收益 ${usd(g.exit_decision.estimated_net)}`:''].filter(Boolean).join('；');
    const owned=leg=>orders.filter(o=>o.group===g.id&&o.action==='open'&&o.leg===leg).reduce((total,o)=>total+Number(o.result?.qty||0)*Number(o.result?.price||0)*g.leg_contracts[leg],0);
    const action=g.status==='closed'?'':g.status==='closing'?'<button disabled>平仓处理中…</button>':`<button data-close="${escape(g.id)}"${busy?' disabled':''}>${g.status==='attention'?'重试平仓':'平仓'}</button>`;
    const edit=g.status==='open'&&!pending.length?`<button data-edit-exit="${escape(g.id)}" type="button"${busy?' disabled':''}>调整退出条件与返佣</button>`:'';
    const rules=`<details class="help-details" data-group-rules="${escape(g.id)}"${expandedRules.has(g.id)?' open':''}><summary>本组已锁定规则</summary><p class="note">${direction}；${sizeLabel}<br>合约大小：${n(g.leg_contracts.binance)} / ${n(g.leg_contracts.mt5)}<br>止盈：${s.target_mode==='absolute'?basis+' 退出价差 '+(reverse(g)?'≥ ':'≤ ')+n(s.exit_spread_usd):'收窄 ≥ '+n(s.take_contraction_usd)} 价差点<br>止盈连续新报价：${n(s.exit_confirmation_ticks??1)} 次<br>最低净收益：${s.require_net_profit?usd(s.min_net_profit_usd):'未要求'}<br>单组亏损退出：${s.group_loss_enabled?usd(s.group_max_loss_usd):'未启用'}；最长持仓：${Number(s.max_hold_minutes)>0?n(s.max_hold_minutes)+' 分钟':'未启用'}<br>普通 / 保护滑点：${n(s.max_slippage_usd)} / ${n(s.unwind_slippage_usd)}<br>${completionRules(g)}<br>组合价差滑移保护：${s.entry_spread_guard_enabled!==true?'关闭':'开启，允许恶化 '+n(s.entry_spread_slippage_usd??s.max_slippage_usd)+' 价差点'}<br>预计佣金返佣：品种 A ${n(costs.mt5_short_rebate_percent||0)}% / 品种 B ${n(costs.mt5_rebate_percent||0)}%<br>预计返佣计入退出判断，不代表到账；修改组合配置不会覆盖本组。</p></details>`;
    return `<tr><td><strong>#${escape(g.id)}</strong><br>${escape(g.pair.name)}<br>${dateTime(g.opened_ms)}${g.closed_ms?'<br>→ '+dateTime(g.closed_ms):''}</td><td>${recordHint(pending.length?'成交待确认':states[g.status]||g.status,reason,g.id+'-status')}${exitConfirmationHint(g)}</td><td>${sizeLabel}<br>${direction}<br><span class="muted">名义金额 ${owned('binance').toFixed(2)} ${escape(g.leg_profit_currencies?.binance||'USD')} / ${owned('mt5').toFixed(2)} ${escape(g.leg_profit_currencies?.mt5||'USD')}<br>${basis} 成交价差 ${n(canonical(g,g.entry))} 价差点</span></td><td>毛收益 ${value(v.gross)}<br>${v.fees_verified||v.costs_verified?'已核验成交手续费':'成交手续费（含估算）'} ${value(-Number(v.fees||0))}<br>预计平仓费 ${value(-Number(v.estimated_exit_fee||0))}<br>品种 A ${value(-Number(v.estimated_exit_fee_binance||0))} / 品种 B ${value(-Number(v.estimated_exit_fee_mt5||0))}</td><td>双腿 Swap ${value(v.mt5_swap||0)}<br>预计返佣 ${value(v.estimated_rebate||0)}（未到账）</td><td class="${Number(v.net)>=0?'pnl-positive':'pnl-negative'}"><strong>${guarded?'—':usd(v.net)}</strong><br><span class="muted">${g.status==='closed'?'平仓净收益':'实时估算'}${v.conversion_stale?' · 外币点值过期，等待刷新':v.realized_pending?' · 外币利润待核对':g.conversion?' · 已折算 USD':''}${g.mode==='paper'?' · 纸面':''}</span></td><td>${recordHint(`品种 A ${guarded?'待核对':n(remaining.binance||0)+' 手'}`,reason,g.id+'-binance')}<br>${recordHint(`品种 B ${guarded?'待核对':n(remaining.mt5||0)+' 手'}`,reason,g.id+'-mt5')}</td><td>${action}${edit}${rules}</td></tr>`;
  }
  function renderGroupTable(groups, orders) {
    if(!groups?.length){
      groupPage=null;
      setRecordContent('groups','<p class="note">暂无本策略持仓或交易记录。</p>');
      return true;
    }
    const states={opening:'开仓中',open:'持仓中',closing:'平仓中',unwinding:'异常撤回',attention:'需人工处理',closed:'已平仓'};
    const page=recordPage('groups',groups.slice().reverse(),'交易组收益记录');
    const rows=page.items.map(g => {
      if(g.flat_archive)return `<tr><td><strong>#${escape(g.id)}</strong><br>${dateTime(g.opened_ms)}<br>归档 ${dateTime(g.flat_archive.checked_ms)}</td><td>${recordHint('空仓已归档 · 历史待查','用户确认归档；当时双边空仓及无挂单已核验。历史成交仍未确认；此记录不再阻止新开仓。',g.id+'-status')}</td><td>历史成交待查</td><td colspan="3">历史收益及费用待查，未计入统计</td><td>归档核验时双边空仓<br>核验不证明历史未成交</td><td>原请求保留在订单流水</td></tr>`;
      if(isNative(g))return nativeGroupRow(g,orders,states);
      const same=isNative(g),a=legLabel(g,'binance'),b=legLabel(g,'mt5'),unit=same?'手':'盎司';
      const v=g.valuation||{}, remaining=v.remaining||{};
      const pending=unconfirmed(g,orders), unknownLegs=new Set(pending.map(o=>o.leg)), unverified=valuationPending(g,orders);
      const remainingLabel=leg=>unverified?`日志 ${n(remaining[leg]||0)}（实际待核对）`:unknownLegs.has(leg)?`待确认（已确认 ${n(remaining[leg]||0)}）`:n(remaining[leg]||0);
      const own=orders.filter(o=>o.group===g.id&&o.action==='open'&&Number(o.result?.qty)>0);
      const amount=leg=>own.filter(o=>o.leg===leg).reduce((sum,o)=>sum+Number(o.result.qty)*Number(o.result.price)*(same?g.leg_contracts[leg]:1),0);
      const basis=g.imported?'接管旧仓 · 成本估算':g.mode==='paper'?'纸面估算':v.costs_verified?'平台已复核':v.fees_verified?'成交手续费已核验':'实盘估算';
      const funding=Number(v.binance_funding||0),swap=Number(v.mt5_swap||0);
      const fundingPending=g.mode==='live'&&!v.costs_verified&&(g.cost_checks?g.cost_checks.binance_funding!=='verified':g.funding_status?.state!=='verified');
      const fundingLabel=fundingPending?(g.funding_status?.checked_ms?`待更新（上次 ${usd(funding)}）`:'待核对'):usd(funding);
      const fundingTitle=g.cost_checks?.binance_funding==='verified'?'已核对开仓至平仓的资金费记录':g.funding_status?.checked_ms?`最近成功同步：${dateTime(g.funding_status.checked_ms)}；资金费净收入按持仓时段分摊，计入净收益`:'资金费同步成功后计入净收益；待核对不代表实际为零';
      const carryDetail=('binance_funding' in v||'mt5_swap' in v)?`<span title="${fundingTitle}">资金费 ${fundingLabel}</span><br>MT5 Swap ${usd(swap)}`:`合计 ${usd(v.carry||0)}`;
      const abnormalClosed=g.status==='closed'&&/拒单|异常|敞口|部分/.test(String(g.reason||''));
      const recoveryCheck=last.flat_recovery?.group===g.id?last.flat_recovery:null;
      const action=recoveryCheck||g.status==='closed'?'':g.status==='closing'?`<button disabled>${pending.length?'核对成交后继续平仓':'平仓处理中…'}</button>`:`<button data-close="${escape(g.id)}"${busy?' disabled':''}>${pending.length?'请求核对后平仓':g.status==='attention'?'重试平仓':'平仓'}</button>`;
      const editAction=g.status==='open'&&!g.imported&&!pending.length?`<button data-edit-exit="${escape(g.id)}" type="button"${busy?' disabled':''}>调整退出条件与返佣</button>`:'';
      const archiveAction=last.flat_recovery?.eligible&&last.flat_recovery.group===g.id?`<button data-archive-flat="${escape(g.id)}" type="button"${busy?' disabled':''}>确认归档旧记录</button>`:'';
      const recoveryLabels={waiting_budget:'等待查询额度',checking_history:'自动查历史',checking_positions:recoveryCheck?.checks===1?'空仓复核 1/2':'自动核验空仓',retrying:'自动核验重试',manual_confirmation:'自动核验完成 · 待确认'};
      const recoveryHint=recoveryCheck?.state?'<br>'+recordHint(recoveryLabels[recoveryCheck.state]||'自动核对',recoveryCheck.message||'',g.id+'-auto-check'):'';
      const recoveryAction=recoveryCheck?archiveAction||`<span class="muted">${escape(recoveryLabels[recoveryCheck.state]||'自动核对中')}<br>后台继续核对，无需点平仓</span>`:action+closeCapacityHint(g);
      const entryLabel=g.open_binance && Number.isFinite(Number(g.entry))?`<br><span class="muted" title="币安开仓成交价 × 该笔记录的 USDT/USD − MT5 开仓成交价；双边成交可能不在同一时刻">A−B 开仓成交价差 ${n(canonical(g,g.entry))} USD/盎司</span>`:'';
      const gridLabel=Number(g.grid_index||0)>0?`<br><span class="muted">网格补仓第 ${Number(g.grid_index)} 次</span>`:'';
      const exitFee=Number(v.estimated_exit_fee||0), exitBinance=Number(v.estimated_exit_fee_binance||0), exitMt5=Number(v.estimated_exit_fee_mt5||0);
      const feeDetail=unverified?'<br><span class="muted">预计平仓费待持仓核对</span>':exitFee>0?`<br><span class="muted" title="按当前币安 Ask × USDT/USD × 币安 taker 费率，加上 MT5 剩余手数 × 单边每手佣金估算">预计平仓费 -${exitFee.toFixed(2)} USD<br>币安 -${exitBinance.toFixed(2)} + MT5 -${exitMt5.toFixed(2)}</span>`:'';
      const rebate=Number(v.estimated_rebate||0),hasRebate=rebate>0||Number(g.costs?.binance_rebate_percent)>0||Number(g.costs?.mt5_rebate_percent)>0;
      const rebateDetail=hasRebate?`<br><span class="muted" title="按填写比例估计，含预计平仓费返佣；尚未核对到账，不覆盖原手续费">预计返佣 ${unverified?'待核对':usd(rebate)}（未确认到账）${unverified?'':'<br>未含返佣净收益 '+usd(v.net_before_rebate)}</span>`:'';
      const stateLabel=pending.length?'成交待确认 · '+(states[g.status]||g.status):abnormalClosed?'异常撤回已完成':states[g.status]||g.status;
      const stateDescriptions={opening:'正在发送或核对双边开仓成交',open:'已有双边持仓，按本组退出规则管理',closing:'正在发送或核对平仓成交，尚未确认双边平仓',unwinding:'开仓异常，正在处理已成交敞口',attention:'存在需要核对或人工处理的问题，请查看原因并核对平台持仓',closed:'本组交易已结束'};
      const statusDetail=[stateDescriptions[g.status]||stateLabel,pending.length?'有订单成交尚未确认，当前为'+(states[g.status]||g.status):'',basis,g.execution_warning].filter(Boolean).join('；');
      const decision=g.exit_decision;
      const exitDetail=decision?` 触发时：价差 ${n(decision.signal_spread)}，收窄 ${n(decision.contraction)} USD/盎司；预估净收益 ${usd(decision.estimated_net)}（含预计返佣 ${usd(decision.estimated_rebate)}）；最低净收益 ${decision.require_net_profit?usd(decision.min_net_profit):'未要求'}${Number.isFinite(decision.basket_estimated_net)?'；篮子预估净收益 '+usd(decision.basket_estimated_net):''}。这是下单前估算，实际成交与费用可能改变最终结果。`:'';
      const halt=g.close_halt,haltLeg=halt?.leg==='binance'?'币安':halt?.leg==='mt5'?'MT5':'平台';
      const haltDetail=halt?` 上次自动减仓停止：${haltLeg}平仓请求达到本组每个平台 ${n(halt.retry_limit)} 次上限；当时剩余币安 ${n(halt.remaining_binance)} XAU、MT5 ${n(halt.remaining_mt5)} 盎司。${g.status==='closed'?'当前已确认本组双边平仓。':'请核对平台后使用重试平仓。'}`:'';
      const protectionDetail=g.close_protection?` 单边剩余敞口使用本组保护滑点 ${n(g.parameters?.unwind_slippage_usd??g.parameters?.max_slippage_usd)} USD/盎司；价格限制不保证成交。`:'';
      const exposureDetail=`${a} ${remainingLabel('binance')} ${same?'手':'XAU'}；${b} ${remainingLabel('mt5')} ${unit}。${unverified?'当前仅有本机日志，实际持仓须核对平台。':''}${g.reason?'原因：'+g.reason:'暂无额外原因。'}${exitDetail}${haltDetail}${protectionDetail}`;
      const statusCell=recordHint(pending.length?'成交待确认':stateLabel,statusDetail,g.id+'-status')+exitConfirmationHint(g)+recoveryHint;
      const exposureCell=recoveryCheck?.eligible?recordHint('双边空仓已复核',recoveryCheck.message||'历史成交仍待查',g.id+'-flat'):recordHint(`${a} ${unverified?'待核对':unknownLegs.has('binance')?'待确认':n(remaining.binance||0)}`,exposureDetail,g.id+'-binance')+'<br>'+recordHint(`${b} ${unverified?'待核对':unknownLegs.has('mt5')?'待确认':n(remaining.mt5||0)}`,exposureDetail,g.id+'-mt5');
      const pnlLabel=g.flat_archive?'历史收益待查 · 未计入统计':unverified?'收益待核对':g.status==='closed'?(abnormalClosed?'异常撤回净结果':'平仓净收益')+(g.mode==='paper'?'（纸面模拟）':g.imported?'（含接管历史估算）':v.costs_verified?'':'（估算／待费用复核）'):'实时净收益（估算）';
      const feeLabel=g.mode==='paper'?'模拟成交手续费':v.costs_verified||v.fees_verified?'已核验成交手续费':'成交手续费（含估算）';
      const feeTitle=g.mode==='paper'?'按纸面配置模拟，不读取实盘成交费用':v.costs_verified||v.fees_verified?'已用平台成交记录核验；预计平仓费另列':'已发生成交缺少费用记录时暂按费率或每手佣金估算；持仓稳定后后台核验，接管前成本为用户录入';
      const s=g.parameters||{},ruleNumber=value=>Number.isFinite(value)?n(value):'—',ruleLabel=s.target_mode==='absolute'?`退出价差 ${reverse(g)?'≥':'≤'} ${ruleNumber(s.exit_spread_usd)}`:`收窄 ≥ ${ruleNumber(s.take_contraction_usd)}`;
      const savedRules=`<details class="help-details" data-group-rules="${escape(g.id)}"${expandedRules.has(g.id)?' open':''}><summary>${g.imported?'本组当前规则':'本组已锁定规则'}</summary><p class="note">止盈：${ruleLabel} USD/盎司${s.require_net_profit?'；净收益至少 '+usd(s.min_net_profit_usd):''}<br>止盈连续新报价：${n(s.exit_confirmation_ticks??1)} 次<br>单组亏损限制：${s.group_loss_enabled?usd(s.group_max_loss_usd):'未启用'}<br>持仓时限：${Number(s.max_hold_minutes)>0?n(s.max_hold_minutes)+' 分钟':'未启用'}<br>预计手续费返佣：币安 ${n(g.costs?.binance_rebate_percent||0)}% / MT5 ${n(g.costs?.mt5_rebate_percent||0)}%（计入净收益，非到账）<br>普通 / 保护滑点：${ruleNumber(s.max_slippage_usd)} / ${ruleNumber(s.unwind_slippage_usd)} USD/盎司<br>${completionRules(g)}<br>组合价差滑移保护：${s.entry_spread_guard_enabled!==true?'关闭':'开启，允许恶化 '+ruleNumber(s.entry_spread_slippage_usd??s.max_slippage_usd)+' 价差点'}<br>主页面改值不会覆盖本组规则；普通组可在下方退出条件入口单独预览确认。全策略总亏损限制按当前引擎参数执行。${g.imported?'接管组退出规则可在旧仓管理区单独修改。':''}</p></details>`;
      return exchangeCopy(`<tr><td><strong>#${escape(g.id)}</strong>${gridLabel}<br><span class="muted">${dateTime(g.opened_ms)}${g.closed_ms?'<br>→ '+dateTime(g.closed_ms):''}</span></td><td>${statusCell}</td><td>${n(g.lots)} 手 / ${n(g.qty)} 盎司<br>${escape(reverse(g)?nativeLabels(g).buy:nativeLabels(g).sell)}${g.entry_source==='manual'?' · 手动开仓':''}${entryLabel}<br><span class="muted">币安 ${amount('binance').toFixed(2)} USDT<br>MT5 ${amount('mt5').toFixed(2)} USD</span></td><td>毛收益 ${unverified?'待核对':usd(v.gross)}<br><span title="${feeTitle}">${feeLabel} ${usd(-Number(v.fees||0))}</span>${feeDetail}${rebateDetail}</td><td>${carryDetail}</td><td class="${Number(v.net)>=0?'pnl-positive':'pnl-negative'}"><strong>${unverified?'—':usd(v.net)}</strong><br><span class="muted">${pnlLabel}${hasRebate&&!unverified?' · 含预计返佣':''}${fundingPending?' · 资金费待核对':''}</span>${costCheckHint(g)}</td><td>${exposureCell}</td><td>${recoveryAction}${editAction}${savedRules}</td></tr>`,g);
    });
    return updateGroupTable(page,rows);
  }
  const costCheckLabels={verified:'已核验',NO_FILLS:'未查到成交',INCOMPLETE_FILLS:'成交数量未齐',
    FEE_FIELDS_MISSING:'缺少手续费字段',FEE_UNITS_UNVERIFIED:'手续费单位待确认',ORDER_MISMATCH:'成交归属不符',
    PRICE_MISMATCH:'成交均价不符',MISSING_TICKET:'缺少订单号',RATE_LIMIT:'查询额度不足',TIMEOUT:'查询超时',
    HISTORY_ERROR:'历史查询失败',INVALID_DATA:'成交字段无效',SDK_SCHEMA:'历史字段与 SDK 不匹配',
    HISTORY_HTTP_ERROR:'历史接口返回错误',MT5_HISTORY_PENDING:'费用或隔夜费待确认',FUNDING_PENDING:'资金费待确认'};
  function costCheckHint(g) {
    const c=g.cost_checks;
    if(g.status!=='closed'||!c)return '';
    const status=k=>costCheckLabels[c[k]]||'待核验';
    const done=g.costs_verified===true;
    const retry=Number.isFinite(c.retry_ms)&&Number.isFinite(g.cost_check_ms)?` · 最早 ${dateTime(g.cost_check_ms+c.retry_ms)} 自动重试`:'';
    const detail=`Lighter 成交手续费 ${c.verified_orders}/${c.total_orders} · ${status('binance_fees')}；MT5 手续费和隔夜费 · ${status('mt5_fees')}；资金费 · ${status('binance_funding')}${retry}`;
    const pending=['binance_fees','mt5_fees','binance_funding'].find(k=>c[k]!=='verified');
    const label=done?'整组费用已核验':`${{binance_fees:'Lighter',mt5_fees:'MT5',binance_funding:'资金费'}[pending]||'费用'} · ${status(pending)}`;
    return '<br>'+recordHint(label,detail,g.id+'-costs');
  }
  function orderRows(orders,groups) {
    const visibleGroups=new Set(groups.filter(recordSelection).map(g=>g.id));
    if(el('record-pair-filter')?.value&&el('record-pair-filter').value!=='all')orders=orders.filter(o=>visibleGroups.has(o.group));
    if(!orders?.length) return '<p class="note">暂无双边订单。每次下单意图会先持久化，再发送到平台。</p>';
    const byGroup=new Map(groups.map(g=>[g.id,g]));
    const openingLegsByGroup=new Map();
    for(const o of orders)if(o.action==='open') {
      if(!openingLegsByGroup.has(o.group))openingLegsByGroup.set(o.group,new Set());
      openingLegsByGroup.get(o.group).add(o.leg);
    }
    const page=recordPage('orders',orders.slice().reverse(),'双边订单流水');
    const rows=page.items.map(o=>{
      const r=o.result||{},g=byGroup.get(o.group),filled=Number(r.qty||0),price=Number(r.price||0);
      const selling=isNative(g)?((o.native_position_side===1)===(o.action==='open')):((o.leg==='binance')===(o.action==='open'));
      const direction=selling?'卖出':'买入';
      const quantity=isNative(g)?`${n(filled)} 手 / ${n(filled*g.leg_contracts[o.leg])} 合约数量`:o.leg==='mt5'&&g?`${n(filled)} 盎司 / ${n(filled/g.contract)} 手`:`${n(filled)} XAU`;
      const status=g?.flat_archive?'历史待查 · 空仓已归档':o.source==='external'?'平台外部平仓 · 已回补':o.imported?'原持仓成本登记（本次未下单）':r.status==='done'?(filled>0?'已成交':'未成交'):(r.status==='pending'?'待确认':'状态未知');
      const currency=isNative(g)?'USD':o.leg==='binance'?(g?.pair?.exchange==='lighter'?'USDC':'USDT'):'USD';
      const notionalCurrency=escape(g?.leg_profit_currencies?.[o.leg]||currency);
      const zeroRate=g?.pair?.exchange==='lighter'&&g?.costs?.binance_taker_percent===0;
      const feeBase=o.imported?'历史费用见接管汇总':r.fee!=null&&Number.isFinite(Number(r.fee))?`${Number(r.fee).toFixed(4)} ${currency}${r.fee_verified?' · 已核验':''}`:zeroRate?'锁定费率 0% · 成交费用待核对':'成交费用待核对';
      const fee=feeBase+(r.fee_pending_reason&&costCheckLabels[r.fee_pending_reason]?' · '+costCheckLabels[r.fee_pending_reason]:r.fee_history_source==='account'?' · 账户成交复核':'');
      const stages=[];
      if(Number.isFinite(o.dispatch_ms)&&Number.isFinite(o.signal_time_ms)) stages.push(`采样→调用 ${Math.max(0,o.dispatch_ms-o.signal_time_ms)} ms`);
      const execution=g?.['execution_'+o.action];
      if(Number.isFinite(o.execution_to_dispatch_ms))stages.push(`本组执行→调用 ${n(o.execution_to_dispatch_ms)} ms`);
      else if(Number.isFinite(o.dispatch_ms)&&Number.isFinite(execution?.started_ms))stages.push(`本组开始→调用 ${Math.max(0,o.dispatch_ms-execution.started_ms)} ms（墙钟）`);
      if(o.action==='open'&&Number.isFinite(execution?.dispatch_gap_ms))stages.push(`${o.dispatch_mode==='serial'?'串行':'双腿'}发单间隔 ${n(execution.dispatch_gap_ms)} ms`);
      if(o.dispatch_mode==='parallel')stages.push('双腿并发派发');
      if(Number.isFinite(execution?.request_journal_ms))stages.push(`平仓请求落盘 ${n(execution.request_journal_ms)} ms`);
      if(Number.isFinite(execution?.close_prepare_ms))stages.push(`准备双腿 ${n(execution.close_prepare_ms)} ms`);
      if(Number.isFinite(o.dispatch_queue_ms))stages.push(`落盘后到发单 ${n(o.dispatch_queue_ms)} ms`);
      if(Number.isFinite(o.intent_journal_ms)) stages.push(`意图落盘 ${o.intent_journal_ms} ms`);
      if(Number.isFinite(r.request_ms)) stages.push(`适配器调用 ${r.request_ms} ms`);
      const initial=o.initial_result||r,t=initial.timings;
      if(Number.isFinite(t?.order_send_ms))stages.push(`MT5 order_send ${n(t.order_send_ms)} ms（调用至返回）`);
      for(const [key,label] of [['lighter_signer_queue_ms','Lighter 签名通道排队'],['lighter_sign_ms','Lighter 本机签名'],['lighter_send_tx_ms','Lighter SDK 发送至返回'],['lighter_sdk_send_ms','Lighter SDK 签名与发送'],['lighter_send_wait_ms','Lighter 发送回报等待'],['lighter_confirmation_wait_ms','Lighter 成交确认等待']]) {
        if(Number.isFinite(t?.[key]))stages.push(`${label} ${n(t[key])} ms`);
      }
      const sources={private_cache:'账户推送缓存',private_push:'账户实时推送',rest:'REST 查询',cancel_terminal:'撤单核对终态回执'};
      if(sources[r.confirmation_source])stages.push(`成交确认来源：${sources[r.confirmation_source]}`);
      if(o.source!=='external'&&Number.isFinite(r.reconcile_time_ms)) stages.push(`查询确认 ${Math.max(0,r.reconcile_time_ms-o.created_ms)} ms（非实际成交延迟）`);
      else if(!Number.isFinite(r.request_ms)&&Number.isFinite(r.fill_time_ms)) stages.push(`意图→本机回报 ${Math.max(0,r.fill_time_ms-o.created_ms)} ms`);
      const timing=o.source==='external'?'<br><span class="muted">平台成交时间 · 后台回补</span>':o.imported||!stages.length?'':`<br><span class="muted" title="本机测量，含适配器内部校验；不是交易所撮合时间">${stages.join('<br>')}</span>`;
      const signal=Number.isFinite(o.signal_spread)?n(canonical(g,o.signal_spread)):'—';
      const openingLegs=openingLegsByGroup.get(o.group)||new Set();
      const neverSent=['binance','mt5'].find(leg=>!openingLegs.has(leg));
      const actual=g?.flat_archive?'历史成交价差待查':Number.isFinite(o.actual_spread)?n(canonical(g,o.actual_spread)):
        g?.status==='closed'?(g.entry_skipped?'本组未开仓':openingLegs.size===1&&!g.imported?`保护性撤回完成，${legLabel(g,neverSent)} 未下单`:'双边成交价差未核验'):'等待双边成交';
      const delta=canonical(g,o.spread_slippage);
      const spreadDelta=Number.isFinite(delta)?`${delta>=0?'+':''}${n(delta)}`:'—';
      const executionDetails=[];
      if(Number.isFinite(o.dispatch_quote_age_ms))executionDetails.push(`发送时本腿参考报价年龄 ${n(o.dispatch_quote_age_ms)} ms。`);
      if(Number.isFinite(o.dispatch_quote_alignment_ms))executionDetails.push(`双边参考报价收到时间差 ${n(o.dispatch_quote_alignment_ms)} ms；不代表网络延迟。`);
      const request=initial.execution_request;
      if(Number.isFinite(request?.price))executionDetails.push(`发单前 MT5 报价 ${n(request.bid)} / ${n(request.ask)}，请求价格 ${n(request.price)}，偏差参数 ${n(request.deviation_points)} 点${Number.isFinite(request.trade_execution_mode)?'，执行模式码 '+request.trade_execution_mode:''}。`);
      if(Number.isFinite(o.adverse_slippage))executionDetails.push(`本腿相对调用前参考价的不利滑点 ${n(o.adverse_slippage)}，正数为更不利${Number.isFinite(o.slippage)?'；设定预算 '+n(o.slippage):''}。`);
      if(o.slippage_exceeded)executionDetails.push('本腿成交超出设定滑点；MT5 市价执行中的偏差参数不保证成交价格上限。');
      if(Number.isFinite(execution?.signal_spread))executionDetails.push(`本组原始触发价差 ${n(canonical(g,execution.signal_spread))}。`);
      if(Number.isFinite(o.quote_spread))executionDetails.push(`本腿调用前双边报价差 ${n(canonical(g,o.quote_spread))}。`);
      executionDetails.push('组价差偏移是双腿合计结果，同组两行重复展示，不能相加；串行第二腿的采样→调用按其重新取到的报价计时，不包含等待第一腿的时间。并发发出不保证同时成交。');
      const spreadDetail=recordHint(`组偏移 ${spreadDelta}`,executionDetails.join(' '),o.id+'-execution');
      const slipWarning=o.slippage_exceeded?'<br><span class="error">本腿超设定滑点</span>':'';
      const rec=o.reconcile||{},lookup=r.error_code==='ORDER_LOOKUP_EMPTY'?'尚未查到原订单，仍保留待确认':r.error_code==='LIGHTER_RATE_LIMIT'?'本机查询次数已达保护上限，等待重试':'';
      const recovery=!g?.flat_archive&&r.status!=='done'&&rec.background?'<br>'+recordHint('旧单后台核对',[
        `本组 #${o.group}，原订单创建于 ${dateTime(o.created_ms)}`,
        `本轮已查询 ${Number(rec.attempts||0)} 次，核对间隔约 ${Math.ceil(Number(rec.interval_ms||0)/1000)} 秒`,
        `下次核对时间 ${dateTime(rec.next_ms)}`,lookup,'确认完成前暂停新开仓，不重复发送原订单'
      ].filter(Boolean).join('；'),o.id+'-reconcile'):'';
      return `<tr><td>${dateTime(o.created_ms)}${timing}</td><td>#${escape(o.group)}</td><td>${escape(legLabel(g,o.leg))}<br>${escape(o.symbol)}</td><td>${o.action==='open'?'开仓':'平仓'} · ${direction}</td><td>${o.source==='external'?'外部成交':'申请'} ${n(o.requested)} ${isNative(g)?'手':'盎司'}<br>${r.status==='done'?'成交 '+quantity:'成交待确认（已确认 '+quantity+'）'}</td><td>${price?`${n(price)}<br>${(filled*price*(isNative(g)?g.leg_contracts[o.leg]:1)).toFixed(2)} ${notionalCurrency}`:'—'}</td><td>${signal}<br><span class="muted">${actual}</span><br>${spreadDetail}${slipWarning}</td><td>${fee}</td><td>${status}${r.error?'<br>'+escape(r.error):lookup?'<br>'+lookup:''}${recovery}<br><span class="muted">${escape(r.ticket||o.id)}</span></td></tr>`;
    }).join('');
    return recordTable(`<table class="records-table"><thead><tr><th>时间</th><th>交易组</th><th>平台 / 品种</th><th>动作</th><th>申请 / 成交数量</th><th>成交价 / 金额</th><th>监控价差<br>实际成交价差<br>偏移</th><th>成交手续费</th><th>状态 / 票据</th></tr></thead><tbody>${rows}</tbody></table>`,page);
  }
  function renderEntryEconomics() {
    const box=el('entry-economics'),report=last?.entry_economics;
    if(!box)return;
    box.hidden=!report;if(!report)return;
    const money=v=>Number.isFinite(v)?`${v.toFixed(Math.abs(v)>0&&Math.abs(v)<.01?4:2)} USD`:'待估算';
    const sources={verified:'账户已核验',manual:'手填',fallback:'备用估算',estimate:'纸面估算',history:'历史佣金参考'};
    const native=isNative(last),index=last?.plan?.leg_lots?nativeLabels(last):null;
    const a=index?.a||legLabel(last,'binance'),b=index?.b||legLabel(last,'mt5');
    const source=(leg,fee)=>native||leg==='mt5'?[...new Set(['open','close'].map(k=>sources[fee.basis?.[k]?.source]||'来源待核对'))].join('／'):sources[fee.basis?.state]||'来源待核对';
    const direction=r=>r.direction==='reverse'?`买 ${a}／卖 ${b}`:`卖 ${a}／买 ${b}`;
    const cell=(label,value,detail,title='')=>`<div class="economics-cell" tabindex="0" title="${escape(title||detail)}"><span>${escape(label)}</span><strong>${escape(value)}</strong><small>${escape(detail)}</small></div>`;
    const pending=last?.config_pending||connectionConfigNotice();
    text('entry-economics-basis',`${last?.connected?'当前实际连接':'上次连接，仅供参考'} · 每组 ${last?.plan?.leg_lots?'A '+n(report.lots)+' 手 / B '+n(last.plan.leg_lots.mt5):n(report.lots)} 手 · ${modeLabel(report.mode)}${!report.quote_fresh?' · 报价过期或未就绪，仅参考':''}${pending?' · 新设置待重新连接':''}`);
    el('entry-economics-rows').innerHTML=(report.rows||[]).map(row=>{
      const f=row.fees,convert=report.balanced?`价差有利变化 1 ≈ ${money(report.usd_per_spread)}`:'两腿点值不匹配，不能固定换算';
      const quantity=native?`${a} ${n(report.exposures.binance)}／${b} ${n(report.exposures.mt5)} USD/点`:`MT5 ${n(report.lots)} 手 ↔ ${n(report.exposures.binance)} XAU`;
      const feeLines=`${a} ${money(f.binance.round_trip)}（${source('binance',f.binance)}）；${b} ${money(f.mt5.round_trip)}（${source('mt5',f.mt5)}）`;
      const feeCell=`<div class="economics-cell" tabindex="0" title="${escape(feeLines+'。往返含两边各自开仓、平仓，共四次交易操作的手续费；未包含买卖点差。')}"><span>两平台往返手续费（预估）</span><small>${escape(a+' '+money(f.binance.round_trip)+' · '+source('binance',f.binance))}</small><small>${escape(b+' '+money(f.mt5.round_trip)+' · '+source('mt5',f.mt5))}</small><strong>${escape('合计 '+money(row.total_fees))}</strong></div>`;
      const target=Number.isFinite(row.target_contraction)?`目标有利变化 ${n(row.target_contraction)}`:'目标收益';
      const net=Number.isFinite(row.target_net)?`预计净 ${money(row.target_net)}`:'需按两腿点值分别估算';
      const profit=cell(target,net,`毛收益 ${money(row.target_gross)}；预计返佣 ${money(row.estimated_rebate)}`,`目标毛收益 − 两平台往返手续费 + 预计返佣 − 执行缓冲 ${money(row.buffer_usd)}；不含未来隔夜费、资金费及超出预留的实际滑点，不是保证收益。`);
      const even=cell('覆盖费用及缓冲需有利变化',Number.isFinite(row.break_even_contraction)?n(row.break_even_contraction)+' 价差点':'点值不匹配，无法统一换算',`执行缓冲 ${money(row.buffer_usd)}${Number.isFinite(row.required_contraction)&&row.min_net_profit>0?'；满足最低净收益需 '+n(row.required_contraction):''}`,'（往返手续费 − 预计返佣 + 执行缓冲）÷ 每 1 价差对应金额。买卖点差已在可成交入场与退出价差中体现，不再重复相加。');
      return `<div class="economics-row"><p class="economics-direction">${escape(direction(row))}</p><div class="economics-grid">${cell('每组金额换算',convert,quantity,'价差有利变化带来的毛收益，尚未扣手续费等成本；按当前汇率估算，入场价差本身不等于利润。')}${feeCell}${profit}${even}</div></div>`;
    }).join('');
    const details=(report.rows||[]).map(row=>{
      const fees=Object.entries(row.fees).map(([leg,f])=>{
        const label=leg==='binance'?a:b,rate=native||leg==='mt5'?`佣金参考 开 ${n(f.basis?.open?.rate_per_lot_side)}／平 ${n(f.basis?.close?.rate_per_lot_side)} USD/手`:`吃单费率 ${n(f.taker_percent)}%/单边`;
        return `${label}：开仓 ${money(f.open)} + 平仓 ${money(f.close)} = 往返 ${money(f.round_trip)}，${source(leg,f)}；${rate}；当前买卖点差损耗 ${money(f.spread_loss)}`;
      }).join('。');
      return `<p><strong>${escape(direction(row))}</strong>：${escape(fees+'。预计手续费返佣 '+money(row.estimated_rebate)+'（未到账）；当前即开即平预计损耗 '+money(row.immediate_round_trip_loss)+'，包含当前买卖点差及往返手续费、减预计返佣，尚未包含额外滑点及未来持仓费用。')}</p>`;
    }).join('');
    el('entry-economics-details').innerHTML=details+`<p>按当前连接配置及一档报价估算，更新于 ${escape(dateTime(report.checked_ms))}；实际入场仍须通过整笔盘口、报价时效及收益检查。买卖点差已包含在可成交价差变化中，不再重复扣算。执行缓冲是预留，非实际扣费。此处预览后续新组；已有持仓以记录页锁定规则与实际成交核验为准。</p>`;
  }
  function renderFeeReference() {
    const r=last?.auto_values?.exchange_fee_reference, native=isNative(last)||last?.pair?.type==='mt5_pool';
    const exchange=legLabel(last,'binance'), names={verified:'账户已核验',manual:'手动填写',fallback:'备用估算，未核验',estimate:'纸面估算'};
    const errors={TIMEOUT:'读取超时',UNITS_UNVERIFIED:'平台非零费率单位尚未核验',READ_FAILED:'账户费率读取失败'};
    let message=!last?.connected?'连接后显示当前采用的交易所费率':r?`${exchange} 单边吃单费率 ${Number(r.taker_percent).toFixed(4)}% · ${names[r.state]||'来源待核对'}`:'交易所费率来源未记录，请重新连接更新';
    if(last?.connected&&r?.state==='verified'&&r.taker_percent===0)message+=' · 当前账户零交易手续费';
    if(r?.state==='fallback')message+='；后台每 60 秒重试，请核对备用值';
    const detail=message+(r?.error_code&&r.error_code!=='NONE'?`。${errors[r.error_code]||'读取失败'}。`:'。')+
      (r?.checked_ms?`核验时间 ${dateTime(r.checked_ms)}。`:'')+(r?.attempted_ms?`最近尝试 ${dateTime(r.attempted_ms)}。`:'')+
      '百分数按单边名义金额计算，0.05 表示 0.05%；这是当前新组费用依据，不代表实际扣费。后台核验成功仅供后续新组；已有组费用继续按锁定规则计算，实际成交费用另行核验。';
    for(const id of ['exchange-fee-status','fee-reference-summary']) {
      const node=el(id);if(!node)continue;
      node.hidden=native;node.title=detail;
      text(id,native?'':message,r?.state==='fallback');
    }
  }
  function entryDecisionText(row) {
    const s=row.sample||{},l=s.liquidity||{},fmt=precise;
    if(row.code==='LIQUIDITY_SPREAD')return `触线 ${fmt(s.executable_spread)} → 整笔成交均价差 ${fmt(canonical(row,l.executable_spread))}，${reverse(row)?'高于':'低于'}阈值 ${fmt(canonical(row,l.threshold))}`;
    if(row.code==='LIQUIDITY_PROFIT')return `目标毛收益 ${fmt(l.expected_gross)} − 开平费用 ${fmt(l.estimated_round_trip_fees)} + 预计返佣 ${fmt(l.estimated_rebate)} − 缓冲 ${fmt(l.buffer_usd)} = 预计净收益 ${fmt(l.expected_net)} USD，低于要求 ${fmt(l.required_net)}`;
    if(row.code==='LIQUIDITY_DEPTH')return `保护价内盘口不足或占用超限：申请 ${fmt(l.requested)}，开仓可用 ${fmt(l.available)}${Number.isFinite(l.exit_available)?'，反侧可用 '+fmt(l.exit_available):''}，最多占用 ${fmt(l.max_usage_percent)}%`;
    if(row.code==='QUOTE_INVALID')return `报价无效或过期，${legLabel(last,'binance')} 年龄 ${fmt(s.a_age_ms)} ms／${legLabel(last,'mt5')} 年龄 ${fmt(s.b_age_ms)} ms`;
    if(row.code==='WAIT_THRESHOLD')return `入场价差 ${fmt(s.executable_spread)}，等待${row.direction==='reverse'?'不高于':'不低于'} ${fmt(s.threshold)}`;
    return row.label||row.code;
  }
  function renderEntryEvaluation() {
    const node=el('entry-evaluation-status');if(!node)return;
    const report=last?.entry_evaluation||{},current=report.current||[],touches=report.recent_touches||[];
    const direction=row=>row.direction==='reverse'?nativeLabels(last).buy:nativeLabels(last).sell;
    const line=row=>`${direction(row)} · ${date(row.sample?.evaluated_ms)}：${entryDecisionText(row)}`;
    const lines=current.filter(row=>row.sample?.direction_enabled!==false).map(row=>'最近开仓检查 '+line(row));
    for(const row of touches)if(Date.now()-row.sample?.evaluated_ms<300000&&
      !current.some(r=>r.direction===row.direction&&r.sample?.evaluated_ms===row.sample?.evaluated_ms&&r.code===row.code))lines.push('最近触线未开仓 '+line(row));
    text('entry-evaluation-status',last?.connected?(lines.join('；')||'等待策略评估；图上入场触线后仍需整笔均价、盘口与费用检查'):'连接后显示开仓检查及最近触线未开仓原因');
    node.title=lines.join('\n')+'\n来自策略实际评估；时间为本机检查时间，不代表当前盘口。图上价格为一档价差，整笔成交均价差还取决于下单数量及多档深度。费用均为预估，实际扣费另行核验。';
  }
  function freshPreview(q){
    const preview=last?.manual_entry_preview,now=Date.now(),age=last?.strategy_runtime?.max_quote_age_ms??3000;
    return preview?.quote_valid&&preview.key===q?.key&&now-preview.checked_ms<=age&&
      (preview.valid_until_ms==null||now<=preview.valid_until_ms);
  }
  // SSE samples depth at most every 100 ms. Display a complete, dated estimate
  // between samples, never a mix of the new quote and older book calculations.
  function recentBookPreview(q){
    const p=last?.manual_entry_preview;
    if(!freshPreview(q)||!last.capabilities?.reconciled||last.state?.recovery)return null;
    const lag=q.time_ms-p.quote_time_ms;
    return lag>=0&&lag<=500?p:null;
  }
  function renderChecks(q){
    if(!el('entry-check-list'))return;
    const s=last?.strategy_runtime||{},state=last?.state||{},now=Date.now(),labels=nativeLabels(q||last);
    const checks=[],add=(label,ok)=>checks.push({label,ok});
    text('dispatch-label',last?.connected?(s.entry_dispatch==='parallel'?'并发开仓':'串行开仓'):'');
    const valid=last?.connected&&!currentQuoteWait()&&freshPair(q);
    if(!valid)add(last?.connected?'等待新鲜、同步的双边报价':'等待连接',false);
    if(last?.connected){
      const times=['binance','mt5'].map(k=>q?.[k]?.observed_ms??q?.[k]?.time_ms);
      const age=s.max_quote_age_ms??3000,skew=s.max_clock_skew_ms??2000;
      if(times.every(Number.isFinite)){
        times.forEach((at,i)=>add(`${i?labels.b:labels.a} · ${Math.max(0,now-at)} ms / ${age} ms`,now-at<=age&&now-at>=-1000));
        add(`两侧时间差 ${Math.abs(times[0]-times[1])} / ${skew} ms`,Math.abs(times[0]-times[1])<=skew);
        if(s.entry_dispatch==='parallel')add('并发发单前需两侧报价均不超过 250 ms',now-Math.min(...times)<=Math.min(age,250));
      }
      const active=(state.groups||[]).filter(g=>g.status!=='closed'),pending=blockingOrders(state).length;
      add(last.capabilities?.reconciled&&!state.recovery?'持仓已对账':'等待持仓核对',last.capabilities?.reconciled&&!state.recovery);
      if(pending)add(`${pending} 笔订单待核对`,false);
      if(Number.isFinite(s.max_groups)&&!last.pool)add(`持仓 ${active.length} / ${s.max_groups} 组`,active.length<s.max_groups);
      const margin=last.auto_values?.mt5_margin_check;
      if(margin)add('上次 MT5 保证金检查 · '+(margin.ready?'通过':margin.message||'待核实'),margin.ready);
      if(last.entry_preflight)add('开仓预检 · '+(last.entry_preflight.ready?'通过':last.entry_preflight.message||'等待核验'),last.entry_preflight.ready);
      const automatic=(last.control_mode||s.control_mode||'auto')==='auto';
      if(automatic&&!state.enabled)add('自动开仓暂停中',false);
      const cooldown=Math.ceil((state.last_open_ms+s.cooldown_seconds*1000-now)/1000);
      if(automatic&&cooldown>0)add(`开仓冷却剩余 ${cooldown} 秒`,false);
      if(s.rollover_status?.blocked)add(s.rollover_status.message||'时段保护',false);
      const held=active.find(g=>g.key===q?.key),options=[];
      const lighter=last.pair?.exchange==='lighter'||q?.pair?.exchange==='lighter';
      const preview=lighter&&valid?recentBookPreview(q):null;
      for(const d of ['forward','reverse']){
        if(!['auto',d].includes(s.direction_mode||'forward')||held&&(held.direction||'forward')!==d)continue;
        const rev=d==='reverse',v=rev?q?.exit:q?.entry,b=rev?q?.entry_lower_threshold??s.entry_lower_usd:q?.entry_threshold??s.entry_spread_usd;
        const name=rev?labels.buy:labels.sell;
        if(lighter){
          const row=preview?.rows?.find(r=>r.direction===d);
          if(row?.depth&&Number.isFinite(row.allowed_qty))
            add(`${name} · 保护价内可用 ${precise(row.allowed_qty)} / 需要 ${precise(row.required_qty)} · 最近试算${row.state==='ready'?'通过':'未通过'}`,row.state==='ready'?true:null);
          else add(`${name} · ${valid?'等待盘口试算':'等待新鲜同步报价'}`,null);
        }
        if(!valid||![v,b].every(Number.isFinite))continue;
        const distance=entryDistance(s,d,v,b),confirmed=s.entry_confirmation?.[d];
        const sign=s[`entry_${d}_confirmation_mode`]==='equal'?'≈':rev?'≤':'≥';
        options.push({distance,label:`${name} · ${precise(v)} ${sign} ${precise(b)} · ${distance?'还差 '+precise(distance):'已到价'}${confirmed?` · 连续 ${confirmed.count}/${confirmed.required}`:''}`});
      }
      if(automatic&&options.length){
        options.sort((a,b)=>a.distance-b.distance);
        options.forEach((x,i)=>add(x.label,!x.distance?true:i===0?false:null));
      }
    }
    text('entry-check-summary',checks.find(x=>x.ok===false)?.label||'查看实时条件 · 提交前再次核验');
    if(!el('entry-checks').open)return;
    const list=el('entry-check-list'),style=x=>x.ok?'check-ok':x.ok===false?'check-wait':'';
    if(list.children?.length!==checks.length){
      list.innerHTML=checks.map(x=>`<div class="${style(x)}">${escape(x.label)}</div>`).join('');
    }else checks.forEach((x,i)=>{
      const node=list.children[i];
      if(node.className!==style(x))node.className=style(x);
      if(node.textContent!==x.label)node.textContent=x.label;
    });
  }
  let pnlHistory=null,pnlChart=null,position=null,trendScope='',lastTrendAt=0,profitPoints=[],profitScope='';
  const money=x=>Math.abs(x)>0&&Math.abs(x)<.005?`${x>0?'+':''}${precise(x)} USD`:usd(x);
  function drawTrend(points,scope,now){
    const panel=el('position-trend');
    if(!panel.open||panel.hidden||document.hidden||el('view-trading')?.hidden)return;
    if(scope===trendScope&&now-lastTrendAt<500)return;
    lastTrendAt=now;trendScope=scope;
    if(!pnlChart)pnlChart=echarts.init(el('position-trend-chart'));
    const first=points[0]?.[0]??now;
    const range=Math.max(15000,now-first);
    pnlChart.setOption({animation:false,grid:{left:12,right:22,top:15,bottom:8,containLabel:true},
      xAxis:{type:'time',min:now-range,max:now,splitNumber:5,axisLabel:{hideOverlap:true,formatter:date}},
      yAxis:{type:'value',splitNumber:3,axisLabel:{formatter:n,hideOverlap:true},
        min:v=>Math.min(-.01,v.min-.01),max:v=>Math.max(.01,v.max+.01)},
      tooltip:{trigger:'axis',confine:true,transitionDuration:0,formatter:items=>{
        const [at,v]=items[0]?.value||[];return `${date(at)} · ${Number.isFinite(v)?money(v):'暂无估值'}`;
      }},series:[{id:'pnl',type:'line',showSymbol:points.length<2,symbolSize:6,connectNulls:false,
        data:points.slice(),lineStyle:{color:'#156786',width:2},itemStyle:{color:'#156786'},
        markLine:{symbol:'none',silent:true,data:[{yAxis:0}],label:{formatter:'保本',position:'insideStartTop'},lineStyle:{color:'#637689',type:'dashed'}}}]});
  }
  function renderClosePreview(){
    const box=el('manual-close-preview');if(!box||!last)return;
    const id=el('manual-close-group').value,q=currentQuote(),orders=last.state?.orders||[],now=Date.now();
    const key=q?.key||last.quote_wait?.key||last.manual_entry_preview?.key;
    const active=(last.state?.groups||[]).filter(g=>key&&g.key===key&&g.status!=='closed');
    const visible=g=>!id||id==='all'||g.id===id;
    const peers=active.filter(visible),card=el('position-card'),trend=el('position-trend');
    card.hidden=box.hidden=!peers.length;
    trend.hidden=!peers.length||el('chart-focus').value==='profit';
    position=null;
    if(!peers.length){profitPoints=[];profitScope='';pnlHistory=null;trendScope='';return;}
    pnlHistory??=new window.GoldPairQuotes.PositionHistory();
    const valid=last.connected&&last.quote?.key===key&&freshPair(q)&&!currentQuoteWait()&&
      Number.isFinite(q.entry)&&Number.isFinite(q.exit);
    const marked=valid?window.GoldPairQuotes.markGroups(active,last.quote,q):active;
    const rows=marked.map(g=>({id:g.id,key,net:valid&&!valuationPending(g,orders)?g.valuation?.net:null}));
    const points=pnlHistory.update(rows,rows.filter(visible),now);
    const scope=id&&id!=='all'?`#${id}`:`当前组合 · ${peers.length} 组`;
    text('position-scope',`预计净盈亏 · ${scope}`);text('position-trend-scope',scope);
    profitPoints=points;profitScope=scope;
    if(el('chart-focus').value!=='profit')drawTrend(points,JSON.stringify([key,peers.map(g=>g.id)]),now);
    const pending=rows.some(r=>visible(r)&&!Number.isFinite(r.net));
    const selected=marked.filter(visible);
    if(pending){
      const state=!last.connected?'等待连接':!valid?'等待新鲜同步报价':peers.some(g=>g.status==='opening')?'开仓成交待确认':'持仓或成交待核对';
      text('position-net','—');card.dataset.sign='';text('position-side',state);
      text('position-levels','');text('position-note','');box.textContent=state+'，暂无平仓试算';return;
    }
    position=window.GoldPairQuotes.positionSummary(selected,marked.filter(g=>g.status==='open'),q);
    const {total:net,field,price,even,entry,target,distance}=position;
    const labels=nativeLabels(last),level=x=>Math.abs(x)<.001?precise(x):n(x);
    card.dataset.sign=net>0?'gain':net<0?'loss':'';
    text('position-net',money(net));
    text('position-side',field?`持仓：${field==='exit'?labels.sell:labels.buy} · ${spreadOutlook(field==='exit')}\n平仓看${field==='exit'? '上沿':'下沿'} · ${field==='exit'?labels.buy:labels.sell}`:'方向不同，请选择单组');
    const levels=[];
    if(field)levels.push(`当前平仓价差 ${level(price)}`);
    if(Number.isFinite(entry))levels.push(`${selected.length>1?'加权':''}开仓价差 ${level(entry)}`);
    const move=field==='exit'?'再降':'再升';
    if(Number.isFinite(even))levels.push(`保本约 ${level(even)} · ${net<0?move+' '+level(Math.abs(price-even)):'已达保本'}`);
    else if(field)levels.push('敞口不等或数据不足，暂无保本价差');
    const basket=selected.some(g=>!g.imported&&g.parameters?.exit_mode==='basket');
    if(Number.isFinite(target))levels.push(`${basket?'篮子':''}止盈价差 ${field==='exit'?'≤':'≥'} ${level(target)} · ${distance?move+' '+level(distance):'已到价'}`);
    else if(selected.length>1)levels.push('各组目标不同，请选择单组');
    text('position-levels',levels.join('\n'));
    const paused=last.control_mode==='manual'||selected.some(g=>g.imported&&!g.management_enabled);
    const funding=selected.some(g=>!isNative(g)&&g.mode==='live'&&!g.valuation.costs_verified&&g.funding_status?.state!=='verified');
    text('position-note',(funding?'资金费待核对。':'')+(paused?'自动止盈未启用。':'到价后仍须通过退出检查。'));
    card.title='按当前报价、汇率、已知资金费和隔夜费估算，含预计平仓费和预计返佣。保本线按当前成本折算，不含额外滑点或多档吃单损耗。';
    const book=peers[0].close_liquidity_preview;
    let detail='';
    if(peers.length>1&&book)detail='\n选择单组可查看独立盘口余量，整批需重新核验';
    else if(book){
      const group=peers[0],s=group.parameters||{},age=Date.now()-book.book_received_ms;
      const aligned=Math.abs(book.book_received_ms-(q.mt5.observed_ms??q.mt5.time_ms))<=(s.max_clock_skew_ms??2000);
      const matches=book.top_price===(reverse(group)?q.binance.bid:q.binance.ask);
      detail=Number.isFinite(book.allowed)&&aligned&&matches&&age>=0&&age<=(s.max_quote_age_ms??3000)?
        `\n保护价内可用 ${precise(book.allowed)} / 需平 ${precise(book.requested)} · ${book.ready?'深度足够':'深度不足'}`+
        (book.ready&&Number.isFinite(book.impact_usd)?` · 预计吃单损耗 ${precise(book.impact_usd)} USD`:''):'\n盘口余量待更新';
    }
    box.textContent=`${peers.length} 组 · 预计净盈亏 ${money(net)}${detail}`;
  }
  function renderSpeed(){
    if(!el('speed-panel')||!window.GoldPairQuotes?.executionStats)return;
    const phases=last?.latency?.phases||{},pickup=phases.quote_pickup_ms;
    text('speed-summary',pickup?`本次连接 · 行情发布到策略读取 P95 ${n(pickup.p95_ms)} ms`:'等待本次连接的速度样本');
    if(!el('speed-panel').open)return;
    const stats=window.GoldPairQuotes.executionStats(last?.state,last?.quote?.key,last?.capabilities?.mode,Number(el('speed-count').value)||10,el('speed-dispatch').value||'all');
    const rate=(v,total)=>total?`${v}/${total}（${n(100*v/total)}%）`:'—';
    text('speed-quality',`${modeLabel(last?.capabilities?.mode)} · ${stats.count} 组 · 部分成交订单 ${rate(stats.partial,stats.terminal)} · 仅一侧有开仓成交 ${rate(stats.oneSided,stats.settled)} · 平均不利价差偏移 ${precise(stats.adverse)} 价差点（有利偏移按 0 计）`);
    const names=nativeLabels(last),rows=[],row=(name,v)=>rows.push(`<tr><td>${escape(name)}</td><td>${v?.samples??'—'}</td>${[v?.avg,v?.p95,v?.max].map(x=>`<td>${Number.isFinite(x)?n(x):'—'}</td>`).join('')}</tr>`);
    for(const [k,label] of Object.entries({quote_wait_ms:'最新一侧收到至策略读取',quote_pickup_ms:'行情发布至策略读取',decision_ms:'策略判断',strategy_lock_wait_ms:'策略等锁',confirmation_lag_ms:'成交核对到期后等待',confirmation_query_ms:'成交核对查询'})){
      const v=phases[k];row(`本次连接 · ${label}`,v&&{samples:v.samples,avg:v.mean_ms,p95:v.p95_ms,max:v.max_ms});
    }
    for(const [k,label] of Object.entries({entry_preflight_ms:'开仓预检',entry_depth_ms:'开仓盘口与成本',entry_prepare_ms:'交易组准备',journal:'订单意图保存',open_signal:'触发报价发布至首次开仓发单',open_dispatch:'开仓执行至首次发单',binance_open:`${names.a} 开仓请求`,mt5_open:`${names.b} 开仓请求`,open_gap:'开仓双腿发单间隔',open:'双边开仓确认',close_signal:'触发报价发布至首次平仓发单',close_dispatch:'平仓执行至首次发单',binance_close:`${names.a} 平仓请求`,mt5_close:`${names.b} 平仓请求`,close_gap:'最近批次平仓发单间隔',close:'双边平仓确认',confirm:'Lighter 成交核对等待'})){
      if(k!=='confirm'||last?.pair?.exchange==='lighter')row(label,stats.values[k]);
    }
    el('speed-rows').innerHTML=rows.join('');
  }
  el('speed-count').onchange=el('speed-dispatch').onchange=el('speed-panel').ontoggle=renderSpeed;
  el('entry-checks').ontoggle=()=>renderChecks(currentQuote());
  el('manual-close-group').onchange=()=>{renderClosePreview();paintSoon();};
  el('chart-position-levels').onchange=()=>drawChart(chartSamples);
  el('position-trend').ontoggle=()=>{lastTrendAt=0;renderClosePreview();if(el('position-trend').open)pnlChart?.resize();};
  function showIndex(q){
    const box=el('index-watch');if(!box)return;
    const x=q?.index_stats,r=last?.strategy_runtime?.index_status||{};
    box.hidden=!x;
    if(!x)return;
    const labels=nativeLabels(q),fmt=v=>Number.isFinite(v)?n(v):'待计算';
    text('index-formula',labels.a+' − '+x.factor+' × '+labels.b+'  中间价差 '+fmt(x.mid));
    text('index-day',x.day+' '+(x.zone==='America/New_York'?'纽约':'北京')+' · 本次连接内 '+x.count+' 次有效报价 · '+(!last?.connected?'已断开，仅供参考':currentQuoteWait()?'报价待更新':x.session?'开仓时段内':'时段外'));
    text('index-range','最低 '+fmt(x.low)+'　最高 '+fmt(x.high)+'　均值 '+fmt(x.mean)+'　振幅 '+fmt(x.width)+'　盘口磨损 '+fmt(x.friction)+' 点　'+x.band+(Number.isFinite(x.position)?' '+n(x.position)+'%':''));
    el('index-meter').hidden=!Number.isFinite(x.position);el('index-meter').value=x.position??0;
    text('index-motion',[5,15,60].map(m=>m+' 分钟　'+(Number.isFinite(x['strength_'+m])?'相对涨幅 '+x['strength_'+m].toFixed(3)+' 个百分点 / 价差变化 '+fmt(x['momentum_'+m])+' 点':'等待有效样本')).join('　 ·　 '));
    text('index-protection','当日合计 '+fmt(r.total)+' USD　持仓净收益 '+fmt(r.floating)+' USD'+(Number.isFinite(r.peak)?'　峰值 '+n(r.peak)+' USD':'')+(Number.isFinite(r.floor)?'　回撤保护线 '+n(r.floor)+' USD':'')+(r.stopped?'　当日亏损已达上限，暂停新开仓':''));
  }
  function showQuote(q) {
    showIndex(q);
    renderChecks(q);
    renderFeeReference();renderEntryEvaluation();
    const waiting=currentQuoteWait();
    if(waiting){text('live-distance','—');text('live-opportunity',quoteWaitText(waiting,true)+'，禁止开仓');}
    const progress=last?.strategy_runtime?.entry_confirmation||{},labels=nativeLabels(q||last);
    const details=Object.entries(progress).filter(([d])=>(last?.strategy_runtime?.direction_mode||'forward')!==(d==='forward'?'reverse':'forward')).map(([d,r])=>`${d==='forward'?labels.sell:labels.buy}：${r.mode==='equal'?'等于（'+r.decimals+'位）':'达到或优于'} · 连续确认 ${r.count}/${r.required}${r.ready?'，确认通过':''}`);
    text('entry-confirmation-progress',last?.connected?details.join('；'):'连接后显示连续新报价确认进度');
    if(q) {
      const same=isNative(q)||isNative(last),labels=nativeLabels(q),a=same?labels.a:legLabel(q||last,'binance'),b=same?labels.b:'MT5';
      el('quote-summary').textContent=`${a} Bid/Ask ${n(q.binance.bid)} / ${n(q.binance.ask)} · ${b} Bid/Ask ${n(q.mt5.bid)} / ${n(q.mt5.ask)} · ${labels.sell} ${precise(q.entry)} · ${labels.buy} ${precise(q.exit)} ${same?'价差点':'USD/盎司'}`;
      el('bid').value=q.binance.bid;el('binance-ask').value=q.binance.ask;
      el('mt5-bid').value=q.mt5.bid;el('mt5-ask').value=q.mt5.ask;
      const s=last?.strategy_runtime||{};
      const near=(v,b)=>Number.isFinite(b)&&Math.abs(v-b)<.01?precise(v):n(v);
      text('live-entry',near(q.entry,q.entry_threshold??s.entry_spread_usd));text('live-exit',near(q.exit,q.entry_lower_threshold??s.entry_lower_usd));
      const threshold=last?.strategy_runtime?.entry_spread_usd;
      const valid=!waiting&&freshPair(q);
      const unavailable=waiting?quoteWaitText(waiting,true)+'，禁止开仓':'报价过期或不同步，禁止开仓';
      if(same||['auto','reverse'].includes(last?.strategy_runtime?.direction_mode)) {
        const settings=last?.strategy_runtime||{},mode=settings.direction_mode||'forward';
        const held=(last?.state?.groups||[]).find(g=>g.status!=='closed'&&(!last?.pool||g.key===q.key));
        const locked=held&&(held.direction||'forward');
        const options=[];
        const upper=Number.isFinite(Number(q.entry_threshold))?Number(q.entry_threshold):threshold;
        const lower=Number.isFinite(Number(q.entry_lower_threshold))?Number(q.entry_lower_threshold):settings.entry_lower_usd;
        if(mode!=='reverse'&&(!locked||locked==='forward')&&Number.isFinite(upper))options.push({name:labels.sell,exact:settings.entry_forward_confirmation_mode==='equal',distance:entryDistance(settings,'forward',q.entry,upper)});
        if(mode!=='forward'&&(!locked||locked==='reverse')&&Number.isFinite(lower))options.push({name:labels.buy,exact:settings.entry_reverse_confirmation_mode==='equal',distance:entryDistance(settings,'reverse',q.exit,lower)});
        options.sort((a,b)=>a.distance-b.distance);
        const nearest=options[0];
        text('live-distance',!waiting&&nearest?precise(nearest.distance)+' USD · '+nearest.name:'—');
        text('live-opportunity',!valid?unavailable:!last?.connected?'连接后显示有效阈值':ambiguousEntry(q,!!held)?'两种买卖组合同时到价，等待报价区分':!nearest?'当前方向与持仓不符，需完成平仓并重新连接':nearest.distance===0?nearest.name+'达到阈值，仍须通过执行保护':'等待'+nearest.name+(nearest.exact?'价差按指定精度等于设定值':'价差达到阈值'));
        return;
      }
      text('live-distance',!waiting&&Number.isFinite(threshold)?precise(entryDistance(last?.strategy_runtime||{},'forward',q.entry,threshold))+' USD':'—');
      text('live-opportunity',!valid?unavailable:!Number.isFinite(threshold)?'连接后显示有效阈值':entryMatched(last?.strategy_runtime||{},'forward',q.entry,threshold)?'达到基础阈值，仍须通过执行保护':(last?.strategy_runtime?.entry_forward_confirmation_mode==='equal'?'等待价差按指定精度等于设定值':'等待价差达到基础阈值'));
    }
  }
  function updateEntryLabel() {
    const effective=el('entry-effective'), value=effective.dataset.value;
    const pending=el('entry').value.trim();
    effective.textContent=value!==undefined&&value!==''
      ? `当前生效：${n(Number(value))}`+(pending!==''&&Number(pending)===Number(value)?'（已有交易组不变）':` · 待应用：${pending||'未填写'}`)
      : '当前生效：未连接';
  }
  const modeLabel=mode=>mode==='live'?'实盘':'纸面';
  function connectionConfigNotice() {
    if(!last?.connected)return '';
    const actual=last.capabilities?.mode||'paper',requested=el('exec-mode').value;
    const lots=Number(el('lots').value),effective=last.plan?.lots;
    const modeChanged=['paper','live'].includes(requested)&&requested!==actual;
    const lotsChanged=Number.isFinite(lots)&&lots>0&&Number.isFinite(effective)&&lots!==effective;
    if(!modeChanged&&!lotsChanged)return '';
    return `待生效设置：${modeLabel(requested)} · 每组 MT5 ${n(lots)} 手；当前实际连接仍为${modeLabel(actual)}${Number.isFinite(effective)?` · 每组 MT5 ${n(effective)} 手`:''}。点击“保存并重新连接”，成功后才切换。`;
  }
  function renderRuntimePlan() {
    const p=last?.plan;
    if(!p){text('runtime-plan','引擎尚未连接；上方为当前输入预览。');return;}
    const description=isNative(last)?`品种 A ${last.pair.short_symbol} ${n(p.lots)} 手 / 品种 B ${last.pair.long_symbol} ${n(p.leg_lots?.mt5??p.lots)} 手；对应合约数量 ${n(p.lots*p.leg_contracts.binance)} / ${n((p.leg_lots?.mt5??p.lots)*p.leg_contracts.mt5)}`:`MT5 ${n(p.lots)} 手 ↔ 币安 ${n(p.qty)} XAU`;
    const notice=connectionConfigNotice();
    text('runtime-plan',`${last.connected?'当前实际连接':'上次连接（已断开）'}：${description}（${modeLabel(last.capabilities?.mode)}）${notice?'\n'+notice:''}`,Boolean(notice));
  }
  let tradeModeDraft=null,manualEntryRequest=null;
  const controlModes={auto:'全自动',manual_entry:'手动开仓＋自动平仓',manual:'全手动'};
  let pendingControls=false;
  // The chart plots a signed spread. Moving down widens a negative gap.
  function spreadOutlook(forward) {
    return forward?'↓ 价差下降有利':'↑ 价差上升有利';
  }
  function zeroOutlook(forward,price) {
    if(!Number.isFinite(price))return '';
    if(price===0)return '从 0 出发';
    const nearer=forward=== (price>0);
    return (price>0?'正价差':'负价差')+(nearer?'靠近 0':'远离 0');
  }
  function renderManualControls(pending=false) {
    if(!el('trade-control-mode'))return;
    const state=last?.state||{},mode=last?.control_mode||last?.strategy_runtime?.control_mode||el('control-mode')?.value||'auto';
    const executing=(state.groups||[]).some(g=>['opening','closing','unwinding'].includes(g.status));
    const connected=last?.connected,reconciled=last?.capabilities?.reconciled===true,q=currentQuote(),p=last?.plan;
    const labels=nativeLabels(last),directionMode=last?.strategy_runtime?.direction_mode||'forward';
    if(el('trade-control-mode').value!==(tradeModeDraft??mode))el('trade-control-mode').value=tradeModeDraft??mode;
    el('trade-control-mode').disabled=busy||executing;
    const changed=tradeModeDraft!==null&&tradeModeDraft!==mode;
    el('trade-mode-apply').textContent=changed?'未应用 · 应用模式':'模式已应用';
    el('trade-mode-apply').disabled=busy||executing||!changed;
    text('trade-mode-status',`当前生效：${controlModes[mode]||mode}。`+(mode==='manual'?
      '策略止盈、止损和超时退出已关闭，已有仓位由你手动平仓。':mode==='manual_entry'?
      '点击按钮开仓，已有仓位继续按止盈、止损与超时规则自动退出。':'点击“启动自动开仓”后按策略入场，已有仓位按退出规则管理。')+(changed?' 所选模式尚未应用。':''));
    text('manual-trade-plan',p?`${last?.pool?'图表固定终端对 · ':''}${labels.a} × ${labels.b} · ${modeLabel(last?.capabilities?.mode)}\n`+
      (p.leg_lots?'A '+n(p.leg_lots.binance)+' 手 / B '+n(p.leg_lots.mt5)+' 手':isNative(last)?`两腿各 ${n(p.lots)} 手`:`${legLabel(last,'binance')} ${n(p.qty)} ${last?.symbol||last?.pair?.short_symbol||'XAU'} / MT5 ${n(p.lots)} 手`):'连接后显示当前组合、平台与每腿数量。');
    const fresh=q&&!currentQuoteWait()&&freshPair(q);
    window.GoldPairStudy?.render(last,fresh?q:null,fresh?recentBookPreview(q):null,labels,escape);
    const blocked=(state.groups||[]).some(g=>g.status!=='closed'&&g.status!=='open')||blockingOrders(state).length>0;
    const reason=!connected?'请先连接双边行情':!reconciled||state.recovery?'请先完成持仓对账':pending?'配置尚未连接生效':mode==='auto'?'请先切换到手动开仓模式':state.enabled?'请先暂停自动开仓':blocked?'订单正在执行或等待核对':!fresh?'等待有效双边新报价':busy?'正在处理操作':null;
    const peers=(state.groups||[]).filter(g=>g.status!=='closed'&&g.key===q?.key);
    for(const d of ['forward','reverse']) {
      const button=el('manual-open-'+d),allowed=directionMode==='auto'||directionMode===d;
      const forward=d==='forward',side=forward?labels.sell:labels.buy;
      const held=peers.some(g=>(g.direction||'forward')!==d);
      const confirmMode=last?.study?.rule?.mode==='confirm';
      const studyWait=confirmMode&&(!last.study.ready||!last.study[d]?.matched||last.study.minute!==Math.floor(Date.now()/60000));
      button.disabled=manualEntryRequest?Boolean(busy||manualEntryRequest.direction!==d):Boolean(reason||!allowed||held||studyWait);
      const hint=el('manual-hint-'+d);
      if(manualEntryRequest) {
        const retry=manualEntryRequest.direction===d;
        button.textContent=retry?'核对上次手动开仓结果':side;
        hint.textContent=retry?'仅查询上次开仓结果，不会重复下单。':'请先核对上次手动开仓结果。';
        continue;
      }
      const price=fresh&&connected?q[forward?'entry':'exit']:null;
      const zero=zeroOutlook(forward,price),direction=spreadOutlook(forward);
      const adding=!held&&peers.some(g=>g.status==='open');
      const caption=(adding?'加仓 · ':'')+side+'\n'+(held?'已有相反持仓，禁止反向开仓':direction+(zero?' · '+zero:''));
      if(button.textContent!==caption)button.textContent=caption;
      const basis=Number.isFinite(price)?'当前开仓报价 '+precise(price)+'（'+zero+'）。':'等待有效开仓报价。';
      const status=reason||(!allowed?'此买卖组合未启用，请修改买卖模式并重新连接':held?'本组合持有相反方向仓位，请先平仓':studyWait?'等待指标就绪并满足入场条件':confirmMode?'点击后需确认，后台将再次核验指标条件。':'按当前报价开一组，不等待自动阈值与连续报价确认。');
      const description=`${direction}\n${basis}\n平仓看${forward?'上沿':'下沿'}「${forward?labels.buy:labels.sell}」的可成交价差，净收益还要扣除费用。\n${held?'要退出持仓，请使用下方平仓按钮。':status}`;
      if(hint.textContent!==description)hint.textContent=description;
    }
    const preview=last?.manual_entry_preview,previewNode=el('manual-entry-preview');
    if(previewNode) {
      const current=fresh&&freshPreview(q);
      const number=value=>Number.isFinite(value)?(value!==0&&Math.abs(value)<.001?precise(value):value.toFixed(3)):'—';
      const spreadUnit=isNative(last)?'价差点':'USD/盎司',quantityUnit=last?.pair?.short_symbol||last?.symbol||'';
      previewNode.innerHTML=current?(preview.rows||[]).filter(row=>directionMode==='auto'||row.direction===directionMode).map(row=>{
        const depth=row.depth,labelsForRow=row.direction==='reverse'?labels.buy:labels.sell;
        const depthReason={LIQUIDITY_UNAVAILABLE:'等待新鲜且时间对齐的盘口',LIQUIDITY_DEPTH:'深度不足或反侧预留不足',LIQUIDITY_SPREAD:'吃单均价差不足',LIQUIDITY_PROFIT:'扣除成本与缓冲后收益空间不足'};
        const capacity=depth?`保护价内可用 ${number(row.allowed_qty)} / 本组需要 ${number(row.required_qty)} ${quantityUnit}；`+
          (row.state==='ready'?`预计吃 ${depth.levels} 档`:depthReason[depth.code]||'暂未通过盘口检查'):'未提供整笔盘口估算，成交均价待实际回执确认';
        const detail=`试算时间 ${date(preview.checked_ms)} · 两腿报价 ${number(row.exchange_price)} / ${number(row.mt5_price)}，两腿按保护价估算 ${number(row.worst_spread)} ${spreadUnit}。价差按 ${labels.a} − ${last?.plan?.index_factor?last.plan.index_factor+' × ':''}${labels.b}，MT5 按当前报价估算，不保证成交。`;
        const impact=depth?`<span>盘口占用 ${number(depth.usage_percent)}% · 吃单损耗 ${number(depth.impact_usd)} USD</span>`:'';
        const cost=Number.isFinite(depth?.estimated_round_trip_fees)?`<span>往返费用 ${number(depth.estimated_round_trip_fees)} · 预计返佣 ${number(depth.estimated_rebate)} · 目标净收益 ${number(depth.expected_net)} USD</span>`:'';
        return `<div class="manual-preview-row" tabindex="0" title="${escape(detail)}"><strong>${escape(labelsForRow)} · ${date(preview.checked_ms)} 试算</strong><span>报价价差 ${number(row.quote_spread)} · 吃单均价差 ${number(row.estimated_spread)} ${spreadUnit}</span><span>${escape(capacity)}</span>${impact}${cost}</div>`;
      }).join('')+`<p class="note">每腿允许滑点 ${number(preview.max_slippage_usd)} ${spreadUnit}；${preview.entry_completion_enabled?`正常确认 ${preview.max_unhedged_ms} ＋补齐宽限 ${preview.entry_recovery_ms} ＝总窗口 ${preview.entry_total_window_ms} ms，配对价差允许恶化 ${number(preview.entry_completion_slippage_usd)} ${spreadUnit}`:`确认时限 ${preview.max_unhedged_ms} ms`}。悬浮可看两腿报价及保护价差，MT5 按报价估算，下单前复核。</p>`:'<p class="note">等待新鲜报价与盘口，暂不提供可成交预览。</p>';
      if(preview?.window_risk)previewNode.innerHTML+=`<p class="note error">上次发单至确认用时 ${number(preview.last_confirmation_ms)} ms，超过 ${preview.entry_total_window_ms??preview.max_unhedged_ms} ms ${preview.entry_completion_enabled?'总补齐窗口':'时限'}；当前设置可能再次保护性撤回，请核对开仓方式及敞口时限。</p>`;
    }
    text('manual-entry-status',manualEntryRequest?'上次手动开仓结果待确认；再次点击同一按钮只查询原请求，避免重复下单。':reason||'手动开仓按当前报价执行；手数、保证金、盘口、报价时效和滑点仍由后台校验。');
    const options='<option value="all">当前图表全部交易组</option>'+peers.map(g=>`<option value="${escape(g.id)}">#${escape(g.id)} · ${g.direction==='reverse'?escape(labels.buy):escape(labels.sell)}</option>`).join('');
    const select=el('manual-close-group'),choice=select.value;
    if(select.innerHTML!==options){select.innerHTML=options;select.value=peers.some(g=>g.id===choice)?choice:'all';}
    select.disabled=busy||!peers.length;
    renderClosePreview();
    el('chart-manual-close').disabled=Boolean(busy||!connected||!reconciled||!peers.length||last?.flat_recovery?.group);
  }
  function updateWorkflow() {
    const state=last?.state||{}, connected=Boolean(last?.connected), reconciled=last?.capabilities?.reconciled===true;
    const connecting=last?.connection_attempt?.state==='connecting';
    const blocked=(state.groups||[]).some(g=>['opening','unwinding','closing','attention'].includes(g.status))||blockingOrders(state).length>0;
    const connectionNotice=connectionConfigNotice();
    const pending=connected&&(Boolean(connectionNotice)||last?.config_pending===true || typeof dirtyFields!=='undefined'&&[...dirtyFields].some(id=>!id.startsWith('risk-')));
    const controlMode=last?.control_mode||last?.strategy_runtime?.control_mode||'auto';
    pendingControls=pending;
    renderManualControls(pending);
    if(connected)el('trading-mode').textContent=`当前${modeLabel(last.capabilities?.mode)}已连接${connectionNotice?' · 新设置待生效':''}`;
    if(!connected)el('trading-mode').textContent=(el('exec-mode').value==='live'?'实盘配置':'纸面配置')+(connecting?' · 正在连接':' · 未连接');
    const recovery=connected&&last?.flat_recovery?.group?last.flat_recovery:null;
    const status=el('workflow-status');
    if(status)status.textContent=connecting?'正在连接：'+last.connection_attempt.stage+'；请等待检查完成。':!connected?'下一步：连接双边行情（首次使用先完成连接设置）':pending?'参数有变更：当前引擎继续使用连接时配置；暂停新开仓后重新连接生效。':!reconciled?'下一步：持仓对账，通过后可启动自动开仓。':state.recovery?'等待持仓对账，通过前不能启动自动开仓':blocked?'成交或平仓尚未完成，暂不能启动自动开仓':state.enabled?'自动开仓运行中 · 暂停只停止新开仓，已有仓位继续管理。':last?.auto_values?.mt5_margin_check?.ready===false?'已连接 · 新开仓保证金受限；已有仓位可管理，点击启动时重新核验':'准备就绪 · 可启动自动开仓';
    if(status&&recovery?.message&&!connecting)status.textContent=recovery.message;
    if(!busy) {
      el('trading-connect').disabled=Boolean(connecting||state.enabled||window.goldPairUiBusy);
      el('trading-toggle').disabled=Boolean(controlMode!=='auto'||connecting||state.enabled||pauseBusy||!connected||!reconciled||state.recovery||blocked||pending||window.goldPairUiBusy);
      el('trading-reconcile').disabled=!connected||window.goldPairUiBusy;
      el('trading-close').disabled=!connected||Boolean(recovery)||!(state.groups||[]).some(g=>g.status!=='closed');
      el('apply-entry').disabled=!connected||connecting;
      for(const button of el('groups').querySelectorAll('[data-close]'))button.disabled=Boolean(window.goldPairUiBusy);
    }
    el('trading-pause').disabled=pauseBusy||!connected||!state.enabled;
    el('trading-pause').textContent=pauseBusy?'正在暂停新开仓…':'暂停新开仓';
    text('new-entry-status',connecting?'新开仓：等待连接完成':pauseBusy?'新开仓：正在暂停，等待服务端确认':!connected?'新开仓：未连接':state.enabled?'新开仓：运行中':state.recovery||connected&&!reconciled?'新开仓：已暂停 · 等待持仓核对，已有仓位管理暂未恢复':(state.groups||[]).some(g=>g.status!=='closed')?'新开仓：已暂停 · 已有仓位继续按规则管理':'新开仓：已暂停 · 当前无本策略持仓');
    el('new-entry-status').dataset.state=pauseBusy?'pending':state.enabled?'running':'paused';
    if(controlMode!=='auto') {
      text('new-entry-status',`${controlModes[controlMode]} · ${controlMode==='manual'?'策略自动退出关闭':'已有仓位自动退出开启'}`);
      if(connected&&reconciled&&!blocked&&!pending&&status)status.textContent='手动开仓：在图表右侧选择具体买卖组合；每次点击提交一组双腿订单。';
    }
    const pendingNode=el('config-pending');
    if(pendingNode){pendingNode.hidden=!pending;pendingNode.textContent=connectionNotice||'已保存 ≠ 已生效。手数、止盈等交易参数须重新连接；开仓阈值可单独点击「应用」，风险提醒阈值保存即生效。已有组保留原规则。';}
    renderRuntimePlan();
    const groups=(state.groups||[]).filter(g=>g.status!=='closed');
    text('parameter-scope',pending?'参数已修改，尚未全部生效；重新连接后用于后续开仓，现有组保留原规则；修改已有组请到记录页单独预览确认。':connected?`现有 ${groups.length} 组保留各自开仓规则；在记录页可查看。开仓阈值须点“应用”，风险提醒保存即生效。`:'手数和普通策略参数须保存并连接后生效；已有组不会随输入改变。');
    if(recovery){
      text('live-groups',recovery.eligible?'空仓已复核':'待核对');
      text('live-exposure',recovery.eligible?'1 组旧记录待归档，历史成交待查':'1 组旧记录正在自动核对');
      return;
    }
    text('live-groups',groups.length+' 组');
    const unknown=groups.some(g=>valuationPending(g,state.orders||[]));
    text('live-exposure',unknown?'实际持仓待核对；日志余额不代表平台剩余仓位':groups.length?'MT5 '+n(groups.reduce((sum,g)=>sum+Number(g.valuation?.remaining?.mt5||0)/Number(g.contract||100),0))+' 手（已确认剩余）':connected?'当前无本策略持仓':'等待连接与对账');
  }
  function renderPositionFreshness() {
    if(!last)return;
    const state=last.state||{},report=last.position_report;
    const q=latestLive?.key===last.quote?.key?latestLive:last.quote;
    const stale=!q||q.valid===false||['mt5','binance'].some(side=>Date.now()-Number(q[side]?.observed_ms||q[side]?.time_ms||0)>Number(last.strategy_runtime?.max_quote_age_ms||3000));
    const age=Number.isFinite(report?.time_ms)?Math.max(0,Math.floor((Date.now()-report.time_ms)/1000)):null;
    let value=!last.connected?'未连接：已有仓位未恢复自动管理。':last.capabilities?.mode==='paper'?'纸面模式：收益随模拟行情估算，不读取实盘持仓。':
      blockingOrders(state).length>0?'成交待确认：剩余数量与收益等待核对。':
      state.recovery||!last.capabilities?.reconciled?'等待完整持仓对账：报价估值不代表平台仓位已核实。':
      `${stale?'报价已过期，收益仅按最后收到的报价估算。':'收益随报价估算；'}${age!==null?'上次完整对账 '+dateTime(report.time_ms)+'（'+age+' 秒前）。':'尚无完整对账时间记录。'}完整对账非持续进行；后台仅按成交历史回补可归属的外部平仓。`;
    if(last.connected&&last.flat_recovery?.group&&last.flat_recovery.message){
      text('position-check-status',last.flat_recovery.message);text('records-position-check',last.flat_recovery.message);
      return;
    }
    const monitor=last.external_close_status;
    if(last.connected&&last.capabilities?.mode==='live'&&monitor) {
      const active=(state.groups||[]).some(g=>g.status!=='closed');
      const outdated=active&&Date.now()-Number(monitor.time_ms||0)>20000;
      value+=' 后台核对：'+(outdated?'数据已过期，请检查连接或点击持仓对账。':monitor.message);
    }
    text('position-check-status',value);text('records-position-check',value);
  }
  let riskSample=null, riskReceivedAt=0;
  function renderRisk() {
    const elapsed=Math.max(0,Date.now()-riskReceivedAt);
    const fmt=(value,suffix='')=>typeof value==='number'&&Number.isFinite(value)?n(value)+suffix:'—';
    const metric=(label,value)=>`<div><span>${escape(label)}</span><strong>${escape(value)}</strong></div>`;
    const labels={normal:'未触发预警',warning:'接近预警线',danger:'危险提醒',unknown:'风险状态未知',stale:'数据过期',paper:'纸面模式',disconnected:'未连接'};
    for(const side of ['binance','mt5']) {
      const card=el(`risk-${side}-card`);if(!card)continue;
      const sample=riskSample?.[side]||{level:'unknown',message:'等待账户风险数据'};
      const age=typeof sample.age_ms==='number'?sample.age_ms+elapsed:null;
      const stale=age!==null&&age>=(sample.stale_after_ms??20000)&&!['paper','disconnected'].includes(sample.level);
      const known=Object.prototype.hasOwnProperty.call(labels,sample.level)||sample.level==='idle';
      const level=stale?'stale':known?sample.level:'unknown';
      card.dataset.level=level;
      el(`risk-${side}-state`).textContent=level==='idle'?(side==='binance'?'无该品种持仓':'无保证金占用'):labels[level];
      el(`risk-${side}-message`).textContent=stale?'风险数据已过期，当前风险状态未知；以下数值为上次快照。':sample.message||'风险状态未知';
      el(`risk-${side}-age`).textContent=age===null?'尚无真实账户快照':`账户快照 ${Math.floor(age/1000)} 秒前${sample.updated_ms?' · '+dateTime(sample.updated_ms):''}`;
      let metrics='';
      if(side==='binance') {
        metrics=metric('最近强平距离',fmt(sample.distance_percent,'%'))+
          metric('账户保证金余额',fmt(sample.equity,' USDT'))+
          metric('账户维持保证金',fmt(sample.maintenance_margin,' USDT'))+
          metric('账户可用余额',fmt(sample.available,' USDT'));
        metrics+=(sample.positions||[]).map(p=>`<div class="risk-position">${p.side==='short'?'空头':'多头'} ${escape(fmt(p.qty))} XAU · 标记价 ${escape(fmt(p.mark_price))} · 强平价 ${escape(p.liquidation_price>0?fmt(p.liquidation_price):'未返回有效值')} USDT · 距离 ${escape(fmt(p.distance_percent,'%'))}</div>`).join('');
      } else {
        const currency=sample.currency||'账户币种';
        const unit=sample.margin_so_mode===0?'%':sample.margin_so_mode===1?' '+currency:'';
        metrics=metric('账户保证金水平',sample.margin>0?fmt(sample.margin_level,'%'):'—')+
          metric('经纪商强平线',fmt(sample.margin_so_so,unit))+
          metric('经纪商追保线',fmt(sample.margin_so_call,unit))+
          metric('账户净值 / 可用保证金',`${fmt(sample.equity)} / ${fmt(sample.free_margin)} ${currency}`);
        if(sample.margin_so_mode===1)metrics+='<div class="risk-position">金额强平模式 · 不换算黄金强平价</div>';
      }
      el(`risk-${side}-metrics`).innerHTML=exchangeCopy(metrics,last);
    }
  }
  function renderPositions(report) {
    const display=x=>x===null||x===undefined?'—':escape(x);
    const table=(key,label,headers,rows)=>{
      const page=recordPage(key,rows,label);
      return recordTable(`<table class="records-table"><thead><tr>${headers.map(x=>`<th>${x}</th>`).join('')}</tr></thead><tbody>${page.items.map(row=>`<tr>${row.map(x=>`<td>${display(x)}</td>`).join('')}</tr>`).join('')}</tbody></table>`,page);
    };
    if(report?.pool_endpoints) {
      setRecordContent('platform-positions',`<p class="note">${escape(dateTime(report.time_ms))} · ${escape(report.status)}（对账快照）</p>`+
        report.pool_endpoints.map(e=>`<h3>${escape(e.name)} · ${escape(e.symbol)}</h3>`+
          (e.snapshot.positions.length?table('pool-'+e.id,'MT5 持仓',['票据','方向','手数','开仓价','浮动收益 USD'],e.snapshot.positions.map(p=>[p.ticket,p.side===1?'卖出':'买入',p.lots,p.price_open,p.profit])):'<p class="note">当前品种无持仓。</p>')).join(''));
      return;
    }
    if(report?.native_legs) {
      setRecordContent('platform-positions',`<p class="note">${escape(dateTime(report.time_ms))} · ${escape(report.status)}</p>`+
        Object.entries(report.native_legs).map(([leg,snap])=>`<h3>${legLabel(report,leg)} ${escape(snap.spec?.name)}</h3>`+
          (snap.positions.length?table(leg==='binance'?'binance-positions':'mt5-positions','MT5 持仓',['票据','方向','手数','开仓价','浮动收益 USD'],snap.positions.map(p=>[p.ticket,p.side===1?'卖出':'买入',p.lots,p.price_open,p.profit])):'<p class="note">当前品种无持仓。</p>')+
          (snap.orders.length?`<p class="inline-warning">有 ${snap.orders.length} 笔未完成委托，需核对。</p>`:'')).join(''));
      return;
    }
    setRecordContent('platform-positions',exchangeCopy(report?
      `<p class="note">${escape(dateTime(report.time_ms))} · ${escape(report.status)}（上次对账快照）</p><h3>币安 ${escape(report.symbol)}</h3>`+
      (report.binance.length?table('binance-positions','币安持仓',['方向','数量 XAU','开仓均价 USDT','未实现盈亏 USDT'],report.binance.map(x=>[x.positionSide==='BOTH'?(Number(x.positionAmt)<0?'空头':'多头'):x.positionSide,Math.abs(Number(x.positionAmt)),x.entryPrice,x.unRealizedProfit])):'<p class="note">当前品种无持仓。</p>')+
      `<h3>MT5 ${escape(report.mt5_symbol)}</h3>`+
      (report.mt5.length?table('mt5-positions','MT5 持仓',['票据','方向','手数','开仓价','开仓时间','盈亏 '+escape(report.mt5_currency),'归属'],report.mt5.map(x=>[x.ticket,x.side===0?'买入':'卖出',x.lots,x.price_open,x.time_ms?dateTime(x.time_ms):'—',x.profit,x.managed?'本策略':'未接管'])):'<p class="note">当前品种无持仓。</p>')+
      '<h3>币安未成交委托</h3>'+(report.binance_orders.length?table('binance-orders','币安未成交委托',['订单号','方向','类型','委托数量','已成交数量','委托价','状态'],report.binance_orders.map(x=>[x.orderId,x.side,x.type,x.origQty,x.executedQty,x.price,x.status])):'<p class="note">当前品种无挂单。</p>'):
      '<p class="note">尚无实盘持仓快照；连接实盘后点击“持仓对账”读取。纸面模式不读取真实账户持仓。</p>',last));
  }
  function render(result) {
    riskSample=result.liquidation_risk||null;riskReceivedAt=Date.now();renderRisk();
    const previousStudy=last?.study;
    last=result;
    if(last.quote?.key!==historyKey||!last.connected){progressState=null;if(el('execution-progress'))el('execution-progress').hidden=true;}
    renderSpeed();
    if(result.quote&&latestWait?.key!==result.quote.key)latestWait=null;
    if(result.quote&&latestLive?.key!==result.quote.key)latestLive=null;
    if(result.quote_wait&&(!latestWait||result.quote_wait.time_ms>=latestWait.time_ms))latestWait=result.quote_wait;
    const connection=result.connection_attempt, connecting=connection?.state==='connecting';
    if(connectionUncertain&&currentConnection(connection)&&['connected','failed'].includes(connection?.state)) {
      actionError=connection.state==='failed'?connection.message||'双品种连接失败，请查看检查阶段。':'';
      connectionUncertain=false;
    }
    window.GoldPairPairs?.status(result);
    const incomingKey=result.quote?.key;
    if(incomingKey&&incomingKey!==historyKey){
      cancelDetails(true);
      referenceHistory=null;historyWarning='';
      historyKey=incomingKey;invalidateHistory();
      chartSamples=quoteBuffer?quoteBuffer.merge([],windowStart(),incomingKey):[];
    }
    const study=last.study;
    if(study?.warming&&(!previousStudy?.warming||previousStudy.minute!==study.minute||previousStudy.id!==study.id||
        JSON.stringify(previousStudy.rule)!==JSON.stringify(study.rule)))invalidateHistory();
    window.GoldPairStudy?.load(study,referenceHistory);
    if(chart&&(previousStudy?.ready!==study?.ready||previousStudy?.warming!==study?.warming))paintSoon();
    renderEntryEconomics();
    const state=result.state||{}, q=(latestLive&&result.quote&&latestLive.key===result.quote.key&&latestLive.time_ms>result.quote.time_ms?latestLive:result.quote);
    renderPositions(result.position_report);
    const rollover=result.strategy_runtime?.rollover_status;
    if(el('rollover-status')) {
      el('rollover-status').textContent=rollover?.message||'经纪商结算保护状态待连接；请按经纪商实际时间填写。';
      el('rollover-status').classList.toggle('inline-warning',Boolean(rollover?.blocked));
    }
    const mode=result.capabilities?.mode||'paper';
    const reconciled=result.capabilities?.reconciled === true;
    const positionMode=result.capabilities?.position_mode;
    const positionLabel=positionMode==='hedge'?'双向持仓':positionMode==='one_way'?'单向持仓':'';
    const runtimeEntry=Number(result.strategy_runtime?.entry_spread_usd);
    const effectiveEntry=el('entry-effective');
    if(effectiveEntry) {
      effectiveEntry.dataset.value=Number.isFinite(runtimeEntry)?String(runtimeEntry):'';
      updateEntryLabel();
    }
    const nativeStatus=el('native-direction-status');nativeStatus.hidden=false;
    if(result.connected&&result.strategy_runtime) {
      const settings=result.strategy_runtime||{},mode=settings.direction_mode||'forward';
      const labels=nativeLabels(result);
      nameOptions('direction-mode',{auto:'两种买卖组合自动选择',forward:labels.sell,reverse:labels.buy});
      text('live-entry-label',labels.sell);text('live-exit-label',labels.buy);
      const overview=el('market-overview')?.querySelectorAll('small')||[];
      if(overview[0])overview[0].textContent=labels.entryFormula;
      if(overview[1])overview[1].textContent=labels.exitFormula;
      const held=(state.groups||[]).filter(g=>g.status!=='closed'&&(!result.pool||g.key===q?.key));
      const locked=held.length?(held[0].direction||'forward'):null;
      const forwardThreshold=Number.isFinite(Number(q?.entry_threshold))?Number(q.entry_threshold):settings.entry_spread_usd;
      const reverseThreshold=Number.isFinite(Number(q?.entry_lower_threshold))?Number(q.entry_lower_threshold):settings.entry_lower_usd;
      const forward=q&&entryMatched(settings,'forward',q.entry,forwardThreshold),backward=q&&entryMatched(settings,'reverse',q.exit,reverseThreshold);
      const summary=locked?`已有持仓锁定${locked==='reverse'?labels.buy:labels.sell}，平仓确认前不反手。`:ambiguousEntry(q)?'两种买卖组合同时到价，等待报价区分。':'当前空仓，可按生效模式选择买卖组合。';
      const reference=q?.reference_ready&&settings.dynamic_reference_enabled?`动态参考 ${n(q.reference_entry)} / ${n(q.reference_exit)}，偏离 ${n(settings.entry_deviation_usd)}，样本 ${q.reference_samples}`:'使用固定阈值';
      nativeStatus.textContent=`生效模式：${{auto:'两种买卖组合自动选择',forward:labels.sell,reverse:labels.buy}[mode]}。${labels.sell}：${n(q?.entry)} ${settings.entry_forward_confirmation_mode==='equal'?'=':'≥'} ${n(forwardThreshold)}，${forward?'已到价':'等待'}；${labels.buy}：${n(q?.exit)} ${settings.entry_reverse_confirmation_mode==='equal'?'=':'≤'} ${n(reverseThreshold)}，${backward?'已到价':'等待'}。${reference}。${summary}${state.enabled?' 满足阈值后仍须通过数量、冷却和风控检查。':' 新开仓未启用。'}`;
      el('entry-lower-effective').textContent=`当前生效下限：${n(reverseThreshold)} · 点击应用开仓阈值更新固定上下限。`;
      el('native-reference-effective').textContent=settings.dynamic_reference_enabled?(q?.reference_ready?`动态参考已生效：${labels.sell} ≥ ${n(forwardThreshold)}；${labels.buy} ≤ ${n(reverseThreshold)}。`:`动态参考预热中：${q?.reference_samples||0}/20 个报价。`):`动态参考关闭：${labels.sell}使用固定上限；${labels.buy}使用固定下限。`;
    } else {
      nativeStatus.textContent='尚未连接。保存并重新连接后显示生效方向和上下限；已有组保留原方向。';
      el('entry-lower-effective').textContent='当前生效下限：未连接';
      el('native-reference-effective').textContent='尚未连接，保存并重新连接后开始积累参考报价。';
    }
    const pf=result.entry_preflight;
    if(pf) {
      const labels={ready:'预检通过',checking:'预检中',failed:'预检失败',expired:'预检已过期',waiting:'等待接近阈值'};
      text('entry-preflight',`${labels[pf.state]||pf.state}：${pf.message||'—'}${pf.age_ms!=null?' · '+pf.age_ms+' ms前':''}`,pf.state==='failed');
    } else {
      text('entry-preflight','接近阈值时自动预检；通过预检不代表保证成交。');
    }
    el('trading-mode').textContent=result.connected ? `${mode} 已连接${positionLabel?' · '+positionLabel:''}` : '未连接';
    el('trading-mode').classList.toggle('warning', Boolean(state.alarm||result.last_error||(!reconciled&&result.connected)));
    el('trading-mode').classList.toggle('neutral', !result.connected);
    const connectButton=el('trading-connect');
    connectButton.textContent=result.connected?'保存并重新连接':'保存并连接双边行情';
    connectButton.classList.toggle('primary',!result.connected);
    streamLabel();
    const oldManaging=(state.groups||[]).some(g=>g.imported&&g.status!=='closed'&&g.management_enabled);
    const groups=state.groups||[];
    const protectionPending=groups.some(g=>['unwinding','closing'].includes(g.status));
    const closeLabel=groups.some(g=>g.status==='unwinding')?'保护性平仓':'双边平仓';
    if(reconcileError&&reconciled&&!state.recovery&&!groups.some(g=>g.status!=='closed'&&valuationPending(g,state.orders||[]))) {
      actionError='';reconcileError=false;
    }
    const pause=state.last_pause;
    const currentPause=pause&&Number(pause.time_ms)>=Math.max(Number(state.boot_ms)||0,Number(state.last_start_ms)||0);
    const exchangeFailure=result.exchange_connection?.state==='failed';
    const connectionFailure=connection?.state==='failed'||exchangeFailure;
    // A retained connection can continue running after a failed reconnect.
    // Keep that attempt separate from the durable reason for a later pause.
    const rawAlarm=result.connected&&!connecting&&currentPause&&!state.enabled?pause.reason_label||state.alarm||result.last_error
      :connection?.state==='failed'&&!result.connected?connection.message||result.last_error
      :exchangeFailure&&!result.connected?result.last_error||'上次重新连接未完成'
      :connectionFailure&&/纸面行情已连接|双品种已连接|实盘连接已建立/.test(state.alarm||'')?result.last_error||''
      :(connecting||!result.connected)&&/双品种已连接/.test(state.alarm||'')?result.last_error||''
      :!result.connected?result.last_error||(state.alarm?'上次运行提示（非本次连接结果）：'+state.alarm:'')
      :state.alarm||result.last_error||(currentPause?pause.reason_label:'');
    // A rollback can finish after the pause alarm was written. Keep the
    // durable group reason in the history, but do not present the old
    // "正在保护性平仓" text as if an exposure were still open.
    const staleProtectionAlarm=groups.every(g=>g.status==='closed')&&/正在保护性平仓/.test(String(rawAlarm||''));
    const alarm=staleProtectionAlarm
      ? '上一笔异常已完成保护性处理，当前等待手动恢复自动开仓'
      : rawAlarm;
    const paused=!state.enabled&&(currentPause||Boolean(state.alarm));
    const manualPause=currentPause&&pause.reason_code==='USER_PAUSE';
    const pausedAt=currentPause&&Number.isFinite(Number(pause.time_ms))
      ? `（${new Date(Number(pause.time_ms)).toLocaleTimeString('zh-CN',{hour12:false})}）` : '';
    const stateText = connecting ? `正在连接：${connection.stage}（已用 ${(Number(connection.elapsed_ms||0)/1000).toFixed(1)} 秒）`
      :!result.connected ? '未连接，不能开仓'
      : result.flat_recovery?.group ? '已连接，旧订单历史待查'
      : (!reconciled || state.recovery) ? '已连接，等待持仓对账'
      : protectionPending ? `已连接，自动开仓已暂停：${closeLabel}处理中（尚未确认双平）`
      : state.enabled ? '自动开仓运行中'+(oldManaging?' · 旧仓管理运行中':'')
      : paused ? `已连接，${manualPause?'已手动暂停新开仓':'自动开仓已暂停'}${pausedAt}`+(oldManaging?' · 旧仓管理运行中':'')
      : oldManaging ? '旧仓管理运行中 · 新开仓未启动'
      : '已连接，尚未启动自动开仓';
    const message=result.message ? `\n${result.message}` : '';
    const activeGroupIds=new Set((state.groups||[]).filter(g=>g.status!=='closed').map(g=>g.id));
    const unknownMt5=(state.orders||[]).find(o=>activeGroupIds.has(o.group)&&o.leg==='mt5'&&o.result?.status!=='done');
    const confirmationStage=unknownMt5?.reconcile?.last_query?.confirmation?.stage||unknownMt5?.result?.confirmation?.stage;
    const confirmationMessage=unknownMt5
      ? `\nMT5 成交仍未确认：${confirmationLabels[confirmationStage]||'仍在查询真实成交回报'}；当前不能认定已双边平仓。` : '';
    const recovered=currentPause&&pause.reason_code==='ORDER_UNCONFIRMED'&&!state.enabled&&!state.recovery
      &&(state.groups||[]).some(g=>g.status==='open')&&!(state.orders||[]).some(o=>activeGroupIds.has(o.group)&&o.result?.status!=='done');
    const next=(connecting ? '连接检查进行中，请等待后台返回结果；当前不能启动新开仓。'
      :!result.connected ? '请先连接行情。'
      : result.flat_recovery?.group&&result.flat_recovery.message ? result.flat_recovery.message
      : ((!reconciled||state.recovery) ? (result.external_close_status?.message||'请先点击“持仓对账”，对账通过后才能启动自动开仓。')
      : protectionPending ? '平仓完成前不能启动自动开仓；若有成交待确认，先核对再处理已有敞口。'
      : recovered ? '本次延迟回报已确认，两边已开仓，已有仓位继续按退出规则管理；新开仓保持暂停，核对后可手动启动。'
      : paused ? (groups.some(g=>g.status!=='closed')?'已有仓位继续按规则管理。核对平台持仓和暂停原因后，点击“启动自动开仓”手动恢复；程序不会自动恢复开新仓。':'当前无本策略持仓。核对当前连接模式和参数后，点击“启动自动开仓”；程序不会自行启动。')
      : result.capabilities?.live_orders ? '实盘通道已连接、持仓已对账；启动时仍会检查配置和策略状态。'
      : '纸面模式不会发送真实订单。'));
    const marginNotice=result.connected&&result.auto_values?.mt5_margin_check?.ready===false
      ? '\n'+result.auto_values.mt5_margin_check.message+'。连接已建立；先完成持仓对账，原程序仓位按原规则管理，外部仓位按接管流程登记。启动新开仓时会重新检查。' : '';
    const visibleActionError=actionError&&!(alarm&&actionError.endsWith(String(alarm)))?actionError:'';
    const failedAttempt=exchangeFailure?result.exchange_connection:connection;
    const failedAt=Number(failedAttempt?.started_ms)>0?`（开始于 ${new Date(Number(failedAttempt.started_ms)).toLocaleTimeString('zh-CN',{hour12:false})}）`:'';
    const failedStage=failedAttempt?.stage_label||failedAttempt?.stage;
    const retainedConnection=connectionFailure&&result.connected?`\n上次重新连接失败${failedAt}${failedStage?' · '+failedStage:''}；当前仍保留${modeLabel(mode)}连接${result.plan?`、每组 MT5 ${n(result.plan.lots)} 手`:''}，新设置尚未生效。` : '';
    text('trading-result', `${visibleActionError? visibleActionError+'\n' : ''}${stateText}${alarm?'：'+alarm:''}${confirmationMessage}${message}${retainedConnection}\n${next}${marginNotice}${result.plan?isNative(result)?`\n每组：品种 A ${result.plan.lots} 手 / 品种 B ${result.plan.leg_lots?.mt5??result.plan.lots} 手。`:`\n当前连接每组：MT5 ${result.plan.lots} 手 ↔ 币安 ${result.plan.qty} 盎司（${modeLabel(mode)}）。`: ''}`,Boolean(alarm||actionError||marginNotice));
    const auto=result.auto_values||{}, details=[];
    const commissions=auto.mt5_commission_reference,commissionText=[];let readyCommissions=0,totalCommissions=0;
    if(commissions) for(const leg of ['binance','mt5']) {
      const ref=commissions[leg];if(!ref)continue;
      const profiles=[];
      for(const [key,label] of [['open_0','买入开仓'],['open_1','卖出开仓'],['close_0','买入平仓'],['close_1','卖出平仓']]) {
        const row=ref.profiles?.[key];if(!row)continue;
        totalCommissions++;if(row.state==='ready')readyCommissions++;
        const amount=row.state==='ready'&&Number.isFinite(row.rate)?`${n(row.rate)} USD/手`:
          row.state==='variable'?'费率不稳定，使用备用值':row.state==='zero_unconfirmed'?'全零记录未确认免佣，使用备用值':'样本不足，使用备用值';
        profiles.push(`${label} ${amount}（${row.samples??0} 笔）`);
      }
      commissionText.push(`${ref.symbol||legLabel(result,leg)}：${profiles.join('；')||'读取待重试，使用备用值'} · 更新 ${dateTime(ref.checked_ms)}`);
    }
    text('mt5-commission-reference',commissionText.join('\n')||'连接原生 MT5 并启用佣金参考后后台获取；未取得可靠样本时使用手填备用值。');
    text('mt5-commission-summary',totalCommissions?`佣金参考：${readyCommissions}/${totalCommissions} 类样本可用，其他使用备用值；仅供后续新组。`:'佣金参考待获取；未取得可靠样本时使用手填备用值。');
    if(auto.fx?.value) {
      if(loaded && el('auto-fx').checked && !dirtyFields.has('usdt-fx')) el('usdt-fx').value=Number(auto.fx.value).toFixed(6);
      details.push(`${result.pair?.exchange==='lighter'?'USDC':'USDT'}/USD ${Number(auto.fx.value).toFixed(6)}（${auto.fx.source||'参考汇率'}）`);
    }
    if(auto.binance_fee?.taker!==undefined) {
      if(loaded && el('auto-binance-fee').checked && el('exec-mode').value==='live' && !dirtyFields.has('binance-fee')) el('binance-fee').value=Number(auto.binance_fee.taker).toFixed(4);
      details.push(`${legLabel(result,'binance')} taker ${Number(auto.binance_fee.taker).toFixed(4)}%`);
    }
    if(auto.mt5_margin_check) {
      const m=auto.mt5_margin_check;
      if(m.state==='capacity_full') details.push(m.message||'MT5 总手数剩余额度不足下一组；已有仓位继续管理');
      else if(Number.isFinite(m.required)&&Number.isFinite(m.available))
        details.push(`MT5 下一组 ${result.plan?.leg_lots?'A '+n(m.lots)+' 手 / B '+n(result.plan.leg_lots.mt5):n(m.lots)} 手保证金：需 ${Number(m.required).toFixed(2)} / 可用 ${Number(m.available).toFixed(2)} USD${m.ready===false?'（仅限制新开仓）':''}${Number.isFinite(m.remaining_lots)?`；总手数剩余额度 ${n(m.remaining_lots)} 手`:''}`);
      else details.push(m.message||'MT5 新开仓保证金待核验；不影响连接和持仓对账');
    }
    if(auto.binance_permission_warning) details.push(`币安权限明细读取待复核：${auto.binance_permission_warning}`);
    if(auto.exchange_stream_status?.error)details.push(auto.exchange_stream_status.error);
    if(auto.binance_transport) details.push(legLabel(result,'binance')+'行情 '+auto.binance_transport);
    if(auto.mt5_transport) details.push('MT5 '+auto.mt5_transport);
    for(const key of ['fx_warning','carry_warning','binance_fee_warning']) if(auto[key]) details.push(auto[key]);
    if(details.length) text('cost-source',details.join(' · '),Boolean(auto.fx_warning||auto.carry_warning||auto.binance_fee_warning||auto.mt5_margin_check?.ready===false));
    
    el('trading-toggle').textContent='启动自动开仓';
    
    showQuote(q);
    if(result.plan&&isNative(result)) {
      if(typeof previewPlan==='function')previewPlan(result);
    } else if(result.plan) {
      const p=result.plan, notional=q ? p.qty*q.binance.bid : null;
      if(typeof previewPlan==='function') {
        const same=Number(el('lots').value)===Number(p.lots)&&!result.config_pending&&
          (!result.strategy_runtime?.mt5_symbol||el('mt5-symbol').value===result.strategy_runtime.mt5_symbol)&&
          (!result.strategy_runtime?.symbol||el('symbol').value.toUpperCase()===result.strategy_runtime.symbol)&&
          ![...dirtyFields].some(id=>id==='lots'||sectionFields.mt5.has(id)||id==='symbol');
        if(same)showPlan({...p,mt5_lots:p.lots,binance_qty_xau:p.qty,gold_qty_oz:p.qty,binance_notional_usdt:notional},true);
        else previewPlan();
      }
    }
    const hadPosition=position;
    updateWorkflow();
    if(chart&&(hadPosition||position)&&!el('view-trading')?.hidden)paintSoon();
    renderPositionFreshness();
    renderIncome(q);
    setRecordContent('orders',orderRows(state.orders||[],state.groups||[]));
    renderEvents(result.events||[]);
    renderAdoption(result);
    renderExitEditor();
    window.GoldPairPool?.status(result);
  }
  const ruleInputs={exit_confirmation_ticks:'confirm',target_mode:'mode',take_contraction_usd:'take',exit_spread_usd:'spread',require_net_profit:'require',min_net_profit_usd:'profit',group_loss_enabled:'loss-enabled',group_max_loss_usd:'loss',max_hold_minutes:'hold'};
  let exitDraft=null, exitPreview=null, exitChoicesSignature='';
  function exitChoices() {
    const active=(last?.state?.groups||[]).filter(g=>!g.imported&&g.status!=='closed');
    const options=active.filter(g=>g.status==='open'&&g.parameters?.exit_mode==='group').map(g=>({value:'group:'+g.id,groups:[g],label:'#'+g.id+' · 逐组退出'}));
    const basket=active.filter(g=>g.parameters?.exit_mode==='basket');
    if(basket.length&&basket.every(g=>g.status==='open'))options.push({value:'basket',groups:basket,label:'整篮子 · 当前全部 '+basket.length+' 组'});
    return options;
  }
  const savedExitRules=g=>Object.fromEntries(Object.keys(ruleInputs).map(key=>[key,g.parameters?.[key]??(key==='exit_confirmation_ticks'?1:undefined)]));
  const rebateInputs={binance_rebate_percent:'binance-rebate',mt5_rebate_percent:'mt5-rebate'};
  const savedRebates=g=>Object.fromEntries(Object.keys(rebateInputs).map(key=>[key,g.costs?.[isNative(g)&&key==='binance_rebate_percent'?'mt5_short_rebate_percent':key]||0]));
  const describeRebates=r=>`预计手续费返佣：${isNative(last)?'MT5 品种 A':'币安'} ${n(r.binance_rebate_percent)}% / ${isNative(last)?'MT5 品种 B':'MT5'} ${n(r.mt5_rebate_percent)}%；计入净收益及平仓判断，非已到账；按手续费计算，无手续费则返佣为 0`;
  function readRebates(){
    return Object.fromEntries(Object.entries(rebateInputs).map(([key,id])=>{
      const value=el('exit-rule-'+id).value;
      if(!value.trim()||!Number.isFinite(Number(value))||Number(value)<0||Number(value)>100)throw Error('返佣比例请填 0～100；30 表示手续费的 30%。');
      return [key,Number(value)];
    }));
  }
  function exitDraftCurrent() {
    if(!exitDraft||!last?.connected||!last.capabilities?.reconciled||last.state?.recovery||blockingOrders(last.state).length>0)return false;
    const current=exitChoices().find(c=>c.value===exitDraft.choice);
    return Boolean(current&&current.groups.length===exitDraft.groups.length&&current.groups.every(g=>
      exitDraft.groups.some(old=>old.id===g.id&&old.revision===(g.exit_rules_revision||0)&&JSON.stringify(old.rules)===JSON.stringify(savedExitRules(g))&&JSON.stringify(old.rebates)===JSON.stringify(savedRebates(g)))));
  }
  function renderExitEditor() {
    const options=exitChoices(),select=el('exit-rule-group'),signature=options.map(x=>x.value+':'+x.groups.map(g=>g.id).sort().join(',')).join(';');
    if(signature!==exitChoicesSignature) {
      const value=select.value;
      select.innerHTML='<option value="">请选择已有组</option>'+options.map(x=>`<option value="${escape(x.value)}">${escape(x.label)}</option>`).join('');
      select.value=options.some(x=>x.value===value)?value:'';exitChoicesSignature=signature;
    }
    const available=Boolean(last?.connected&&last.capabilities?.reconciled&&!last.state?.recovery&&blockingOrders(last.state).length===0);
    el('exit-rule-load').disabled=busy||!available||!select.value;
    const current=exitDraftCurrent();
    el('exit-rule-preview').disabled=busy||!current;
    el('exit-rule-apply').disabled=busy||!current||!exitPreview;
    if(exitDraft&&!current&&!exitDraft.stale){exitDraft.stale=true;exitPreview=null;text('exit-rule-result','成员、状态或规则已变化，请重新载入再预览。',true);}
  }
  function readExitRules() {
    const rules={};
    for(const [key,id] of Object.entries(ruleInputs)) {
      const value=el('exit-rule-'+id).value;
      if(key==='target_mode')rules[key]=value;
      else if(['require_net_profit','group_loss_enabled'].includes(key)){
        if(!['true','false'].includes(value))throw Error('请明确选择退出条件开关');
        rules[key]=value==='true';
      }
      else {if(!value.trim()||!Number.isFinite(Number(value)))throw Error('请完整填写有限数值；无持仓时限请填 0。');rules[key]=Number(value);}
    }
    if(!Number.isInteger(rules.exit_confirmation_ticks)||rules.exit_confirmation_ticks<1||rules.exit_confirmation_ticks>1000)throw Error('止盈连续新报价次数必须为 1～1000 的整数');
    const bounds={take_contraction_usd:[.000001,100000],exit_spread_usd:[-100000,100000],min_net_profit_usd:[0,1e9],group_max_loss_usd:[.01,1e9],max_hold_minutes:[0,525600]};
    if(!['contraction','absolute'].includes(rules.target_mode))throw Error('请选择止盈方式');
    for(const [key,[lo,hi]] of Object.entries(bounds))if(rules[key]<lo||rules[key]>hi)throw Error('退出条件数值超出允许范围，请核对各输入。');
    return rules;
  }
  function describeExitRules(r) {
    const group=(last?.state?.groups||[]).find(g=>g.id===exitDraft?.groups?.[0]?.id);
    const target=(isNative(group)&&r.target_mode==='contraction'&&Number.isFinite(group.entry))?`（本组 ${group.index_factor?'A−'+n(group.index_factor)+'×B':'A−B'} 平仓价差 ${reverse(group)?'≥':'≤'} ${n(canonical(group,group.entry-r.take_contraction_usd))}）`:'';
    return `${r.target_mode==='absolute'?'退出价差 '+(reverse(group)?'≥ ':'≤ ')+n(r.exit_spread_usd):'价差收窄 ≥ '+n(r.take_contraction_usd)} ${isNative(last)?'价差点':'USD/盎司'}${target}；止盈连续新报价 ${n(r.exit_confirmation_ticks??1)} 次；${r.require_net_profit?'最低净收益 '+usd(r.min_net_profit_usd):'不要求最低净收益'}；${r.group_loss_enabled?'单组最大亏损 '+usd(r.group_max_loss_usd):'单组亏损限制关闭'}；${r.max_hold_minutes?'从原开仓起 '+n(r.max_hold_minutes)+' 分钟':'不限持仓时间'}`;
  }
  el('exit-rule-group').onchange=()=>{exitDraft=null;exitPreview=null;el('exit-rule-fields').hidden=true;text('exit-rule-result','选择后请载入当前规则。');renderExitEditor();};
  el('exit-rule-load').onclick=()=>{
    const choice=exitChoices().find(x=>x.value===el('exit-rule-group').value);if(!choice)return;
    exitDraft={choice:choice.value,groups:choice.groups.map(g=>({id:g.id,revision:g.exit_rules_revision||0,rules:savedExitRules(g),rebates:savedRebates(g)}))};exitPreview=null;
    const rules=exitDraft.groups[0].rules;
    for(const [key,id] of Object.entries(ruleInputs))el('exit-rule-'+id).value=String(rules[key]??'');
    for(const [key,id] of Object.entries(rebateInputs))el('exit-rule-'+id).value=String(exitDraft.groups[0].rebates[key]);
    el('exit-rule-fields').hidden=false;
    text('exit-rule-result','已载入 '+choice.label+'。篮子按第一组回填，预览会逐组列出原规则；确认前不会修改。');renderExitEditor();
  };
  const invalidateExitPreview=()=>{exitPreview=null;el('exit-rule-apply').disabled=true;text('exit-rule-result','条件已编辑，请重新预览修改。');};
  el('exit-rule-fields').addEventListener?.('input',invalidateExitPreview);
  el('exit-rule-fields').addEventListener?.('change',invalidateExitPreview);
  el('exit-rule-preview').onclick=()=>{
    try {
      if(!exitDraftCurrent())throw Error('成员、状态或规则已变化，请重新载入');
      const rules=readExitRules(),rebates=readRebates();
      exitPreview={groups:exitDraft.groups.map(g=>g.id),expected_revisions:Object.fromEntries(exitDraft.groups.map(g=>[g.id,g.revision])),rules,rebates};
      text('exit-rule-result',exitDraft.groups.map(g=>'#'+g.id+' 原规则：'+describeExitRules(g.rules)+'；'+describeRebates(g.rebates)).join('\n')+'\n统一修改为：'+describeExitRules(rules)+'；'+describeRebates(rebates)+'\n仅影响以上已有组；总亏损限制及滑点保护保持原值。持仓时限从原开仓时间计，不重新计时。确认后下一次有效行情检查起生效，条件已满足时可能立即触发平仓。');
      renderExitEditor();
    } catch(error){exitPreview=null;text('exit-rule-result',error.message,true);renderExitEditor();}
  };
  el('exit-rule-apply').onclick=()=>action(async()=>{
    if(!exitPreview||!exitDraftCurrent()||JSON.stringify(readExitRules())!==JSON.stringify(exitPreview.rules)||JSON.stringify(readRebates())!==JSON.stringify(exitPreview.rebates))throw Error('预览已失效，请重新载入或预览');
    const payload=exitPreview;
    const result=await request('/api/trading/exit-rules',payload);
    exitDraft=null;exitPreview=null;render(result);el('exit-rule-fields').hidden=true;text('exit-rule-result',result.message);
    paintSoon();
  },'exit-rule-apply','正在保存所选已有组的退出规则…');
  let lastStats='';
  function renderIncome(q) {
    if(!last)return;
    lastIncomePaint=Date.now();
    const orders=last.state?.orders||[],raw=(last.state?.groups||[]).filter(recordSelection);
    const waiting=currentQuoteWait();
    const guarded=raw.map(g=>valuationPending(g,orders)||(waiting&&g.status!=='closed'&&g.key===waiting.key)?{...g,valuation_status:'unverified'}:g);
    const groups=window.GoldPairQuotes?.markGroups?window.GoldPairQuotes.markGroups(guarded,last.quote,q):guarded;
    const accounted=groups.filter(g=>!g.flat_archive),archived=groups.length-accounted.length;
    const active=accounted.filter(g=>g.status!=='closed'),closed=accounted.filter(g=>g.status==='closed');
    const sum=(items,key)=>items.reduce((total,g)=>total+Number(g.valuation?.[key]||0),0);
    const allCarry=sum(accounted,'carry'),allFees=sum(accounted,'fees'),exitFees=sum(active,'estimated_exit_fee');
    const pending=active.some(g=>valuationPending(g,orders));
    const activeRebate=sum(active,'estimated_rebate'),closedRebate=sum(closed,'estimated_rebate');
    const feeEstimated=accounted.some(g=>g.mode==='paper'||(!g.valuation?.costs_verified&&!g.valuation?.fees_verified));
    const stats=[[pending?'收益待核对':activeRebate>0?'实时净收益（含预计返佣）':'实时净收益',pending?'—':usd(sum(active,'net'))],['已平仓净收益'+(closedRebate>0?'（含预计返佣）':''),usd(sum(closed,'net'))],['累计资金费 + Swap（含已平仓）',usd(allCarry)],['累计成交手续费'+(feeEstimated?'（含估算）':'（已核验）'),pending?'待核对':usd(-allFees)],['当前持仓预计平仓费',pending?'待核对':usd(-exitFees)]];
    if(archived)stats.push(['空仓归档 · 历史收益未计入',archived+' 组']);
    if(activeRebate+closedRebate>0||groups.some(g=>Number(g.costs?.binance_rebate_percent)>0||Number(g.costs?.mt5_rebate_percent)>0))stats.push(['预计返佣（未确认到账）',pending?'待核对':usd(activeRebate+closedRebate)]);
    const statsHtml=stats.map(([label,value])=>`<div class="stat"><span>${label}</span><strong>${value}</strong></div>`).join('');
    if(statsHtml!==lastStats)el('pnl-stats').innerHTML=lastStats=statsHtml;
    const container=el('groups');
    for(const detail of container.querySelectorAll('details[data-group-rules]')) {
      if(detail.open)expandedRules.add(detail.dataset.groupRules);else expandedRules.delete(detail.dataset.groupRules);
    }
    for(const id of expandedRules)if(!groups.some(g=>g.id===id))expandedRules.delete(id);
    const focused=document.activeElement?.closest?.('details[data-group-rules]')?.dataset.groupRules;
    const focusedHint=document.activeElement?.dataset?.recordHintKey;
    const imported=groups.find(g=>g.imported&&g.status!=='closed');
    if(imported)showAdoptionSummary(imported);
    if(!renderGroupTable(groups,orders))return;
    if(focused)for(const detail of container.querySelectorAll('details[data-group-rules]')) {
      if(detail.dataset.groupRules===focused)detail.querySelector('summary')?.focus({preventScroll:true});
    }
    let retainedHint=false;
    for(const hint of container.querySelectorAll('[data-record-hint]')) {
      if(hint.dataset.recordHintKey===focusedHint)hint.focus({preventScroll:true});
      if(hint.dataset.recordHintKey===activeRecordHint){showRecordHint(hint);retainedHint=true;}
    }
    if(activeRecordHint&&!retainedHint)hideRecordHint();
    for(const button of el('groups').querySelectorAll('[data-close]')) button.onclick=()=>action(()=>closeOne(button.dataset.close),'group-close','平仓请求处理中；尚未确认双平…');
    for(const button of el('groups').querySelectorAll('[data-archive-flat]')) button.onclick=()=>action(async()=>{
      const preview=await request('/api/trading/recovery-flat/preview',{group:button.dataset.archiveFlat});
      if(!window.confirm(preview.message))return;
      const result=await request('/api/trading/recovery-flat/confirm',{preview_id:preview.preview_id});
      render(result);text('trading-result',result.message);text('records-feedback',result.message);
    },'group-archive-flat','正在重新核验平台空仓…');
    for(const button of el('groups').querySelectorAll('[data-edit-exit]')) button.onclick=()=>{
      const group=(last.state?.groups||[]).find(g=>g.id===button.dataset.editExit);if(!group)return;
      const panel=el('exit-rules-panel');panel.open=true;
      el('exit-rule-group').value=group.parameters.exit_mode==='basket'?'basket':'group:'+group.id;
      el('exit-rule-group').onchange();
      if(!el('exit-rule-load').disabled)el('exit-rule-load').onclick();
      else text('exit-rule-result','当前状态不允许修改，请先处理待确认成交并完成持仓对账。',true);
      panel.scrollIntoView?.({block:'start'});
    };
  }
  el('record-pair-filter')?.addEventListener('change',()=>{
    recordPages.groups=1;recordPages.orders=1;
    renderIncome(latestLive||last?.quote);
    if(last)setRecordContent('orders',orderRows(last.state?.orders||[],last.state?.groups||[]));
  });
  window.addEventListener('gold-pair-activated',()=>{
    cancelDetails(true);
    latestLive=null;latestWait=null;historyKey=null;referenceHistory=null;historyWarning='';chartSamples=[];pendingQuotes=[];invalidateHistory();
    window.GoldPairStudy?.load(null);
    if(stream){stream.close();stream=null;}startStream();status();
  });
  function showAdoptionSummary(group) {
    const managing=Boolean(group.management_enabled);
      el('adoption-managed-status').textContent=`接管篮子 #${group.id} · ${managing?'管理已启动':'管理已暂停'} · ${group.status==='open'?'持仓中':group.status} · 数量 ${n(group.qty)} XAU / ${n(group.lots)} 手 · 开仓参考价差 ${n(group.entry)} USD/盎司 · 净收益 ${usd(group.valuation?.net)}（估算）`;
  }
  function renderAdoption(result) {
    const group=(result.state?.groups||[]).find(g=>g.imported&&g.status!=='closed');
    el('adoption-setup').hidden=Boolean(group);el('adoption-managed').hidden=!group;
    if(group) {
      if(adoptionGroupId!==group.id) {
        el('adoption-managed-take').value=group.parameters.take_contraction_usd;
        el('adoption-managed-profit').value=group.parameters.min_net_profit_usd;
        adoptionGroupId=group.id;
      }
      const managing=Boolean(group.management_enabled);
      el('adoption-manage').textContent=managing?'暂停已有仓位管理':'启动已有仓位管理';
      el('adoption-managed-take').disabled=managing;el('adoption-managed-profit').disabled=managing;
      showAdoptionSummary(group);
    } else adoptionGroupId=null;
    const report=result.position_report;
    const binanceSummary=el('adoption-binance-summary');
    if(binanceSummary) {
      if(!report) binanceSummary.textContent=exchangeCopy('读取后显示币安配平仓位。',result);
      else if(!report.binance?.length) binanceSummary.textContent=exchangeCopy('币安当前品种没有持仓，暂时不能接管。',result);
      else {
        const mode=result.capabilities?.position_mode==='hedge'?'双向持仓':'单向持仓';
        const rows=report.binance.map(x=>{
          const amount=Math.abs(Number(x.positionAmt)||0);
          const side=x.positionSide==='BOTH'?(Number(x.positionAmt)<0?'空头':'多头'):x.positionSide;
          return `${side} ${n(amount)} XAU，均价 ${n(x.entryPrice)} USDT`;
        });
        binanceSummary.textContent=exchangeCopy(`币安当前仓位（${mode}）：${rows.join('；')}。接管要求只有对应空头，且数量必须与所选 MT5 票据配平。`,result);
      }
    }
    if(report && report.time_ms!==adoptionReportTime) {
      const selected=new Set(Array.from(el('adoption-tickets').querySelectorAll('input:checked'),x=>x.value));
      // Terminal pools return per-endpoint snapshots, not the legacy mt5[]
      // report. Keep reconciliation rendering safe; adoption remains a
      // single-terminal workflow for now.
      const mt5Positions=Array.isArray(report.mt5)?report.mt5:[];
      el('adoption-tickets').innerHTML=mt5Positions.filter(p=>p.side===0&&!p.managed).map(p=>`<label class="check"><input type="checkbox" value="${escape(p.ticket)}" ${selected.has(String(p.ticket))?'checked':''} />票据 ${escape(p.ticket)} · ${n(p.lots)} 手 · 开仓 ${n(p.price_open)} · ${dateTime(p.time_ms)}</label>`).join('')||(
        report.pool_endpoints?'终端池持仓请在“平台当前持仓”中按终端核对；当前接管面板只支持单个 MT5 品种。':'没有可接管的 MT5 多头票据。');
      adoptionReportTime=report.time_ms;
      invalidateAdoption();
    }
  }
  function invalidateAdoption() {
    adoptionRevision++;
    adoptionPreview=null;el('adoption-confirm').disabled=true;
    el('adoption-preview-result').textContent='选择或条件变化后，请重新预览。';
  }
  el('adoption-setup').addEventListener?.('input',invalidateAdoption);
  el('adoption-setup').addEventListener?.('change',invalidateAdoption);
  el('adoption-read').onclick=()=>action(async()=>{
    try {render(await request('/api/trading/reconcile',{}));}
    catch(error) {await status(false);throw error;}
  },'adoption-read','正在读取平台持仓…');
  el('adoption-preview').onclick=()=>action(async()=>{
    invalidateAdoption();
    const revision=adoptionRevision;
    const result=await request('/api/trading/adoption/preview',{
      tickets:Array.from(el('adoption-tickets').querySelectorAll('input:checked'),x=>x.value),
      entry_fx:el('adoption-fx').value,history_fees_usd:el('adoption-fees').value,
      history_funding_usd:el('adoption-funding').value,costs_confirmed:el('adoption-costs-confirmed').checked,
      take_contraction_usd:el('adoption-take').value,min_net_profit_usd:el('adoption-profit').value
    });
    if(revision!==adoptionRevision)throw Error('预览期间输入已变化，请重新预览');
    const p=result.preview;adoptionPreview=p;
    el('adoption-preview-result').textContent=exchangeCopy(`MT5 ${p.positions.map(x=>x.ticket).join('、')} 共 ${n(p.lots)} 手 ↔ 币安全部空头 ${n(p.qty)} XAU。\n币安原均价 ${n(p.binance_entry)} USDT × 汇率 ${p.entry_fx} − MT5 加权开仓均价 ${n(p.mt5_entry)} USD = 开仓参考价差 ${n(p.entry)} USD/盎司。\n历史手续费 ${p.history_fees_usd} USD；历史资金费净收入 ${p.history_funding_usd} USD；MT5 Swap 按平台读取。\n退出：收窄至少 ${p.parameters.take_contraction_usd} USD/盎司，且篮子净收益 ≥ ${p.parameters.min_net_profit_usd} USD（估算）。\n独立旧仓篮子，不补仓。预览 2 分钟有效，确认时再次核验持仓；确认本身不下单。`,last);
  },'adoption-preview','正在核验配平数量…');
  el('adoption-confirm').onclick=()=>action(async()=>{
    if(!adoptionPreview)throw Error('请先生成预览');
    try {render(await request('/api/trading/adoption/confirm',{preview_id:adoptionPreview.id}));invalidateAdoption();}
    catch(error) {await status(false);throw error;}
  },'adoption-confirm','正在登记接管（不下单）…');
  el('adoption-manage').onclick=()=>action(async()=>{
    const group=(last?.state?.groups||[]).find(g=>g.id===adoptionGroupId);
    if(!group)throw Error('未找到接管篮子');
    render(await request('/api/trading/adoption/manage',{group:group.id,enabled:!group.management_enabled,
      take_contraction_usd:el('adoption-managed-take').value,min_net_profit_usd:el('adoption-managed-profit').value}));
  },'adoption-manage','正在切换旧仓管理…');
  async function plot() {
    if(document.hidden||el('view-trading')?.hidden)return;
    if(resumeFrom!==null&&!detailRequests.resume)chartDetail('resume',resumeFrom,Date.now());
    const generation=++plotGeneration;
    const revision=historyRevision;
    const requestedKey=last?.quote?.key;
    const minutes=chartMinutes();
    const enabled=el('chart-reference-enabled').checked!==false;
    if(!referenceHistory){
      referenceHistory={state:'reading',message:'正在读取最近 '+durationLabel(minutes)+'的本机记录'+(enabled?'并检查需要补取的历史…':'…')};
      text('chart-reference-status',referenceHistory.message);
    }
    plotController?.abort();
    const controller=new AbortController();plotController=controller;
    try {
      const r=await request('/api/trading/chart?minutes='+minutes+(enabled?'':'&reference=0'),undefined,controller);
      if(document.hidden||generation!==plotGeneration||requestedKey!==last?.quote?.key||minutes!==chartMinutes())return;
      // Include ticks received during the history request even before the next animation frame.
      flushQuotes();
      historyWarning=r.local_warning||'';
      if(!historyWarning)chartSamples=quoteBuffer?quoteBuffer.replaceHistory(r.samples||[],windowStart(),last?.quote?.key):(r.samples||[]);
      referenceHistory=r.reference||{state:'error',message:enabled?'未收到历史参考状态，稍后自动重试。':'历史参考补取已关闭。'};
      window.GoldPairStudy?.reference(referenceHistory);
      historyDirty=revision!==historyRevision||['loading','queued'].includes(referenceHistory.state);historyLoadedAt=Date.now();
      drawChart(chartSamples);
    } catch(error) {
      if(generation!==plotGeneration||document.hidden||requestedKey!==last?.quote?.key||minutes!==chartMinutes())return;
      historyDirty=true;historyLoadedAt=Date.now();
      historyWarning='最近 '+durationLabel(minutes)+'图表历史'+(error.requestTimedOut?'读取超时':'加载失败：'+error.message)+'，将自动重试。';
      if(referenceHistory?.state==='reading')referenceHistory=null;
      text('chart-reference-status',historyWarning,true);
    } finally {if(plotController===controller)plotController=null;}
  }
  function nativeChartView() {
    const runtime=last?.strategy_runtime||{},mode=runtime.direction_mode||'forward';
    const selected=el('manual-close-group').value;
    const active=(last?.state?.groups||[]).filter(g=>g.status!=='closed'&&(!g.key||g.key===last?.quote?.key)&&
      (!selected||selected==='all'||g.id===selected));
    const directions=new Set(active.map(g=>g.direction||'forward'));
    const held=directions.size===1?[...directions][0]:null;
    const choice=el('chart-focus').value||'auto';
    // One physical quote side for the entire window, never a per-tick splice
    // of the nearest direction. Existing positions take priority in auto view.
    const field=choice==='reverse'?'exit':choice==='forward'?'entry':
      held?(held==='reverse'?'entry':'exit'):(mode==='reverse'?'exit':'entry');
    const labels=nativeLabels();
    const names={entry:(held==='reverse'?'平仓 · ':'开仓 · ')+labels.sell,
      exit:(held==='forward'?'平仓 · ':'开仓 · ')+labels.buy};
    return {mode,held,field,names,labels,both:choice==='both'||(choice==='auto'&&directions.size>1),midpoint:choice==='midpoint',active};
  }
  function nativeEntryDistance(direction,quote) {
    const settings=last?.strategy_runtime||{},mode=settings.direction_mode||'forward';
    const upper=direction==='forward';
    const dynamicThreshold=upper?quote?.entry_threshold:quote?.entry_lower_threshold;
    const threshold=Number.isFinite(Number(dynamicThreshold))?Number(dynamicThreshold):(upper?settings.entry_spread_usd:settings.entry_lower_usd);
    const value=upper?quote?.entry:quote?.exit;
    if(!last?.connected||!Number.isFinite(value)||!Number.isFinite(threshold))return {detail:'等待连接与有效报价',reached:false};
    const oldest=Math.min(quote.mt5?.observed_ms||quote.mt5?.time_ms||quote.time_ms,quote.binance?.observed_ms||quote.binance?.time_ms||quote.time_ms);
    if(quote.valid===false||Number.isFinite(oldest)&&Date.now()-oldest>(settings.max_quote_age_ms||3000))return {detail:'报价无效或已过期，仅供参考',reached:false};
    const remaining=entryDistance(settings,direction,value,threshold),equal=settings[`entry_${direction}_confirmation_mode`]==='equal';
    const held=new Set((last?.state?.groups||[]).filter(g=>g.status!=='closed'&&(!last?.pool||g.key===quote.key)).map(g=>g.direction||'forward'));
    const allowed=(mode==='auto'||mode===direction)&&(!held.size||(held.size===1&&held.has(direction)));
    const candidate=last?.pool?.candidates?.find(row=>row.edge===last.pool.chart_pair&&row.direction===direction);
    const ambiguous=ambiguousEntry(quote,held.size>0);
    const state=!allowed?'此方向当前未启用或被持仓锁定':!last.state?.enabled?'新开仓未启用':ambiguous?'两种买卖组合同时到价，等待报价区分':candidate&&!candidate.ready?'当前候选阻拦：'+candidate.reason:'仍须通过冷却、额度和下单前复查';
    return {reached:remaining===0&&allowed&&!ambiguous&&!!last.state?.enabled,
      detail:`${equal?'= 设定值':upper?'≥ 上限':'≤ 下限'} ${n(threshold)} · ${remaining===0?'已到价':equal?'距指定值 '+n(remaining):'还差 '+n(remaining)}；${state}`};
  }
  function quoteChannelDetails(health) {
    const details=[],stream=health?.exchange_stream;
    if(stream) {
      if(stream.state==='streaming')details.push('交易所长连接在线'+(stream.route==='proxy'?'（经代理）':''));
      else if(stream.state==='reconnecting')details.push('交易所长连接正在重连');
      else if(['connecting','subscribed'].includes(stream.state))details.push('交易所等待盘口订阅就绪');
      if(stream.state==='streaming'&&stream.since_last_book_ms>health.max_clock_skew_ms)
        details.push('等待新盘口，可能无更新或推送延迟');
      if(stream.same_price_streak>0)details.push('上次连续 '+stream.same_price_streak+' 条盘口更新买卖价相同');
      if(Number.isFinite(stream.since_last_book_ms))details.push('距上次 WS 盘口 '+n(stream.since_last_book_ms)+' ms');
      else if(stream.book_messages===0)details.push('WS 尚未收到首轮盘口');
      if(Number.isFinite(stream.pong_age_ms))details.push('距上次心跳响应 '+n(stream.pong_age_ms)+' ms');
    }
    const policy=health?.refresh_policy;
    if(policy&&(policy.needed||policy.allowed===false)) {
      const policies={RESERVE:'本机查询额度预留，补取暂缓',BACKOFF:'限流退避中',
        RECOVERY:'常规补取',RECOVERY_PRIORITY:'临近或已超时，优先补取'};
      if(policies[policy.reason])details.push('REST 补取策略：'+policies[policy.reason]);
      if(Number.isFinite(policy.budget_used)&&Number.isFinite(policy.budget_read_limit)&&Number.isFinite(policy.reserved_reads))
        details.push(`滚动请求 ${n(policy.budget_used)} / 普通读取上限 ${n(policy.budget_read_limit)}，预留 ${n(policy.reserved_reads)}`);
    }
    const failure=health?.refresh_failure,cause=health?.refresh_cause;
    if(failure) {
      const labels={LIGHTER_RATE_LIMIT:'查询额度不足或限流',LIGHTER_REGION:'地区限制',TIMEOUT:'请求超时',NETWORK:'网络错误',INVALID_RESPONSE:'响应格式异常'};
      const types={TimeoutError:'请求超时',gaierror:'DNS 解析失败',SSLError:'TLS 连接异常',SSLCertVerificationError:'TLS 证书校验失败',
        ConnectionRefusedError:'连接被拒绝',ConnectionResetError:'连接被重置'};
      const reason=Number.isInteger(failure.http_status)?'HTTP '+failure.http_status:
        types[cause?.exception_type]||labels[cause?.error_code]||types[failure.exception_type]||labels[failure.error_code]||'读取失败（详见导出日志）';
      details.push('上次 REST 失败：'+reason);
    }
    return details;
  }
  function quoteHealthText(health,context=last,brief=false) {
    const displayed=context?.quote?.pair?context.quote:context;
    const a=legLabel(displayed,'binance'),b=legLabel(displayed,'mt5');
    const labels={MISSING_QUOTE:'缺少报价',KEY_MISMATCH:'报价组合不匹配',
      A_INVALID_PRICES:a+'价格异常',B_INVALID_PRICES:b+'价格异常',
      A_MISSING_TIME:a+'缺少收到时间',B_MISSING_TIME:b+'缺少收到时间',
      A_FUTURE:a+'本机收到时间异常',B_FUTURE:b+'本机收到时间异常',
      A_STALE:a+'报价过期',B_STALE:b+'报价过期',LOCAL_SKEW:'两侧报价不同步',UNKNOWN:'报价未通过校验'};
    const causes=[...new Set((Array.isArray(health?.issues)?health.issues:[]).map(code=>labels[code]).filter(label=>typeof label==='string'))];
    const reason=health?.stage==='waiting_exchange'?`等待 ${a} 新鲜盘口`:causes.length?brief?causes[0]+(causes.length>1?'等'+causes.length+'项':''):causes.join('、'):'报价无效或过期';
    if(brief||!health)return reason;
    const details=[];
    if(Number.isFinite(health.a_age_ms))details.push((health.a_quote_role==='rest_cache'?'REST 缓存年龄 ':a+'年龄 ')+n(health.a_age_ms)+' ms'+(health.a_quote_role==='rest_cache'?'（不代表断线时长）':''));
    if(Number.isFinite(health.b_age_ms))details.push(b+'年龄 '+n(health.b_age_ms)+' ms');
    if(Number.isFinite(health.max_quote_age_ms))details.push('年龄上限 '+n(health.max_quote_age_ms)+' ms');
    if(Number.isFinite(health.local_skew_ms))details.push('收到时间差 '+n(health.local_skew_ms)+' ms');
    if(Number.isFinite(health.max_clock_skew_ms))details.push('时间差上限 '+n(health.max_clock_skew_ms)+' ms');
    details.push(...quoteChannelDetails(health));
    if(health.stage==='waiting_exchange'||typeof health.refresh_in_flight==='boolean') {
      if(health.refresh_in_flight)details.push('REST 补取中'+(Number.isFinite(health.refresh_elapsed_ms)?' '+n(health.refresh_elapsed_ms)+' ms':''));
      else if(health.refresh_error_code==='READ_FAILED')details.push('REST 读取失败，等待重试');
      if(!health.refresh_in_flight&&Number.isFinite(health.refresh_retry_ms)&&health.refresh_retry_ms>0)details.push('下次重试 '+n(health.refresh_retry_ms)+' ms 后');
      if(Number.isFinite(health.refresh_request_ms))details.push('上次 REST 请求 '+n(health.refresh_request_ms)+' ms');
      if(Number.isFinite(health.wait_elapsed_ms))details.push('本次等待 '+n(health.wait_elapsed_ms)+' ms');
    }
    return reason+(details.length?'：'+details.join(' / '):'');
  }
  let costScope='',costPoints=[],hoverEntry=null;
  function renderRoundTrip(view,now){
    const q=currentQuote(),report=last?.entry_economics,preview=last?.manual_entry_preview;
    const lighter=last?.pair?.exchange==='lighter'||q?.pair?.exchange==='lighter';
    const direction=view.held||(view.mode==='reverse'||view.mode==='auto'&&view.field==='exit'?'reverse':'forward');
    const d=preview?.rows?.find(r=>r.direction===direction),row=report?.rows?.find(r=>r.direction===direction);
    const ready=last?.connected&&!currentQuoteWait()&&freshPair(q);
    const sampled=lighter&&ready&&recentBookPreview(q);
    const snapshot=ready&&report?.quote_fresh&&last.quote?.key===q.key&&report.quote_time_ms===q.time_ms&&row?
      {loss:row.immediate_round_trip_loss,top:row.spread_loss,fees:row.total_fees,rebate:row.estimated_rebate,lots:report.lots}:null;
    let estimate=lighter?(sampled?d?.round_trip:null):snapshot;
    // Native commissions are per lot. Keep the connected pair's fee basis,
    // but reprice BOTH spreads from this tick, including unequal index lots.
    if(!estimate&&!lighter&&ready&&isNative(last)&&q.key===last.quote?.key&&row&&
        Number.isFinite(row.total_fees)&&Number.isFinite(row.estimated_rebate)){
      const legs=['binance','mt5'],exposure=report.exposures;
      if(legs.every(k=>Number.isFinite(exposure?.[k])&&exposure[k]>0&&Number.isFinite(q[k]?.bid)&&
          Number.isFinite(q[k]?.ask)&&q[k].bid>0&&q[k].ask>=q[k].bid)){
        const top=legs.reduce((sum,k)=>sum+(q[k].ask-q[k].bid)*exposure[k],0);
        estimate={top,fees:row.total_fees,rebate:row.estimated_rebate,lots:report.lots,loss:top+row.total_fees-row.estimated_rebate};
      }
    }
    const loss=Number.isFinite(estimate?.loss)?estimate.loss:null;
    const lots=estimate?.lots??report?.lots??last?.plan?.lots;
    const legs=last?.plan?.leg_lots;
    const key=JSON.stringify([q?.key,direction,lots,legs?.mt5,report?.mode]);
    if(key!==costScope){costPoints=[];costScope=key;}
    el('chart-cost').hidden=!last?.connected;
    const unit=v=>Number.isFinite(v)?v.toFixed(3):'—';
    const size=legs?`${view.labels.a} ${precise(legs.binance)} 手 / ${view.labels.b} ${precise(legs.mt5)} 手`:lots?precise(lots)+' 手':'';
    text('chart-cost-label',(lighter?'整笔':'一档')+'即开即平预计磨损'+(size?' · '+size:'')+(sampled?' · '+date(sampled.checked_ms)+' 试算':''));
    text('chart-cost-total',loss===null?'—':unit(loss)+' USD');
    const action=direction==='reverse'?view.labels.buy:view.labels.sell;
    const spread=ready&&isNative(last)&&Number.isFinite(q.exit-q.entry)?'价差带宽 '+unit(q.exit-q.entry)+' 点 · ':'';
    text('chart-cost-detail',loss!==null?action+' · '+spread+'一档点差 '+unit(estimate.top)+(lighter?' + 多档冲击 '+unit(estimate.impact):'')+
      ' + 手续费 '+unit(estimate.fees)+' − 预计返佣 '+unit(estimate.rebate)+' USD':!ready?'等待新鲜同步报价':
      sampled&&d?.depth?.code==='LIQUIDITY_DEPTH'?'保护价内往返深度不足，无法估算整笔成本':lighter?'等待盘口试算':'等待成本估算');
    const second=Math.floor(now/1000),prev=costPoints.at(-1);
    if(prev?.[0]===second&&prev[1]===loss)return;
    if(prev?.[0]===second)costPoints.pop();
    costPoints.push([second,loss]);
    while(costPoints[0][0]<second-300)costPoints.shift();
    const values=costPoints.map(p=>p[1]).filter(Number.isFinite),min=Math.min(...values),max=Math.max(...values);
    let path='',prior=null;
    for(const [at,v] of costPoints){
      if(v===null){prior=null;continue;}
      path+=(prior&&at-prior<=3?'L':'M')+(158-156*(second-at)/Math.max(15,second-costPoints[0][0])).toFixed(1)+' '+
        (max===min?16:29-26*(v-min)/(max-min)).toFixed(1);prior=at;
    }
    el('cost-history').hidden=!path.includes('L');
    el('cost-spark').innerHTML=el('cost-history').hidden?'':'<title>最低 '+unit(min)+' · 最高 '+unit(max)+' USD</title><path fill="none" stroke="#a65e21" stroke-width="1.7" d="'+path+'"/>';
  }
  function drawProfit(now,start,end){
    const hasData=profitPoints.some(p=>Number.isFinite(p[1]));
    // Finite ends also give ECharts gradient stops for a single-sided series.
    const bound=profitPoints.reduce((v,p)=>Math.max(v,Math.abs(p[1]??0)+1),1);
    const latest=profitPoints.at(-1)?.[1];
    el('chart-scale-status').title='';
    const target=Number.isFinite(position?.target)&&Number.isFinite(position?.even)&&Number.isFinite(position?.units)?
      (position.even-position.target)*position.units*(position.field==='exit'?1:-1):null;
    const marks=[{yAxis:0,name:'保本',lineStyle:{color:'#65778b'}}];
    if(Number.isFinite(target)&&el('chart-position-levels').checked!==false)
      marks.push({yAxis:target,name:'到目标价差时约 '+money(target),lineStyle:{color:'#13785e'}});
    const caption=(profitScope||'当前组合')+' · '+(Number.isFinite(latest)?money(latest):'暂无估值');
    text('chart-focus-description',caption+(Number.isFinite(target)&&Number.isFinite(latest)?' · 距目标价差折合约 '+n(Math.max(0,target-latest))+' USD':'')+'。按当前成本估算，到价仍需通过退出检查。');
    text('chart-scale-status','本页近 30 分钟实时净盈亏，刷新后重新累计。零线为保本，缺少可靠估值时断线。');
    text('chart-empty',profitScope?'等待有效持仓估值':'当前组合没有持仓，开仓后开始记录净盈亏');
    el('chart-empty').classList.toggle('is-hidden',hasData);
    el('spread-chart').setAttribute?.('aria-label','持仓预计净盈亏曲线');
    chartTooltipPending=Boolean(chartHover);
    chart.setOption({animation:false,grid:{left:60,right:30,top:45,bottom:75,containLabel:true},
      xAxis:{type:'time',min:Math.min(profitPoints[0]?.[0]??now,now-15000),max:now,minInterval:1000,splitNumber:5,axisLabel:{hideOverlap:true}},
      yAxis:{type:'value',name:'预计净盈亏 USD',min:v=>Math.min(-.01,v.min-.01,...marks.map(m=>m.yAxis-.01)),max:v=>Math.max(.01,v.max+.01,...marks.map(m=>m.yAxis+.01))},
      dataZoom:[{type:'inside',minValueSpan:1000,start,end},{type:'slider',minValueSpan:1000,start,end,bottom:15}],
      visualMap:{type:'piecewise',show:false,dimension:1,pieces:[{gte:-bound,lt:0,color:'#b43e35'},{gte:0,lte:bound,color:'#148263'}]},
      tooltip:{trigger:'axis',confine:true,formatter:items=>{const [t,v]=items[0]?.value||[];return dateTime(t)+' · '+(Number.isFinite(v)?money(v):'暂无估值');}},
      series:[{id:'net-profit',name:'预计净盈亏',type:'line',data:profitPoints.slice(),showSymbol:profitPoints.length<2,connectNulls:false,
        markLine:{symbol:'none',silent:true,label:{formatter:'{b}',position:'insideEndTop'},data:marks}}]}, {notMerge:true,lazyUpdate:true});
  }
  function drawChart(rawSamples) {
    const windowMinutes=chartMinutes();
    const rangeEnd=Date.now(),rangeStart=rangeEnd-windowMinutes*60000;
    if(!chart) {
      chart=echarts.init(el('spread-chart'));
      if(chart.on)chart.on('datazoom',()=>{clearChartHover();paintSoon();zoomDetail();});
      if(chart.on)chart.on('legendselectchanged',()=>paintSoon());
      if(chart.on)chart.on('rendered',restoreChartHover);
      const surface=chart.getZr?.();
      surface?.on('mousemove',event=>{
        const x=event.offsetX,y=event.offsetY;
        if(document.hidden||!Number.isFinite(x)||!Number.isFinite(y)||!chart.containPixel?.({gridIndex:0},[x,y])){clearChartHover();return;}
        const time=chart.convertFromPixel?.({xAxisIndex:0},x);
        chartHover=Number.isFinite(time)?{time,x,y,key:last?.quote?.key}:null;
      });
      surface?.on('globalout',clearChartHover);
    }
    const oldOption=chart.getOption?.()||{},oldZoom=oldOption.dataZoom?.[0];
    const previousLegend=oldOption.legend?.[0],previousLegendSelection=previousLegend?.selected;
    const start=resetChartZoom?0:(oldZoom?.start??0),end=resetChartZoom?100:(oldZoom?.end??100);resetChartZoom=false;
    const zoomed=start>0||end<100;
    chartView=zoomed?{start:rangeStart+(rangeEnd-rangeStart)*start/100,end:rangeStart+(rangeEnd-rangeStart)*end/100}:null;
    const view=nativeChartView(),focus=el('chart-focus').value||'auto';
    const profit=focus==='profit';
    el('position-trend').hidden=profit||!profitScope;
    el('spread-stats').hidden=profit;
    el('chart-window').disabled=profit;
    el('chart-custom').hidden=profit||el('chart-window').value!=='custom';
    el('chart-reference-enabled').disabled=profit;
    el('chart-focus-controls').hidden=false;
    if(profit)el('chart-dynamic-lines-control').hidden=true;
    for(const id of ['chart-reference-status','chart-reference-stats','chart-gaps','chart-coverage'])el(id).hidden=profit;
    renderRoundTrip(view,rangeEnd);
    if(profit){drawProfit(rangeEnd,start,end);return;}
    const series=window.GoldPairQuotes?.chartSeries?window.GoldPairQuotes.chartSeries(rawSamples,windowMinutes*60000,chartView):{samples:rawSamples,lines:rawSamples,gaps:[]};
    const {samples,lines,gaps}=series;
    const referenceLines=window.GoldPairQuotes?.referenceSeries?.(referenceHistory,rawSamples,rangeStart)||[];
    const singleReferences=referenceLines.filter((p,i,rows)=>Number.isFinite(p[1])&&
      !Number.isFinite(rows[i-1]?.[1])&&!Number.isFinite(rows[i+1]?.[1]));
    const midpoint=view.midpoint;
    const showEntry=!midpoint&&(view.both||view.field==='entry'),showExit=!midpoint&&(view.both||view.field==='exit');
    const dynamicEnabled=isNative(last)&&Boolean(last?.strategy_runtime?.dynamic_reference_enabled);
    const dynamicLinesControl=el('chart-dynamic-lines-control');
    if(dynamicLinesControl)dynamicLinesControl.hidden=!dynamicEnabled;
    const showDynamicLines=dynamicEnabled&&el('chart-dynamic-lines')?.checked!==false;
    el('spread-stats').dataset.native='true';
    const groups=(last?.state?.groups||[]).filter(g=>!g.key||g.key===last?.quote?.key);
    const choice=el('manual-close-group').value,open=groups.filter(g=>g.status==='open');
    const scoped=open.filter(g=>!choice||choice==='all'||g.id===choice);
    const sides=new Set(scoped.map(g=>reverse(g)?'entry':'exit'));
    const closing=sides.size===1?[...sides][0]:null;
    const targetMarks=[];
    const addLevel=(field,value,name,label,color,position,type='dashed')=>{
      if(!Number.isFinite(value)||el('chart-position-levels').checked===false)return;
      const caption=`${label} ${n(value)}`;
      targetMarks.push({field,mark:{name,yAxis:value,lineStyle:{color,width:1.6,type},
        label:{show:true,color,formatter:caption,position,backgroundColor:'rgba(255,255,255,.92)',padding:[2,4]}}});
    };
    if(closing&&position?.field===closing){
      const label=scoped.length>1?'加权开仓':'实际开仓';
      addLevel(closing,position.entry,label,label,'#99620b','insideStartTop','dotted');
      addLevel(closing,position.even,'动态保本','保本约','#515d75',closing==='entry'?'insideEndTop':'insideEndBottom');
    }
    for(const g of scoped){
      const value=window.GoldPairQuotes.positionTarget(g,open),field=reverse(g)?'entry':'exit';
      if(targetMarks.some(x=>x.field===field&&x.mark.yAxis===value&&x.mark.name.startsWith('#')))continue;
      const paused=last?.control_mode==='manual'||g.imported&&!g.management_enabled;
      const label=paused?'目标（暂停）':g.imported?'接管止盈':g.parameters?.exit_mode==='basket'?'篮子止盈':'已锁定止盈';
      addLevel(field,value,`${g.imported?'旧仓 ':''}#${g.id} ${label}`,`${label} ${field==='exit'?'≤':'≥'}`,'#14735a','insideEndTop');
    }
    const missing=gaps.map(gap=>[{name:gap.quote_health?quoteHealthText(gap.quote_health,last,true):gap.reason,xAxis:gap.start,itemStyle:{color:'rgba(100,116,139,.16)'},label:{show:false}},{xAxis:gap.end}]);
    const latestGap=gaps.at(-1),gapDetail=latestGap?.quote_health?`最近无效采样：${quoteHealthText(latestGap.quote_health)}。`:'旧采样未记录具体原因；新版本会记录两侧报价年龄及时间差。';
    text('chart-gaps',gaps.length?`发现 ${gaps.length} 处无有效采样区间，已用灰色标出；最近一处 ${date(latestGap.start)} 至 ${date(latestGap.end)}。${latestGap.reason==='本机采样缺失'?'该区间没有本机采样记录。':gapDetail} 可悬浮查看区间原因；停机或断线期间未采集的报价无法补造。`:'当前已加载的采样未发现明显缺口；停留后台后会自动补读本机记录。');
    const nearest=(at,field)=>{let best=null,distance=Infinity;for(const x of samples){const d=Math.abs(x.time_ms-at);if(d<distance){best=x;distance=d;}}return best&&Number.isFinite(best[field])?[at,best[field]]:null;};
    const firstTime=samples[0]?.time_ms??0,lastTime=samples.at(-1)?.time_ms??0;
    const openingOrders=new Map();
    for(const o of last?.state?.orders||[])if(o.action==='open'){
      if(!openingOrders.has(o.group))openingOrders.set(o.group,[]);
      openingOrders.get(o.group).push(o);
    }
    const span=rawSamples.at(-1)?.time_ms-rawSamples[0]?.time_ms;
    const gapMs=gaps.reduce((sum,g)=>sum+Math.max(0,g.end-g.start),0);
    text('speed-coverage',span>0?`图中已加载采样跨度内，灰带占 ${n(gapMs/span*100)}% · 共 ${gaps.length} 段。包含采样缺失，不代表订单失败率。`:'等待更多采样以计算灰带占比');
    const missed=[];
    for(const row of last?.entry_evaluation?.touch_history||[]){
      const sample=row.sample||{},at=sample.time_ms,value=sample.executable_spread;
      if(!Number.isFinite(value)||!(at>=firstTime&&at<=lastTime)||sample.direction_enabled===false||sample.pair_matches===false)continue;
      const direction=row.direction==='reverse'?nativeLabels(last).buy:nativeLabels(last).sell;
      const depth=sample.liquidity,book=Number.isFinite(depth?.available)?` · 盘口余量 ${precise(depth.available)}`:'';
      const prices=[sample.a_bid,sample.a_ask,sample.b_bid,sample.b_ask].every(Number.isFinite)?` · ${legLabel(last,'binance')} ${sample.a_bid}/${sample.a_ask} · ${legLabel(last,'mt5')} ${sample.b_bid}/${sample.b_ask}`:'';
      missed.push({name:direction,value:[at,value],detail:`触线 ${precise(value)} · 阈值 ${precise(sample.threshold)} · ${entryDecisionText(row)}${book}${prices}`});
    }
    const deferred=[];
    const deferredReasons={RECHECK_TARGET:'价差已不达标',RECHECK_NET_PROFIT:'净收益不足',LIQUIDITY_PROFIT:'扣除缓冲后净收益不足',LIQUIDITY_DEPTH:'保护价内深度不足或盘口占用超限',LIQUIDITY_UNAVAILABLE:'盘口暂不可用'};
    for(const g of groups)for(const m of g.deferred_exits||[]) {
      if(!(m.time_ms>=firstTime&&m.time_ms<=lastTime&&Number.isFinite(m.signal_spread)))continue;
      const spread=x=>Number.isFinite(x)?canonical(g,x).toFixed(4):'—';
      const detail=[deferredReasons[m.code]||'复查未通过',`触发 ${spread(m.signal_spread)}`];
      if(Number.isFinite(m.target_spread))detail.push(`目标 ${spread(m.target_spread)}`);
      if(Number.isFinite(m.recheck_spread))detail.push(`复查 ${spread(m.recheck_spread)}`);
      if(Number.isFinite(m.signal_net)&&Number.isFinite(m.recheck_net))detail.push(`预计净收益 ${m.signal_net.toFixed(4)} → ${m.recheck_net.toFixed(4)} USD`);
      if(Number.isFinite(m.buffered_net))detail.push(`扣缓冲后 ${m.buffered_net.toFixed(4)} USD`);
      if(Number.isFinite(m.recheck_ms))detail.push(`复查耗时 ${n(m.recheck_ms)} ms`);
      deferred.push({name:'#'+g.id,value:[m.time_ms,canonical(g,m.signal_spread)],detail:detail.join(' · ')});
    }
    const opened=[],pastEntries=[],attempted=[],unconfirmed=[];
    const tradeTooltip={trigger:'item',confine:true,formatter:p=>escape(dateTime(p.value[0]))+' · '+escape(p.data.name)+'<br>'+escape(p.data.detail).split(' · ').join('<br>')};
    for(const g of groups.filter(g=>!g.imported)) {
      const orders=openingOrders.get(g.id)||[];
      const fullLeg=leg=>orders.some(o=>o.leg===leg&&o.result?.status==='done'&&
        Number.isFinite(o.requested)&&o.requested>0&&Number.isFinite(o.result?.qty)&&
        Math.abs(o.result.qty-o.requested)<1e-8&&o.result.valid!==false&&
        Number.isFinite(o.result.price)&&o.result.price>0);
      const confirmedAt=g.execution_open?.confirmed_ms;
      const hasConfirmation=Number.isFinite(confirmedAt)&&confirmedAt>0;
      const confirmed=hasConfirmation||g.status==='open'||fullLeg('binance')&&fullLeg('mt5');
      const at=hasConfirmation?confirmedAt:g.opened_ms;
      const value=Number.isFinite(g.entry)?canonical(g,g.entry):null;
      if(!(at>=firstTime&&at<=lastTime&&Number.isFinite(value)))continue;
      const pending=!confirmed&&g.status!=='closed'&&
        (orders.some(o=>o.result?.status!=='done')||['opening','unwinding','attention'].includes(g.status));
      const point={name:'#'+g.id,value:[at,value]};
      if(!confirmed){
        point.detail=pending?'开仓待确认或双边尚未配平，不代表开仓成功':'仅触发过开仓，未确认双边成交';
        (pending?unconfirmed:attempted).push(point);
        continue;
      }
      const historical=g.status==='closed',buy=reverse(g);
      const detail=[historical?'已平仓组的开仓':g.status==='open'?'当前持仓':'双边开仓已确认',buy?view.labels.buy:view.labels.sell,
        '实际开仓价差 '+precise(value),spreadOutlook(!buy)];
      if(Number.isFinite(g.entry_signal))detail.push('触发价差 '+precise(canonical(g,g.entry_signal)));
      detail.push('按双腿成交均价标记，可能偏离采样曲线');
      point.detail=detail.join(' · ');
      if(!historical){
        point.symbolRotate=buy?0:180;
        if(scoped.length===1&&scoped[0].id===g.id)point.label={show:true,position:buy?'bottom':'top',
          formatter:'持仓 '+precise(value),color:'#714706',backgroundColor:'rgba(255,255,255,.92)',padding:[2,4]};
      }
      (historical?pastEntries:opened).push(point);
    }
    const closed=groups.filter(g=>!g.flat_archive&&g.closed_ms>=firstTime&&g.closed_ms<=lastTime).map(g=>{
      const buy=reverse(g),recorded=Number.isFinite(g.exit);
      const value=recorded?canonical(g,g.exit):nearest(g.closed_ms,buy?'entry':'exit')?.[1];
      return {name:'#'+g.id,value:[g.closed_ms,value],detail:'平仓记录 · '+(buy?view.labels.sell:view.labels.buy)+
        (recorded?' · 记录价差 ':' · 附近报价参考 ')+precise(value)};
    }).filter(x=>Number.isFinite(x.value[1]));
    const live=latestLive&&last?.quote&&latestLive.key===last.quote.key&&latestLive.time_ms>last.quote.time_ms?latestLive:last?.quote;
    const latest=live&&live.key===last?.quote?.key?live:rawSamples.at(-1);
    const effective=last?.connected?last.strategy_runtime?.entry_spread_usd:null;
    const threshold=Number.isFinite(effective)?effective:null;
    {
      nameOptions('chart-focus',{forward:view.labels.sell,reverse:view.labels.buy});
      const forward=nativeEntryDistance('forward',latest),backward=nativeEntryDistance('reverse',latest);
      let total=0,count=0;
      const width=Number.isFinite(latest?.entry)&&Number.isFinite(latest?.exit)?latest.exit-latest.entry:null;
      const er={min:Infinity,max:-Infinity},xr={min:Infinity,max:-Infinity};
      for(const row of rawSamples) {
        if(row.valid===false||row.time_ms<rangeStart||row.time_ms>rangeEnd||row.key&&last?.quote?.key&&row.key!==last.quote.key)continue;
        const value=midpoint?(row.entry+row.exit)/2:row[view.field];
        if(Number.isFinite(value)){total+=value;count++;}
        if(Number.isFinite(row.entry)){er.min=Math.min(er.min,row.entry);er.max=Math.max(er.max,row.entry);}
        if(Number.isFinite(row.exit)){xr.min=Math.min(xr.min,row.exit);xr.max=Math.max(xr.max,row.exit);}
      }
      const rangeText=(range,upper)=>Number.isFinite(range.min)?`窗口${upper?'最高 '+range.max.toFixed(3)+' · 最低 '+range.min.toFixed(3):'最低 '+range.min.toFixed(3)+' · 最高 '+range.max.toFixed(3)}`:'窗口暂无有效本机采样';
      el('spread-stats').innerHTML=[
        [view.labels.sell,latest?.entry,forward.detail,forward.reached,rangeText(er,true)],
        [view.labels.buy,latest?.exit,backward.detail,backward.reached,rangeText(xr,false)],
        ['两侧报价差',width,'两腿买卖点差之和，未含佣金'],
        ['窗口'+(midpoint?'中间价差':view.field==='entry'?view.labels.sell:view.labels.buy)+'均值',count?total/count:null,'按已加载的本机有效采样计算；历史参考另列']
      ].map(([label,value,detail,reached,range])=>`<div class="stat" data-reached="${!!reached}"><span>${escape(label)}</span><strong>${Number.isFinite(value)?value.toFixed(3):'—'}</strong><small>${escape(detail)}</small>${range?`<small title="统计当前观察窗口已加载的有效本机可成交采样，按显示前原始样本计算；缩放不改变统计窗口。不含历史收盘参考，不代表完整逐笔极值，也不是建议开仓参数。">${escape(range)}</small>`:''}</div>`).join('');
      const otherTargets=targetMarks.some(x=>x.field!==view.field);
      const {sell,buy,entryFormula,exitFormula}=view.labels;
      text('chart-focus-description',`${midpoint?`下沿 = ${sell}；上沿 = ${buy}。整条带高于上限才满足“${sell}”；整条带低于下限才满足“${buy}”。主线碰线不代表可以开仓；带宽为两腿点差之和，未含佣金。`:view.both?`上限比较“${sell}”，下限比较“${buy}”。`:'当前显示'+view.names[view.field]+'，'+(view.field==='entry'?entryFormula:exitFormula)+'。'} 到价后仍须通过冷却、额度和下单前复查。切换视角仅改变图表，不改变买卖方式。${view.held?'已有持仓：'+(view.held==='reverse'?buy:sell)+'；'+(midpoint?'平仓目标标注了应比较的带边；':'智能单线优先显示平仓报价；')+'平仓目标仅表示价差条件，仍须满足本组收益规则。':''}${!midpoint&&!view.both&&otherTargets?' 本视角不含另一侧平仓目标，可切回智能单线查看。':''}`);
      el('spread-chart').setAttribute?.('aria-label',midpoint?'中间价差与可成交价差带历史图':view.both?`${sell}与${buy}可成交价差对照图`:view.names[view.field]+'可成交价差历史图');
    }
    el('chart-empty').textContent='连接后开始积累可成交价差历史。';
    el('chart-empty').classList.toggle('is-hidden',samples.length>0||referenceLines.length>0);
    const referenceStats=referenceHistory?.stats;
    const intervalLabel=referenceHistory?.period==='H1'?'1 小时收盘价':referenceHistory?.period?referenceHistory.period.slice(1)+' 分钟收盘价':'';
    const referenceMessage=[historyWarning,referenceHistory?.message].filter(Boolean).join(' ')||
      (last?.connected?'等待历史参考请求…':'连接后自动检查并补取历史参考。');
    text('chart-reference-status',referenceMessage+(referenceStats?` ${intervalLabel} · ${referenceStats.count} 根已配对 K 线 · 覆盖 ${dateTime(referenceHistory.coverage_start)} 至 ${dateTime(referenceHistory.coverage_end)}。`:'')+
      (referenceHistory?.source?` 来源：${referenceHistory.source}。`:'')+
      (referenceHistory?.fx&&referenceHistory.source?.includes('汇率')?` 使用当前参考汇率 ${referenceHistory.fx}，未还原历史汇率。`:'')+
      (referenceHistory?.cache_warning?' '+referenceHistory.cache_warning:''),Boolean(historyWarning)||referenceHistory?.state==='error'||Boolean(referenceHistory?.cache_warning));
    el('chart-reference-stats').textContent=referenceStats?`历史收盘参考区间：${n(referenceStats.minimum)} ～ ${n(referenceStats.maximum)} · 中位数 ${n(referenceStats.median)} · 中间 80% 区间 ${n(referenceStats.p10)} ～ ${n(referenceStats.p90)}。仅基于已配对采样，不代表真实最高／最低或可成交范围，不含手续费及收益。`:'';
    el('chart-coverage').textContent=samples.length?`本机可成交价差 ${samples.length.toLocaleString('zh-CN')} 个绘图点 · ${new Date(samples[0].time_ms).toLocaleString()} 至 ${new Date(samples.at(-1).time_ms).toLocaleString()} · 高频记录保留 24 小时，更早按分钟归档保留 30 天；历史保存在本机数据目录。`:'尚无本机历史；连接后开始记录真实 Bid/Ask 可成交价差，历史会保存到本机数据目录。';
    const windowLabel=durationLabel(windowMinutes);
    el('chart-coverage').textContent=`观察窗口：最近 ${windowLabel} · `+el('chart-coverage').textContent+
      (samples.length&&samples[0].time_ms-rangeStart>Math.max(60000,windowMinutes*60000/100)?referenceLines.length?' 所选窗口前段暂无本机记录；紫色点线为取得的历史收盘参考，其余缺失区间保持留空。':' 所选窗口前段暂无本机记录，已留空显示；切换窗口不会补造停机前或断线期间的行情。':'');
    if(replayNote)el('chart-coverage').textContent+=replayNote;
    const runtime=last?.strategy_runtime||{};
    const upperAllowed=view.mode!=='reverse'&&view.held!=='reverse';
    const lowerAllowed=view.mode!=='forward'&&view.held!=='forward';
    const lower=last?.connected?runtime.entry_lower_usd:null;
    const latestUpper=dynamicEnabled&&latest?.reference_ready!==false&&Number.isFinite(Number(latest?.entry_threshold))?Number(latest.entry_threshold):threshold;
    const latestLower=dynamicEnabled&&latest?.reference_ready!==false&&Number.isFinite(Number(latest?.entry_lower_threshold))?Number(latest.entry_lower_threshold):lower;
    const thresholdLine=latestUpper===null||!upperAllowed?[]:[{name:view.labels.sell+' ≥ 上限',yAxis:latestUpper,lineStyle:{color:'#b75e24',width:2,type:'dashed'},label:{show:true,color:'#8a461e',formatter:`${view.labels.sell} ≥ ${latestUpper.toFixed(2)}`}}];
    const lowerLine=lowerAllowed&&Number.isFinite(latestLower)?[{name:view.labels.buy+' ≤ 下限',yAxis:latestLower,lineStyle:{color:'#9462a2',width:2,type:'dashed'},label:{show:true,formatter:`${view.labels.buy} ≤ ${latestLower.toFixed(2)}`}}]:[];
    const dynamicData=(field,transform,show)=>show?lines.map(row=>{
      const ready=row.reference_ready!==false;
      const raw=Number(row[field]);
      return [row.time_ms,ready&&Number.isFinite(raw)?transform(raw):null];
    }):[];
    const dynamicEntryReference=dynamicData('reference_entry',x=>x,showDynamicLines&&(showEntry||midpoint));
    const dynamicEntryThreshold=dynamicData('reference_entry',x=>x+Number(runtime.entry_deviation_usd||0),showDynamicLines&&(showEntry||midpoint));
    const dynamicExitReference=dynamicData('reference_exit',x=>x,showDynamicLines&&(showExit||midpoint));
    const dynamicExitThreshold=dynamicData('reference_exit',x=>x-Number(runtime.entry_deviation_usd||0),showDynamicLines&&(showExit||midpoint));
    const hasDynamicEntry=dynamicEntryReference.some(x=>Number.isFinite(x[1])),hasDynamicExit=dynamicExitReference.some(x=>Number.isFinite(x[1]));
    const entryName=view.names.entry;
    const exitName=view.names.exit;
    const entryMarks=showEntry?[...thresholdLine,...targetMarks.filter(x=>x.field==='entry').map(x=>x.mark)]:[];
    const exitMarks=showExit?[...lowerLine,...targetMarks.filter(x=>x.field==='exit').map(x=>x.mark)]:[];
    const midpointMarks=midpoint?[...thresholdLine.map(m=>({...m,label:{...m.label,formatter:`整条带 ≥ ${latestUpper.toFixed(2)} → ${view.labels.sell}`}})),...lowerLine.map(m=>({...m,label:{...m.label,formatter:`整条带 ≤ ${latestLower.toFixed(2)} → ${view.labels.buy}`}})),...targetMarks.map(x=>({...x.mark,name:x.mark.name+(x.field==='entry'?' · 下沿':' · 上沿')}))]:[];
    const studyLines=window.GoldPairStudy?.series(showEntry||midpoint,showExit||midpoint,rangeStart,rangeEnd)||[];
    const showBand=midpoint||(view.both&&previousLegendSelection?.[entryName]!==false&&previousLegendSelection?.[exitName]!==false);
    const bandRows=showBand?lines.map(x=>{
      const valid=Number.isFinite(x.entry)&&Number.isFinite(x.exit)&&x.exit>=x.entry;
      return {time:x.time_ms,low:valid?x.entry:null,width:valid?x.exit-x.entry:null,middle:valid?(x.entry+x.exit)/2:null};
    }):[];
    const entryData=showEntry||midpoint&&closing==='entry'?lines.map(x=>[x.time_ms,x.entry]):[],exitData=showExit||midpoint&&closing==='exit'?lines.map(x=>[x.time_ms,x.exit]):[];
    const bandLow=bandRows.map(x=>[x.time,x.low]),bandHigh=bandRows.map(x=>[x.time,x.low===null?null:x.low+x.width]);
    const middleData=bandRows.map(x=>[x.time,x.middle]);
    const dynamicNames={entry:`动态参考 · ${view.labels.sell}`,exit:`动态参考 · ${view.labels.buy}`,upper:`动态上限 · ${view.labels.sell}`,lower:`动态下限 · ${view.labels.buy}`};
    const scaleLines=[...studyLines,{name:entryName,data:entryData,marks:entryMarks},{name:exitName,data:exitData,marks:exitMarks},
      {name:'可成交价差带',data:bandLow},{name:'可成交价差带',data:bandHigh},{name:'中间价差（参考）',data:middleData,marks:midpointMarks},
      {name:dynamicNames.entry,data:dynamicEntryReference},{name:dynamicNames.upper,data:dynamicEntryThreshold},
      {name:dynamicNames.exit,data:dynamicExitReference},{name:dynamicNames.lower,data:dynamicExitThreshold},
      {name:'历史参考（收盘价，点线）',data:referenceLines},{name:'持仓开仓点',data:opened,line:false},{name:'已平仓组的开仓',data:pastEntries,line:false},
      {name:'触线未开仓',data:missed,line:false},{name:'开仓触发／未完成',data:attempted,line:false},{name:'开仓待确认／未配平',data:unconfirmed,line:false},{name:'止盈触发后暂缓',data:deferred,line:false},{name:'平仓记录',data:closed,line:false}];
    const visibleMarks=scaleLines.filter(s=>previousLegendSelection?.[s.name]!==false).flatMap(s=>s.marks||[]).filter(m=>Number.isFinite(m.yAxis));
    const visibleBounds=visibleMarks.map(m=>m.yAxis);
    const zoomScale=zoomed?window.GoldPairQuotes?.chartAxisScale?.(scaleLines,chartView,previousLegendSelection):null;
    const chartNumber=(value,digits=zoomScale?.precision??3)=>{
      if(!Number.isFinite(value))return '—';
      const rounded=Number(value.toFixed(digits));
      return (rounded===0?0:rounded).toLocaleString('zh-CN',{minimumFractionDigits:digits,maximumFractionDigits:digits,useGrouping:false});
    };
    const chartValue=value=>chartNumber(value,Math.max(3,zoomScale?.precision??3));
    const outsideMarks=zoomScale?visibleMarks.filter(m=>m.yAxis<zoomScale.min||m.yAxis>zoomScale.max):[];
    const outsideText=outsideMarks.map(m=>`${m.name} ${chartValue(m.yAxis)}（图外${m.yAxis>zoomScale.max?'上方':'下方'}）`);
    text('chart-scale-status',zoomed?(zoomScale?`纵轴已按当前可见曲线细化，刻度间隔 ${chartNumber(zoomScale.interval)} USD。`+
      (outsideText.length?` ${outsideText.slice(0,3).join('；')}${outsideText.length>3?`；另有 ${outsideText.length-3} 条阈值线在图外`:''}。点击“回到最新”查看全图。`:''):
      '当前放大区间暂无可见曲线数据；可缩小查看。'):'放大时间区间后，纵轴范围和刻度会随可见曲线调整；点击“回到最新”恢复全图。');
    if(el('chart-scale-status'))el('chart-scale-status').title=outsideText.join('；');
    const axisBound=(extent,minimum)=>{
      if(zoomed)return zoomScale?(minimum?zoomScale.min:zoomScale.max):(minimum?0:1);
      const values=[extent.min,extent.max,...visibleBounds].filter(Number.isFinite);
      if(!values.length)return undefined;
      const low=Math.min(...values),high=Math.max(...values),padding=Math.max(.1,high-low)*.08;
      return minimum?low-padding:high+padding;
    };
    const lookup=new Map(lines.map(x=>[x.time_ms,x]));
    const tooltip={trigger:'axis',confine:true,transitionDuration:0,valueFormatter:chartValue};
    tooltip.formatter=params=>{
      const items=Array.isArray(params)?params:[params],point=items.find(p=>p.seriesId==='midpoint'||p.seriesId==='entry'||p.seriesId==='exit')||items[0];
      if(!point)return '';
      const at=point.value?.[0],sample=lookup.get(at),value=chartValue;
      if(!sample||!Number.isFinite(sample.entry)&&!Number.isFinite(sample.exit))return escape(dateTime(at))+'<br>'+items.map(p=>escape(p.seriesName)+'：'+escape(value(p.value?.[1]))).join('<br>');
      const upper=dynamicEnabled&&sample.reference_ready!==false&&Number.isFinite(Number(sample.entry_threshold))?Number(sample.entry_threshold):last?.connected?last.strategy_runtime?.entry_spread_usd:null;
      const lower=dynamicEnabled&&sample.reference_ready!==false&&Number.isFinite(Number(sample.entry_lower_threshold))?Number(sample.entry_lower_threshold):last?.connected?last.strategy_runtime?.entry_lower_usd:null;
      const condition=(number,bound,sign)=>Number.isFinite(number)&&Number.isFinite(bound)?` · ${sign} ${value(bound)}：${(sign==='≥'?number>=bound:number<=bound)?'已到价':'未达到'}`:'';
      return escape(dateTime(at))+(midpoint?'<br>中间价差（参考）：'+value(Number.isFinite(sample.entry)&&Number.isFinite(sample.exit)?(sample.entry+sample.exit)/2:null):'')+'<br>'+(midpoint?'下沿 · ':'')+escape(view.names.entry)+'：'+value(sample.entry)+(upperAllowed?condition(sample.entry,upper,'≥'):'')+
        '<br>'+(midpoint?'上沿 · ':'')+escape(view.names.exit)+'：'+value(sample.exit)+(lowerAllowed?condition(sample.exit,lower,'≤'):'')+
        '<br>两侧报价差：'+value(Number.isFinite(sample.entry)&&Number.isFinite(sample.exit)?sample.exit-sample.entry:null)+
        '<br>仅表示当时报价条件；是否开仓还需模式、持仓及风控校验。';
    };
    const originalTooltip=tooltip.formatter;
    tooltip.formatter=params=>{
      const items=Array.isArray(params)?params:[params],point=items[0];
      if(!point)return '';
      const at=Number(point.axisValue??point.value?.[0]);
      let body=originalTooltip?originalTooltip(params):escape(dateTime(at))+'<br>'+items.map(p=>
        escape(p.seriesName)+'：'+chartValue(p.value?.[1])).join('<br>');
      for(const p of items)if(['open','past-open','close','open-attempt','open-unconfirmed','missed-touch','exit-deferred'].includes(p.seriesId)&&p.data?.detail)
        body+='<br>'+escape(p.data.name)+'：'+escape(p.data.detail);
      const gap=gaps.find(g=>(g.reason==='本机采样缺失'?g.start<at:g.start<=at)&&(at<g.end||(g.open&&at===g.end)));
      if(!gap)return body;
      return body+'<br>区间内存在：'+escape(gap.quote_health?quoteHealthText(gap.quote_health):gap.reason)+
        (Number.isFinite(gap.quote_health?.checked_ms)?'<br>最近无效采样：'+escape(dateTime(gap.quote_health.checked_ms)):'');
    };
    const dynamicLegendNames=[...(hasDynamicEntry?[dynamicNames.entry,dynamicNames.upper]:[]),...(hasDynamicExit?[dynamicNames.exit,dynamicNames.lower]:[])];
    const legendNames=[...(midpoint?['中间价差（参考）','可成交价差带']:[]),...(showEntry?[entryName]:[]),...(showExit?[exitName]:[]),...dynamicLegendNames,...studyLines.map(x=>x.name),...(referenceLines.length?['历史参考（收盘价，点线）']:[]),...(opened.length?['持仓开仓点']:[]),...(pastEntries.length?['已平仓组的开仓']:[]),...(missed.length?['触线未开仓']:[]),...(attempted.length?['开仓触发／未完成']:[]),...(unconfirmed.length?['开仓待确认／未配平']:[]),...(deferred.length?['止盈触发后暂缓']:[]),...(closed.length?['平仓记录']:[])];
    if(midpoint&&closing)legendNames.unshift(view.names[closing]);
    const legend={top:5,type:'scroll',data:legendNames.map(name=>name==='可成交价差带'?{name,icon:'roundRect',itemStyle:{color:'#cbdfe9',opacity:1},lineStyle:{opacity:0}}:name)};
    // notMerge rebuilds the legend on every tick. Anchor by name because
    // position and reference items can be inserted before the visible page.
    if(previousLegend?.scrollDataIndex>0){
      const anchor=previousLegend.data?.[previousLegend.scrollDataIndex];
      legend.scrollDataIndex=Math.max(0,legendNames.indexOf(anchor?.name??anchor));
    }
    const emphasized=view.both&&hoverEntry?hoverEntry:closing;
    const stroke=(field,type)=>({width:emphasized===field?3:2,opacity:emphasized&&emphasized!==field ? .45 : 1,type:emphasized===field?'solid':type});
    if(previousLegendSelection&&typeof previousLegendSelection==='object')legend.selected={...previousLegendSelection};
    const yAxis={type:'value',scale:true,name:isNative(last)?'价差（点）':'价差 USD/盎司',
      min:v=>axisBound(v,true),max:v=>axisBound(v,false),
      ...(zoomScale?{interval:zoomScale.interval,axisLabel:{formatter:v=>chartNumber(v)}}:{axisLabel:{formatter:n,hideOverlap:true}})};
    chartTooltipPending=Boolean(chartHover);
    chart.setOption({animation:false,legend,tooltip,grid:{left:75,right:25,top:70,bottom:80,containLabel:true},xAxis:{type:'time',min:rangeStart,max:rangeEnd,minInterval:1000,axisPointer:{label:{formatter:params=>dateTime(params.value)}}},yAxis,dataZoom:[{type:'inside',filterMode:'none',minValueSpan:1000,start,end},{type:'slider',filterMode:'none',minValueSpan:1000,bottom:15,start,end}],series:[
      {id:'entry',name:entryName,type:'line',showSymbol:false,connectNulls:false,data:entryData,itemStyle:{color:'#246b92'},lineStyle:stroke('entry','solid'),z:closing==='entry'?5:2,markArea:{silent:true,itemStyle:{color:'rgba(36,107,146,.07)'},data:[...(!isNative(last)&&showEntry&&upperAllowed&&threshold!==null?[[{name:'开仓触发区',yAxis:threshold},{yAxis:Infinity}]]:[]),...(showEntry?missing:[])]},markLine:{symbol:'none',silent:true,data:entryMarks,label:{formatter:'{b}: {c}',position:'insideEndTop'}}},
      {id:'exit',name:exitName,type:'line',showSymbol:false,connectNulls:false,data:exitData,itemStyle:{color:'#247b68'},lineStyle:stroke('exit',!view.both?'solid':'dashed'),z:closing==='exit'?5:2,markArea:{silent:true,data:!showEntry&&!midpoint?missing:[]},markLine:{symbol:'none',silent:true,data:exitMarks,label:{formatter:'{b}: {c}',position:'insideEndTop'}}},
      ...studyLines,
      ...(showBand?[
      {id:'band-base',name:'可成交价差带',type:'line',stack:'executable-band',stackStrategy:'all',showSymbol:false,connectNulls:false,silent:true,data:bandLow,lineStyle:{opacity:0},itemStyle:{color:'#246b92',opacity:0},tooltip:{show:false},z:1},
      {id:'band-width',name:'可成交价差带',type:'line',stack:'executable-band',stackStrategy:'all',showSymbol:false,connectNulls:false,silent:true,data:bandRows.map(x=>[x.time,x.width]),lineStyle:{opacity:0},itemStyle:{color:'#246b92'},areaStyle:{color:midpoint?'rgba(36,107,146,.16)':'rgba(36,107,146,.07)',origin:'auto'},tooltip:{show:false},z:1}
      ]:[]),
      ...(midpoint?[
      {id:'midpoint',name:'中间价差（参考）',type:'line',showSymbol:false,connectNulls:false,data:middleData,itemStyle:{color:'#246b92'},lineStyle:{width:closing?1:2,opacity:closing ? .45 : 1},markArea:{silent:true,data:midpoint?missing:[]},markLine:{symbol:'none',silent:true,data:midpointMarks,label:{formatter:'{b}: {c}',position:'insideEndTop'}},z:3}
      ]:[]),
      {id:'dynamic-entry-reference',name:dynamicNames.entry,type:'line',showSymbol:false,connectNulls:false,data:dynamicEntryReference,itemStyle:{color:'#c48b2b'},lineStyle:{width:1.5,type:'solid'},z:2},
      {id:'dynamic-entry-threshold',name:dynamicNames.upper,type:'line',showSymbol:false,connectNulls:false,data:dynamicEntryThreshold,itemStyle:{color:'#b75e24'},lineStyle:{width:1.5,type:'dashed'},z:2},
      {id:'dynamic-exit-reference',name:dynamicNames.exit,type:'line',showSymbol:false,connectNulls:false,data:dynamicExitReference,itemStyle:{color:'#8063a8'},lineStyle:{width:1.5,type:'solid'},z:2},
      {id:'dynamic-exit-threshold',name:dynamicNames.lower,type:'line',showSymbol:false,connectNulls:false,data:dynamicExitThreshold,itemStyle:{color:'#9462a2'},lineStyle:{width:1.5,type:'dashed'},z:2},
      {id:'reference',name:'历史参考（收盘价，点线）',type:'line',showSymbol:false,connectNulls:false,data:referenceLines,itemStyle:{color:'#8063a8'},lineStyle:{width:1.5,type:'dotted'},z:1},
      ...(singleReferences.length?[{id:'reference-single',name:'历史参考（收盘价，点线）',type:'scatter',symbolSize:5,
        silent:true,tooltip:{show:false},data:singleReferences,itemStyle:{color:'#8063a8'}}]:[]),
      {id:'open',name:'持仓开仓点',type:'scatter',symbol:'triangle',symbolSize:16,z:9,itemStyle:{color:'#a86408',opacity:1,borderColor:'#fff',borderWidth:1.5},data:opened,tooltip:tradeTooltip},
      {id:'past-open',name:'已平仓组的开仓',type:'scatter',symbol:'circle',symbolSize:9,z:6,itemStyle:{color:'#66758a',borderColor:'#fff',borderWidth:1},data:pastEntries,tooltip:tradeTooltip},
      {id:'missed-touch',name:'触线未开仓',type:'scatter',symbol:'circle',symbolSize:9,itemStyle:{color:'#d99a22',borderColor:'#fff',borderWidth:1},data:missed},
      {id:'open-attempt',name:'开仓触发／未完成',type:'scatter',symbol:'emptyCircle',symbolSize:12,itemStyle:{color:'#be4040'},data:attempted},
      {id:'open-unconfirmed',name:'开仓待确认／未配平',type:'scatter',symbol:'emptyRect',symbolSize:12,itemStyle:{color:'#c48b2b'},data:unconfirmed},
      {id:'exit-deferred',name:'止盈触发后暂缓',type:'scatter',symbol:'triangle',symbolRotate:180,symbolSize:14,z:6,itemStyle:{color:'#e77314',borderColor:'#fff',borderWidth:1},data:deferred,
        tooltip:{trigger:'item',confine:true,formatter:p=>escape(dateTime(p.value[0]))+'<br>止盈触发后暂缓 '+escape(p.data.name)+'<br>'+escape(p.data.detail).split(' · ').join('<br>')}},
      {id:'close',name:'平仓记录',type:'scatter',symbol:'diamond',symbolSize:11,z:7,itemStyle:{color:'#2862a6'},data:closed,tooltip:tradeTooltip}
    ]},{notMerge:true,lazyUpdate:true});
  }
  async function status(withChart=true) {
    if(document.hidden||statusBusy)return;
    statusBusy=true;
    try {
      const r=await request('/api/trading/status');
      if(document.hidden||(window.goldPairUiBusy&&!busy)) return;
      render(r);
      // Keep the last chart visible when disconnected, but do not keep
      // re-fetching it as if live monitoring were still running.
      // Refill archived display samples as the bounded live cache rolls over.
      // This is a read-only local snapshot, independent of platform requests.
      if(withChart && !plotController && (historyDirty || !chart ||
          (r.connected && (!streamReady || Date.now()-historyLoadedAt>=60000)))) await plot();
    } finally { statusBusy=false; }
  }
  async function saveBeforeTrading() {
    const before=typeof revision==='number'?revision:null;
    await saveConfig();
    await window.GoldPairPool?.save();
    if(before!==null&&before!==revision)throw Error('保存期间参数又有修改，请核对当前输入后再次操作。');
  }
  async function connect() {
    await saveBeforeTrading();
    connectionUncertain=false;connectionRequestBusy=true;connectionRequestedAt=Date.now();
    try {
      render(await request('/api/trading/connect',{expected_pair_id:window.GoldPairPairs?.info()?.id||'legacy',api_key:el('trading-api-key').value.trim(),api_secret:el('trading-api-secret').value.trim(),mt5_mcp_token:el('mt5-mcp-token').value.trim()}));
    } catch(error) {
      if(error.requestTimedOut)connectionUncertain=true;
      await status(false).catch(()=>{});
      if(error.requestTimedOut) {
        if(currentConnection(last?.connection_attempt)&&last.connection_attempt.state==='connected'){connectionUncertain=false;return;}
        if(currentConnection(last?.connection_attempt)&&last.connection_attempt.state==='failed')throw Error(last.connection_attempt.message||'双品种连接失败。');
        throw Error('页面等待已超时，后台连接结果尚待确认；请等待状态更新。');
      }
      throw error;
    } finally {connectionRequestBusy=false;}
    await plot();
  }
  async function closeOne(group) { render(await request('/api/trading/close',{group,reason:'用户请求平仓'})); }
  el('trading-connect').onclick=()=>action(connect,'trading-connect','正在检查行情、账户和合约规则…');
  el('trading-reconcile').onclick=()=>action(async()=>{try {render(await request('/api/trading/reconcile',{}));await plot();} catch(error) {await status(false).catch(()=>{});throw error;}},'trading-reconcile','正在核对两边持仓…');
  el('trading-toggle').onclick=()=>action(async()=>{
    if(last?.state?.enabled||pauseBusy)return;
    await saveBeforeTrading();
    render(await request('/api/trading/start',{}));await plot();
  },'trading-toggle','正在启动自动开仓…');
  // Pausing remains available during other UI operations. The backend still
  // serializes state changes with an order already being processed.
  el('trading-pause').onclick=async()=>{
    if(pauseBusy||!last?.connected||!last?.state?.enabled)return;
    pauseBusy=true;actionError='';updateWorkflow();
    try {render(await request('/api/trading/pause',{}));text('trading-result','新开仓已暂停；已有仓位继续管理，已发订单继续核对。');}
    catch(error){actionError='暂停尚未确认：'+error.message;await status(false).catch(()=>{});text('trading-result',actionError,true);}
    finally {pauseBusy=false;updateWorkflow();}
  };
  el('entry').addEventListener('input',updateEntryLabel);
  el('apply-entry').onclick=()=>action(async()=>{
    if(typeof saveQueue!=='undefined')await saveQueue.catch(()=>{});
    render(await request('/api/trading/apply-entry',{entry_spread_usd:el('entry').value,entry_lower_usd:el('entry-lower').value}));
    paintSoon();
  },'apply-entry','正在应用开仓阈值…');
  el('trading-close').onclick=()=>action(async()=>{render(await request('/api/trading/close',{reason:'用户请求全部平仓'}));},'trading-close','正在处理平仓请求…');
  el('trade-control-mode').onchange=()=>{tradeModeDraft=el('trade-control-mode').value;updateWorkflow();};
  el('trade-mode-apply').onclick=()=>action(async()=>{
    const result=await request('/api/trading/control-mode',{control_mode:el('trade-control-mode').value});
    tradeModeDraft=null;el('control-mode').value=result.control_mode||'auto';render(result);
    text('manual-trade-result',`已应用${controlModes[result.control_mode]}；自动开仓保持暂停。`);
  },'trade-mode-apply','正在应用模式…');
  window.GoldPairStudy?.bind(async body=>{
    const updated=await request('/api/trading/study',body);
    if(last?.study?.id===body.id){render(updated);paintSoon();}
  },()=>paintSoon());
  for(const d of ['forward','reverse']){
    const button=el('manual-open-'+d);
    for(const event of ['mouseenter','focus','mouseleave','blur'])button.addEventListener(event,()=>{
      hoverEntry=['mouseenter','focus'].includes(event)?(d==='forward'?'entry':'exit'):null;
      if(el('chart-focus').value==='both')paintSoon();
    });
  }
  for(const direction of ['forward','reverse'])el('manual-open-'+direction).onclick=()=>action(async()=>{
    const confirmStudy=last?.study?.rule?.mode==='confirm';
    if(!manualEntryRequest&&confirmStudy){
      const labels=nativeLabels(),row=last.study[direction];
      if(!row?.matched||!window.confirm((direction==='forward'?labels.sell:labels.buy)+' · 指标边界 '+precise(row.bound)+'，按最新盘口开一组？'))return;
    }
    if(!manualEntryRequest)manualEntryRequest={direction,...(confirmStudy?{study_confirmed:true}:{}),key:last?.quote?.key,edge:last?.pool?.chart_pair,
      request_id:globalThis.crypto?.randomUUID?.()||('manual'+Date.now().toString(36)+Math.random().toString(36).slice(2)),requested_ms:Date.now()};
    try {
      const result=await request('/api/trading/manual-open',manualEntryRequest);
      manualEntryRequest=null;render(result);text('manual-trade-result',result.manual_entry?.message||'手动请求已处理，请查看交易组与回执。');
    } catch(error) {
      if(!error.requestTimedOut&&error.name!=='TypeError')manualEntryRequest=null;
      text('manual-trade-result',`手动开仓：${error.message}`);throw error;
    }
  },'manual-open-'+direction,'正在提交手动双腿开仓…');
  el('chart-manual-close').onclick=()=>action(async()=>{
    const group=el('manual-close-group').value;
    const result=await request('/api/trading/close',{key:last?.quote?.key,...(group&&group!=='all'?{group}:{}),reason:'用户请求图表组合平仓'});
    render(result);text('manual-trade-result',result.message||'平仓请求已记录，等待双腿成交核对。');
  },'chart-manual-close','正在平掉图表组合两腿…');
  async function reloadChart(){
    clearChartHover();
    cancelDetails();replayNote='';
    resetChartZoom=true;chartView=null;referenceHistory=null;historyWarning='';invalidateHistory();
    window.GoldPairStudy?.reference(null);
    if(chart)paintSoon();
    await plot();
  }
  el('chart-reference-enabled').onchange=reloadChart;
  el('chart-focus').onchange=()=>{clearChartHover();resetChartZoom=true;renderClosePreview();drawChart(chartSamples);};
  el('chart-dynamic-lines').onchange=()=>drawChart(chartSamples);
  // Chart reads do not take the trading action lock; a new selection replaces
  // an older in-flight chart request even while a connection check is running.
  const windowLimit=180*1440;
  function durationHint(){
    const unit=Number(el('chart-unit').value);
    el('chart-duration').max=String(windowLimit/unit);
    text('chart-duration-hint',`当前 ${durationLabel(appliedMinutes)} · 最长 180 天，按回车应用`);
  }
  el('chart-window').onchange=()=>{
    const custom=el('chart-window').value==='custom';
    el('chart-custom').hidden=!custom;
    if(custom){durationHint();el('chart-duration').select?.();return;}
    appliedMinutes=chartMinutes();
    el('chart-custom-option').textContent='自定义…';
    return reloadChart();
  };
  el('chart-unit').onchange=durationHint;
  el('chart-apply').onclick=()=>{
    const n=Number(el('chart-duration').value),unit=Number(el('chart-unit').value);
    if(!Number.isSafeInteger(n)||n<1||![1,60,1440].includes(unit)||n*unit>windowLimit){
      text('chart-duration-hint','请填写正整数，最长 180 天。当前窗口未变。',true);return;
    }
    appliedMinutes=n*unit;
    el('chart-custom-option').textContent='自定义 · '+durationLabel(appliedMinutes);
    durationHint();return reloadChart();
  };
  el('chart-duration').onkeydown=event=>{
    if(event.key==='Enter'){event.preventDefault();return el('chart-apply').onclick();}
  };
  el('chart-latest').onclick=reloadChart;
  el('push-setup').onclick=()=>action(async()=>{
    const r=await request('/api/mt5/push/setup',{});
    const settings=`LocalPort=${r.port}\r\nLocalToken=${r.token}\r\n`;
    const bytes=new Uint8Array(2+settings.length*2);bytes[0]=255;bytes[1]=254;
    for(let i=0;i<settings.length;i++){const c=settings.charCodeAt(i);bytes[2+i*2]=c&255;bytes[3+i*2]=c>>8;}
    const url=URL.createObjectURL(new Blob([bytes],{type:'application/octet-stream'}));
    const link=document.createElement('a');link.href=url;link.download='GoldPairQuotes.set';link.click();
    setTimeout(()=>URL.revokeObjectURL(url),10000);
    const asset=r.binary||r.source;
    const charts=window.GoldPairPool?.enabled()?'分别挂到终端池各个账户的已配置黄金图表，在每处“输入”中载入同一个 .set 文件；程序按账号、服务器和品种区分报价':window.GoldPairPairs?.info()?.type==='mt5_mt5'?'分别挂到品种 A 和品种 B 的两个图表，两处均在“输入”中载入同一个 .set 文件':'挂到当前黄金图表，在“输入”中载入刚下载的 .set 文件';
    el('push-result').innerHTML=`本机接收器已启动（127.0.0.1:${Number(r.port)}），参数文件已下载。<a href="${escape(asset)}" download>下载${r.binary?'已编译 EA':'EA 源码'}</a>。将 EA 放入 MT5 数据目录的 MQL5/Experts，${charts}。`;
  },'push-setup','正在准备 EA 接收器和本机参数…');
  window.addEventListener('offline',()=>{stream?.close();stream=null;streamReady=false;streamLabel();});
  window.addEventListener('online',startStream);
  function suspendPage(){
    clearChartHover();
    pnlHistory?.series.forEach(points=>{if(points.length&&points.at(-1)[1]!==null)points.push([Date.now(),null]);});
    stream?.close();stream=null;streamReady=false;
    cancelDetails();
    flushQuotes();
    if(resumeFrom===null&&last?.quote?.key){
      const now=Date.now();
      resumeFrom=Math.max(windowStart(),Math.min(now-1000,chartSamples.at(-1)?.time_ms??last.quote.time_ms??now));
    }
    invalidateHistory();
    clearTimeout(paintTimer);window.cancelAnimationFrame?.(paintFrame);
    paintPending=false;paintTimer=null;paintFrame=null;
    ++plotGeneration;plotController?.abort();plotController=null;
  }
  document.addEventListener?.('visibilitychange',()=>{
    if(document.hidden){suspendPage();return;}
    // A new stream sends the latest quote and requests one history refresh.
    // No trading start/pause/close request is sent by visibility changes.
    chart?.resize?.();startStream();
    status(false).catch(error=>text('trading-result',error.message,true));
  });
  window.addEventListener('pagehide',suspendPage);
  window.addEventListener('pageshow',()=>{if(!document.hidden)startStream();});
  window.addEventListener('beforeunload',suspendPage);
  window.addEventListener('resize',()=>{clearChartHover();chart?.resize();pnlChart?.resize();});
  if(typeof ResizeObserver==='function') {
    const resizeObserver=new ResizeObserver(()=>chart?.resize());
    resizeObserver.observe(el('spread-chart'));
    const trendObserver=new ResizeObserver(()=>{if(el('position-trend').open&&!el('position-trend').hidden)pnlChart?.resize();});
    trendObserver.observe(el('position-trend-chart'));
    window.addEventListener('pagehide',()=>trendObserver.disconnect());
    window.addEventListener('pagehide',()=>resizeObserver.disconnect());
  }
  window.addEventListener('gold-pair-chart-changed',async()=>{await status(false);await plot();});
  window.addEventListener('gold-workspace-changed',()=>{
    clearChartHover();
    chart?.resize();paintSoon();
    if((historyDirty||!chart)&&!el('view-trading')?.hidden)plot().catch(error=>text('trading-result',error.message,true));
  });
  window.addEventListener('gold-form-changed',updateWorkflow);
  window.addEventListener('gold-config-saved',()=>status(false).catch(()=>{}));
  window.addEventListener('gold-config-ready',updateWorkflow);
  window.addEventListener('gold-busy-changed',updateWorkflow);
  setTimeout(()=>status().then(startStream).catch(error=>text('trading-result',error.message,true)),400);
  timer=setInterval(()=>{if(!document.hidden&&(connectionRequestBusy||!busy&&!window.goldPairUiBusy))status(!connectionRequestBusy).catch(error=>text('trading-result',error.message,true));},3000);
  setInterval(()=>{if(!document.hidden){
    renderRisk();renderPositionFreshness();
    if(last?.connected&&!el('view-trading')?.hidden){
      streamLabel();renderChecks(currentQuote());
      if(!busy&&!window.goldPairUiBusy){
        const hadPosition=position;
        if(!freshPair(currentQuote())||currentQuoteWait()||!freshPreview(currentQuote()))renderManualControls(pendingControls||last.config_pending||Boolean(connectionConfigNotice()));
        else renderClosePreview();
        if(hadPosition&&!position||el('chart-focus').value==='profit'&&Date.now()-lastPaintAt>=1000)paintSoon();
        if(!freshPair(currentQuote())||currentQuoteWait()||last.pair?.exchange==='lighter'&&!recentBookPreview(currentQuote()))renderRoundTrip(nativeChartView(),Date.now());
      }
    }
  }},1000);
})();
