const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

function manualSnapshot(mode='manual_entry',now=Date.now()) {
 const pair={type:'exchange_mt5',exchange:'lighter',short_symbol:'XAU',long_symbol:'XAUUSD'};
 return {connected:true,pair,control_mode:mode,plan:{lots:.01,qty:1,contract:100},
  quote:{key:'light-pair',pair,time_ms:now,binance:{bid:90,ask:90.1,time_ms:now},mt5:{bid:99.9,ask:100,time_ms:now},entry:-10,exit:-9.8},
  strategy_runtime:{control_mode:mode,direction_mode:'auto',entry_spread_usd:2,entry_lower_usd:-2,max_quote_age_ms:3000},
  capabilities:{mode:'paper',reconciled:true},state:{enabled:false,recovery:false,groups:[],orders:[]}};
}

test('old unresolved order shows the blocking group and scheduled lookup without claiming an empty fill',async()=>{
 const snapshot=manualSnapshot(),now=snapshot.quote.time_ms;
 snapshot.state.recovery=true;snapshot.capabilities.reconciled=false;
 snapshot.state.groups=[{id:'old-group',key:'light-pair',status:'unwinding',mode:'live',pair:snapshot.pair,
   parameters:{},costs:{},valuation:{remaining:{binance:0,mt5:0}}}];
 snapshot.state.orders=[{id:'old-order',group:'old-group',leg:'binance',action:'open',symbol:'XAU',
   requested:1,created_ms:now-3*86400000,result:{status:'unknown',qty:0,price:0,error_code:'ORDER_LOOKUP_EMPTY'},
   reconcile:{background:true,attempts:259,interval_ms:60000,next_ms:now+60000}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const html=f.el('orders').innerHTML;
 assert.match(html,/旧单后台核对/);assert.match(html,/old-group/);
 const details=[...html.matchAll(/data-record-hint="([^"]*)"/g)].map(x=>x[1]).join(' ');
 assert.match(html+details,/259/);assert.match(html+details,/60 秒/);
 assert.match(html+details,/尚未查到原订单/);
 assert.doesNotMatch(html,/>未成交</);
 assert.equal(f.el('trading-toggle').disabled,true);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('control mode is explicitly applied and switching never starts automatic entry',async()=>{
 let snapshot=manualSnapshot('auto');
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/control-mode':body=>{
  // Keep the response on the fixture clock; loading scripts can be slow on CI.
  snapshot=manualSnapshot(body.control_mode,f.now());return snapshot;
 }});await f.refresh();
 f.el('trade-control-mode').value='manual';f.el('trade-control-mode').onchange();
 assert.match(f.el('trade-mode-apply').textContent,/未应用/);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,0);
 await f.el('trade-mode-apply').onclick();
 assert.match(f.el('trade-mode-status').textContent,/当前生效：全手动/);
 assert.match(f.el('trade-mode-status').textContent,/止盈、止损和超时退出已关闭/);
 assert.equal(f.el('trading-toggle').disabled,true);
 assert.equal(f.el('manual-open-reverse').disabled,false);
 assert.match(f.el('manual-open-reverse').textContent,/买 Lighter XAU.*卖 MT5 XAUUSD/);
 assert.equal(f.calls.filter(c=>c.url==='/api/trading/start').length,0);
});

test('automatic lookup and flat-check progress never asks for manual queries or sends a request',async()=>{
 const snapshot=manualSnapshot();snapshot.capabilities={mode:'live',reconciled:false};snapshot.state.recovery=true;
 snapshot.state.groups=[{id:'old',status:'unwinding',mode:'live',pair:snapshot.pair,parameters:{},costs:{}}];
 snapshot.state.orders=[{id:'request',group:'old',leg:'binance',action:'open',result:{status:'unknown',qty:0,price:0}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});
 snapshot.external_close_status={message:'已通过旧核验，等待确认归档',time_ms:Date.now()};
 for(const [state,label] of [['checking_history','自动查历史'],['waiting_budget','等待查询额度'],['checking_positions','空仓复核 1/2'],['retrying','自动核验重试']]) {
  snapshot.flat_recovery={eligible:false,group:'old',state,checks:1,message:'后台自动处理，无需手动查询'};
  await f.refresh();assert.match(f.el('groups').innerHTML,new RegExp(label));
  assert.doesNotMatch(f.el('groups').innerHTML,/data-archive-flat|data-close=|请求核对后平仓|已无待平数量/);
  assert.equal(f.el('trading-close').disabled,true);
  assert.equal(f.el('live-groups').textContent,'待核对');
  assert.match(f.el('records-position-check').textContent,/后台自动处理/);
  assert.doesNotMatch(f.el('trading-result').textContent,/已通过旧核验/);
 }
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('flat archive needs a fresh preview and user confirmation and never starts trading',async()=>{
 const snapshot=manualSnapshot();snapshot.capabilities={mode:'live',reconciled:false};snapshot.state.recovery=true;
 snapshot.flat_recovery={eligible:true,group:'old-group'};
 snapshot.state.groups=[{id:'old-group',key:'light-pair',status:'unwinding',mode:'live',pair:snapshot.pair,
   parameters:{},costs:{},valuation:{remaining:{binance:0,mt5:0}}}];
 snapshot.state.orders=[{id:'old-order',group:'old-group',leg:'binance',action:'open',requested:1,
   result:{status:'unknown',qty:0,price:0}}];
 let confirmedMessage='';
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/recovery-flat/preview':body=>{
   assert.equal(body.group,'old-group');return {preview_id:'proof',message:'历史成交仍未确认；是否归档？'};
  },confirm:message=>{confirmedMessage=message;return true;},
  '/api/trading/recovery-flat/confirm':body=>{
   assert.equal(body.preview_id,'proof');
   Object.assign(snapshot,{flat_recovery:{eligible:false},state:{...snapshot.state,recovery:false,
    groups:[{...snapshot.state.groups[0],status:'closed',flat_archive:{checked_ms:Date.now()},valuation:{net:999}}]},
    message:'请点击持仓对账，通过后手动启动'});return snapshot;
  }});
 await f.refresh();assert.match(f.el('groups').innerHTML,/确认归档旧记录/);
 assert.doesNotMatch(f.el('groups').innerHTML,/data-close=|请求核对后平仓/);
 assert.equal(f.el('live-groups').textContent,'空仓已复核');
 assert.equal(f.calls.filter(c=>c.method==='POST').length,0);
 await f.el('groups').querySelectorAll('[data-archive-flat]')[0].onclick();
 assert.match(confirmedMessage,/历史成交仍未确认/);
 assert.match(f.el('groups').innerHTML,/空仓已归档 · 历史待查/);
 assert.match(f.el('groups').innerHTML,/历史收益及费用待查，未计入统计/);
 assert.match(f.el('orders').innerHTML,/历史待查 · 空仓已归档/);
 assert.doesNotMatch(f.el('pnl-stats').innerHTML,/999/);
 assert.match(f.el('pnl-stats').innerHTML,/历史收益未计入/);
 assert.match(f.el('records-feedback').textContent,/持仓对账/);
 assert.equal(f.el('trading-toggle').disabled,true);
 assert.deepEqual(f.calls.filter(c=>c.method==='POST').map(c=>c.url),[
  '/api/trading/recovery-flat/preview','/api/trading/recovery-flat/confirm']);
 snapshot.control_mode='auto';snapshot.capabilities.reconciled=true;await f.refresh();
 assert.equal(f.el('trading-toggle').disabled,false);
 assert.equal(snapshot.state.orders[0].result.status,'unknown');
});

test('canceling an empty-position archive preserves the original unresolved group',async()=>{
 const snapshot=manualSnapshot();snapshot.flat_recovery={eligible:true,group:'old'};
 snapshot.state.groups=[{id:'old',status:'unwinding',mode:'live',pair:snapshot.pair,parameters:{},costs:{}}];
 snapshot.state.orders=[{id:'request',group:'old',leg:'binance',action:'open',result:{status:'unknown',qty:0,price:0}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,confirm:()=>false,
  '/api/trading/recovery-flat/preview':()=>({preview_id:'proof',message:'确认？'})});
 await f.refresh();await f.el('groups').querySelectorAll('[data-archive-flat]')[0].onclick();
 assert.deepEqual(f.calls.filter(c=>c.method==='POST').map(c=>c.url),['/api/trading/recovery-flat/preview']);
 assert.match(f.el('groups').innerHTML,/成交待确认/);
});

test('manual entry sends selected platforms key and direction without arming automatic entry',async()=>{
 const snapshot=manualSnapshot();let body;
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/manual-open':value=>{
  body=value;return {...snapshot,manual_entry:{state:'submitted',message:'已提交原订单'}};
 }});await f.refresh();await f.el('manual-open-reverse').onclick();
 assert.equal(body.key,'light-pair');assert.equal(body.direction,'reverse');
 assert.match(f.el('manual-open-reverse').textContent,/负价差靠近 0/);
 assert.match(f.el('manual-open-forward').textContent,/负价差远离 0/);
 assert.ok(body.request_id.length>=16);assert.ok(body.requested_ms>0);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,1);
 assert.match(f.el('manual-trade-result').textContent,/原订单/);
});

test('GC buy opens long spread, locks the opposing entry and keeps historical fills distinct',async()=>{
 const s=manualSnapshot(),q=s.quote,now=q.time_ms;
 const pair=s.pair=q.pair={type:'mt5_mt5',short_symbol:'GC',long_symbol:'XAUUSD.s'};
 const leg_contracts={binance:100,mt5:100};s.plan={lots:.04,qty:.04,leg_contracts};
 Object.assign(q,{entry:13.73,exit:14.30});Object.assign(q.binance,{bid:4014,ask:4014.30});Object.assign(q.mt5,{bid:4000,ask:4000.27});
 const group={key:q.key,pair,id:'GC-buy',direction:'reverse',status:'open',entry:-14.30,entry_signal:-14.28,
   opened_ms:now-500,execution_open:{confirmed_ms:now-300},leg_contracts,lots:.04,qty:.04,costs:{},
   parameters:{target_mode:'contraction',take_contraction_usd:.6},valuation:{net:-2.88,remaining:{binance:.04,mt5:.04}}};
 const f=pageFixture(false,{'/api/trading/status':()=>s,'/api/trading/chart?minutes=60':()=>({samples:[{...q,time_ms:now-3000},q]}),
  '/api/trading/manual-open':body=>{
   assert.equal(body.direction,'reverse');
   s.state.groups=[group,{...group,id:'old',status:'closed',entry:-14.09,opened_ms:now-2100,execution_open:{confirmed_ms:now-2000},closed_ms:now-1200}];
   return s;
  }});
 f.el('chart-window').value='60';f.el('chart-focus').value='both';await f.refresh();
 const sell=f.el('manual-open-forward'),buy=f.el('manual-open-reverse');
 assert.match(sell.textContent,/卖 GC.*买 XAUUSD.s\s+↓ 价差下降有利 · 正价差靠近 0/);
 assert.match(buy.textContent,/买 GC.*卖 XAUUSD.s\s+↑ 价差上升有利 · 正价差远离 0/);
 assert.doesNotMatch(f.el('manual-hint-reverse').textContent,/靠近|更近/);
 await buy.onclick();await f.refresh();
 assert.equal(sell.disabled,true);assert.match(sell.textContent,/已有相反持仓/);
 assert.equal(buy.disabled,false);assert.match(buy.textContent,/加仓 · 买 GC/);
 assert.match(f.el('position-side').textContent,/持仓：买 GC.*价差上升有利\s+平仓看下沿/);
 assert.match(f.el('position-levels').textContent,/当前平仓价差 13.73\s+开仓价差 14.3\s+保本约 14.45 · 再升 0.72/);
 const series=id=>f.charts.at(-1).series.find(x=>x.id===id);
 const point=series('open').data[0];assert.deepEqual(Array.from(point.value),[now-300,14.3]);
 assert.equal(point.symbolRotate,0);assert.match(point.label.formatter,/持仓 14.3/);
 assert.match(series('open').tooltip.formatter({data:point,value:point.value}),/#GC-buy.*买 GC.*实际开仓价差 14.3.*触发价差 14.28/);
 assert.equal(series('past-open').data[0].value[1],14.09);
 assert.equal(series('close').data[0].value[1],13.73);assert.match(series('close').data[0].detail,/附近报价参考/);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,1);
});

test('manual entry preview shows signed VWAP capacity and timeout risk without sending requests',async()=>{
 const snapshot=manualSnapshot();snapshot.manual_entry_preview={key:'light-pair',checked_ms:Date.now(),quote_valid:true,
  max_slippage_usd:.5,max_unhedged_ms:1500,last_confirmation_ms:6000,window_risk:true,
  rows:[{direction:'forward',state:'ready',quote_spread:-19.428,estimated_spread:-19.496,worst_spread:-20,
    allowed_qty:1.75,required_qty:1,depth:{levels:2}}]};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const html=f.el('manual-entry-preview').innerHTML;
 assert.match(html,/报价价差 -19\.428.*吃单均价差 -19\.496/);
 assert.match(html,/可用 1\.750.*需要 1\.000.*吃 2 档/);
 assert.match(html,/6000\.000 ms.*1500 ms.*保护性撤回/);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,0);
 snapshot.quote_wait={time_ms:Date.now(),key:'light-pair'};await f.refresh();
 assert.doesNotMatch(f.el('manual-entry-preview').innerHTML,/报价价差 -19/);
 assert.match(f.el('manual-entry-preview').innerHTML,/等待新鲜报价/);
});

test('manual preview distinguishes normal recovery total window and locked completion decision',async()=>{
 const snapshot=manualSnapshot();snapshot.manual_entry_preview={key:'light-pair',checked_ms:Date.now(),quote_valid:true,
  max_slippage_usd:.5,max_unhedged_ms:1500,entry_completion_enabled:true,entry_recovery_ms:5000,
  entry_total_window_ms:6500,entry_completion_slippage_usd:.2,last_confirmation_ms:6000,window_risk:false,
  rows:[{direction:'forward',state:'quote_only',quote_spread:-10}]};
 snapshot.state.groups=[{id:'complete-g',key:'light-pair',status:'open',mode:'live',qty:1,lots:.01,contract:100,pair:snapshot.pair,
  parameters:{entry_completion_enabled:true,entry_recovery_ms:5000,entry_completion_slippage_usd:.2,max_unhedged_ms:1500},costs:{},
  entry_completion:{code:'COMPLETION_READY',signal_spread:-10,minimum_spread:-10.2,estimated_spread:-10.1,remaining_ms:500},
  valuation:{remaining:{binance:1,mt5:1},net:0}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('manual-entry-preview').innerHTML,/正常确认 1500.*补齐宽限 5000.*总窗口 6500/);
 assert.doesNotMatch(f.el('manual-entry-preview').innerHTML,/可能再次保护性撤回/);
 assert.match(f.el('groups').innerHTML,/补齐检查通过.*触发 -10.*允许下限 -10\.2.*预计配对 -10\.1/);
 snapshot.manual_entry_preview.window_risk=true;snapshot.manual_entry_preview.last_confirmation_ms=7000;await f.refresh();
 assert.match(f.el('manual-entry-preview').innerHTML,/7000\.000 ms.*6500 ms 总补齐窗口/);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,0);
});

test('retry after a manual request timeout keeps its id rather than submitting a new click',async()=>{
 const snapshot=manualSnapshot(),bodies=[];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/manual-open':body=>{
  bodies.push(body);if(bodies.length===1){const e=Error('结果待确认');e.requestTimedOut=true;throw e;}
  return {...snapshot,manual_entry:{state:'submitted'}};
 }});await f.refresh();await f.el('manual-open-forward').onclick();
 assert.match(f.el('manual-entry-status').textContent,/原请求/);
 await f.el('manual-open-forward').onclick();
 assert.equal(bodies.length,2);assert.equal(bodies[0].request_id,bodies[1].request_id);
});

test('chart close carries its pair key and remains available in automatic mode',async()=>{
 const snapshot=manualSnapshot('auto');
 snapshot.state.groups=[{id:'shown',status:'open',key:'light-pair',pair:snapshot.pair,parameters:{},costs:{},valuation:{remaining:{binance:1,mt5:1}}}];
 let body;const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/close':value=>{body=value;return snapshot;}});
 await f.refresh();assert.equal(f.el('chart-manual-close').disabled,false);
 assert.equal(f.el('manual-open-forward').disabled,true);
 f.el('manual-close-group').value='shown';await f.el('chart-manual-close').onclick();
 assert.equal(body.key,'light-pair');assert.equal(body.group,'shown');
});

test('Lighter close capacity and pending funding stay explicit beside manual close',async()=>{
 const group={id:'g-funding',status:'open',mode:'live',qty:1,lots:.01,contract:100,
   pair:{type:'exchange_mt5',exchange:'lighter'},parameters:{},costs:{},
   valuation:{net:-.1,binance_funding:0,mt5_swap:0,remaining:{mt5:1,binance:1}},
   close_liquidity_preview:{state:'insufficient',available:.6,allowed:.48,requested:1,
     max_usage_percent:80,slippage_usd:.5,ready:false}};
 const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,pair:group.pair,state:{groups:[group],orders:[]}})});
 await f.el('trading-reconcile').onclick();
 let html=f.el('groups').innerHTML;
 assert.match(html,/资金费 待核对/);assert.match(html,/滑点内可买回 0.6 XAU/);
 assert.match(html,/覆盖不足/);assert.match(html,/data-close="g-funding"/);
 assert.doesNotMatch(html,/资金费 \+0.00 USD/);
 group.funding_status={state:'verified',checked_ms:Date.now()};group.valuation.binance_funding=.51;
 group.close_liquidity_preview={state:'unavailable'};
 await f.el('trading-reconcile').onclick();html=f.el('groups').innerHTML;
 assert.match(html,/资金费 \+0.51 USD/);assert.match(html,/平仓盘口待更新/);
 assert.doesNotMatch(html,/滑点内可买回 0.6 XAU|资金费 待核对/);
});

test('disconnected status labels an old pause separately from current connection errors',async()=>{
 const snapshot={connected:false,state:{enabled:false,groups:[],orders:[],alarm:'Lighter 查询额度暂不足'},capabilities:{mode:'live'}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('trading-result').textContent,/上次运行提示（非本次连接结果）：Lighter 查询额度暂不足/);
 snapshot.last_error='本次 MT5 会话已断开';await f.refresh();
 assert.match(f.el('trading-result').textContent,/本次 MT5 会话已断开/);
 assert.doesNotMatch(f.el('trading-result').textContent,/Lighter 查询额度暂不足/);
});

// Execute the actual button handlers without contacting any trading account.
function pageFixture(reconcileFails = false, handlers = {}) {
  const elements = new Map(), calls = [], charts=[], streams=[], listeners={}, windowListeners={};
  const chartHandlers={},surfaceHandlers={},chartActions=[],paintCallbacks=new Map();let chartOption=null,paintId=0;
  const chartTimes=()=>{
    const {min,max}=chartOption.xAxis,zoom=chartOption.dataZoom[0];
    return [min+(max-min)*zoom.start/100,min+(max-min)*zoom.end/100];
  };
  const timeToX=time=>{const [start,end]=chartTimes();return (time-start)/(end-start)*1000;};
  const intervals=[];let testNow=Date.now();
  const addListener=(handlers,name,fn)=>{const previous=handlers[name];handlers[name]=previous?event=>{previous(event);fn(event);}:fn;};
  class TestDate extends Date {static now(){return testNow;}}
  const doc={hidden:false, getElementById:id=>el(id),addEventListener:(name,fn)=>addListener(listeners,name,fn)};
  class FakeStream {
    constructor(){this.handlers={};this.closed=false;streams.push(this);}
    addEventListener(name,fn){this.handlers[name]=fn;}
    close(){this.closed=true;}
    emit(payload){this.handlers.quotes?.({data:JSON.stringify(payload)});}
  }
  const el = id => {
    if (!elements.has(id)) elements.set(id, {
      tagName:'BUTTON', value:'', textContent:'', innerHTML:'', dataset:{},style:{},offsetWidth:320,offsetHeight:80,
      classList:{toggle(){}, add(){}, remove(){}}, querySelectorAll(selector){
        if(id==='groups'&&selector==='details[data-group-rules]'){
          if(this.detailsHTML!==this.innerHTML){
            this.detailsHTML=this.innerHTML;
            this.details=[...this.innerHTML.matchAll(/<details class="help-details" data-group-rules="([^"]+)"([^>]*)>/g)]
              .map(m=>{const detail={dataset:{groupRules:m[1]},open:/\bopen\b/.test(m[2])};
                const summary={closest:()=>detail,focus(){doc.activeElement=summary;}};
                detail.querySelector=()=>summary;return detail;});
          }
          return this.details||[];
        }
        if(id==='groups'&&selector==='[data-edit-exit]'){
          if(this.editButtonsHTML!==this.innerHTML){
            this.editButtonsHTML=this.innerHTML;
            this.editButtons=[...this.innerHTML.matchAll(/<button data-edit-exit="([^"]+)"([^>]*)>/g)]
              .map(m=>({dataset:{editExit:m[1]},disabled:m[2].includes('disabled')}));
          }
          return this.editButtons||[];
        }
        if(id==='groups'&&selector==='[data-archive-flat]'){
          if(this.archiveButtonsHTML!==this.innerHTML){
            this.archiveButtonsHTML=this.innerHTML;
            this.archiveButtons=[...this.innerHTML.matchAll(/<button data-archive-flat="([^"]+)"([^>]*)>/g)]
              .map(m=>({dataset:{archiveFlat:m[1]},disabled:m[2].includes('disabled')}));
          }
          return this.archiveButtons||[];
        }
        if(id!=='groups'||selector!=='[data-close]')return [];
        if(this.buttonsHTML!==this.innerHTML){
          this.buttonsHTML=this.innerHTML;
          this.buttons=[...this.innerHTML.matchAll(/<button data-close="([^"]+)"([^>]*)>/g)]
            .map(m=>({dataset:{close:m[1]},disabled:m[2].includes('disabled')}));
        }
        return this.buttons||[];
      }, addEventListener(name,fn){this['on'+name]=fn;}
    });
    return elements.get(id);
  };
  let enabled = false, reconciled = false;
  const snapshot = () => ({connected:true, state:{enabled, groups:[], orders:[]},
    capabilities:{mode:'live', reconciled}});
  vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../trading-app.js'), 'utf8'), {
    document:doc, window:{confirm:message=>handlers.confirm?.(message)??true,innerWidth:1280,innerHeight:900,addEventListener(name,fn){addListener(windowListeners,name,fn);},EventSource:FakeStream,GoldPairQuotes:require('../quote-stream.js')},
    loaded:false, saveConfig:async()=>{}, AbortController,
    Date:TestDate,setTimeout(fn,ms){const id=++paintId;if(ms<=200)paintCallbacks.set(id,fn);return id;},
    clearTimeout(id){paintCallbacks.delete(id);},setInterval(fn,ms){intervals.push({fn,ms});},
    echarts:{init:()=>({getOption:()=>chartOption?{...chartOption,xAxis:[chartOption.xAxis],legend:[chartOption.legend]}:{},
      on(name,fn){chartHandlers[name]=fn;},getZr:()=>({on(name,fn){surfaceHandlers[name]=fn;}}),
      containPixel:(_,point)=>point[0]>=0&&point[0]<=1000&&point[1]>=0&&point[1]<=320,
      convertToPixel:(_,time)=>timeToX(time),convertFromPixel:(_,x)=>{const [start,end]=chartTimes();return start+(end-start)*x/1000;},
      dispatchAction(action){chartActions.push(action);},resize(){},setOption(option){chartOption=option;charts.push(option);if(!handlers.deferChartRender)chartHandlers.rendered?.();}})},
    fetch:async (url, options) => {
      calls.push({url, ...options});
      const action = url.split('/').at(-1);
      let body = {}, status = 200;
      if (handlers[url]) body=await handlers[url](options.body===undefined?undefined:JSON.parse(options.body));
      else if (['reconcile','start','pause'].includes(action)) {
        if (options.method !== 'POST') {status=404; body={error:'未找到'};}
        else if (action==='reconcile' && reconcileFails) {status=400; body={error:'持仓不一致'};}
        else {
          if (action==='reconcile') reconciled=true;
          if (action==='start') enabled=true;
          if (action==='pause') enabled=false;
          body=snapshot();
        }
      } else if (action==='status') body=snapshot();
      else if (action.startsWith('chart-detail?')) body=await handlers.detail?.(url)??{samples:[],key:'a'};
      else if (action.startsWith('chart?')) body={samples:[]};
      else throw Error('Unexpected endpoint: '+url);
      return {ok:status===200, json:async()=>body};
    }
  });
  return {el, calls, charts, streams, doc, listeners,windowListeners,chartActions,
    hoverChart(time,y=120){const x=timeToX(time);surfaceHandlers.mousemove?.({offsetX:x,offsetY:y});return x;},
    moveChart(x,y){surfaceHandlers.mousemove?.({offsetX:x,offsetY:y});},
    leaveChart(){surfaceHandlers.globalout?.();},renderChart(){chartHandlers.rendered?.();},
    zoomChart(start,end){for(const zoom of chartOption.dataZoom)Object.assign(zoom,{start,end});chartHandlers.datazoom?.();},
    selectSeries(name,selected){chartOption.legend.selected={...chartOption.legend.selected,[name]:selected};chartHandlers.legendselectchanged?.();},
    paint(){const callbacks=[...paintCallbacks.values()];paintCallbacks.clear();for(const fn of callbacks)fn();},
    async refresh(){for(const interval of intervals)if(interval.ms===3000)await interval.fn();await flushUI();},
    now:()=>testNow,ageRisk(ms){testNow+=ms;for(const interval of intervals)if(interval.ms===1000)interval.fn();}};
}

test('risk cards show both platforms and expire even when status polling stops',async()=>{
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,state:{groups:[],orders:[]},
    liquidation_risk:{binance:{level:'warning',message:'接近强平',age_ms:1000,stale_after_ms:20000,
      distance_percent:3,equity:900,maintenance_margin:30,positions:[{side:'short',qty:1,mark_price:4000,liquidation_price:4120,distance_percent:3}]},
      mt5:{level:'danger',message:'保证金不足',age_ms:1000,margin:100,equity:80,margin_level:80,
        currency:'USD',margin_so_mode:0,margin_so_call:100,margin_so_so:50}}})});
  await f.el('trading-reconcile').onclick();
  assert.equal(f.el('risk-binance-card').dataset.level,'warning');
  assert.equal(f.el('risk-mt5-card').dataset.level,'danger');
  assert.match(f.el('risk-binance-metrics').innerHTML,/空头 1 XAU.*强平价 4,120/);
  assert.match(f.el('risk-mt5-metrics').innerHTML,/经纪商强平线.*50%/);
  const calls=f.calls.length;
  f.ageRisk(20000);
  assert.equal(f.el('risk-binance-card').dataset.level,'stale');
  assert.equal(f.el('risk-mt5-card').dataset.level,'stale');
  assert.match(f.el('risk-binance-state').textContent,/数据过期/);
  assert.match(f.el('risk-binance-message').textContent,/当前风险状态未知/);
  assert.equal(f.calls.length,calls);
});

test('opening margin warning keeps connection, reconciliation and close actions usable',async()=>{
  const snapshot={connected:true,capabilities:{mode:'live',live_orders:true,reconciled:false},
    auto_values:{mt5_margin_check:{ready:false,state:'insufficient',lots:.01,remaining_lots:.08,required:100,available:1,
      message:'MT5 新开仓保证金不足；已有仓位仍可连接、对账和管理'}},
    state:{enabled:false,recovery:true,groups:[{id:'old',status:'open',contract:100,lots:.02,parameters:{},valuation:{}}],orders:[]}};
  const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
  assert.match(f.el('trading-mode').textContent,/已连接/);
  assert.match(f.el('trading-result').textContent,/连接已建立/);
  assert.match(f.el('trading-result').textContent,/先完成持仓对账/);
  assert.match(f.el('cost-source').textContent,/下一组 0\.01 手保证金.*仅限制新开仓.*总手数剩余额度 0\.08 手/);
  assert.equal(Boolean(f.el('trading-reconcile').disabled),false);
  assert.equal(f.el('trading-close').disabled,false);
  assert.equal(f.el('trading-toggle').disabled,true);
  snapshot.capabilities.reconciled=true;snapshot.state.recovery=false;await f.refresh();
  assert.match(f.el('workflow-status').textContent,/保证金受限/);
  assert.equal(f.el('trading-toggle').disabled,false); // Click rechecks fresh funds.
  assert.equal(f.calls.filter(x=>x.url.endsWith('/start')).length,0);
});

test('unknown opening margin shows an actionable warning without NaN balances',async()=>{
  const f=pageFixture(false,{'/api/trading/status':()=>({connected:true,capabilities:{mode:'live',reconciled:true},
    auto_values:{mt5_margin_check:{ready:false,state:'unavailable',message:'MT5 新开仓保证金未能核验；已有仓位仍可管理'}},
    state:{enabled:false,groups:[],orders:[]}})});
  await f.refresh();
  assert.match(f.el('cost-source').textContent,/未能核验/);
  assert.doesNotMatch(f.el('cost-source').textContent,/NaN/);
  assert.equal(Boolean(f.el('trading-reconcile').disabled),false);
});

test('unknown risk does not render missing metrics as zero and escapes upstream text',async()=>{
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({state:{groups:[],orders:[]},
    liquidation_risk:{binance:{level:'unknown',equity:null,positions:[]},
      mt5:{level:'unknown',currency:'<img src=x>',margin_so_mode:1,margin_so_so:50}}})});
  await f.el('trading-reconcile').onclick();
  assert.equal(f.el('risk-binance-card').dataset.level,'unknown');
  assert.doesNotMatch(f.el('risk-binance-metrics').innerHTML,/>0 USDT/);
  assert.match(f.el('risk-mt5-metrics').innerHTML,/&lt;img src=x&gt;/);
  assert.doesNotMatch(f.el('risk-mt5-metrics').innerHTML,/<img/);
});

test('event log translates preflight reasons, merges duplicates and keeps more than eight rows', async () => {
  const events=[{time:30000,kind:'entry_preflight_blocked',data:{threshold:3.7,reason:'校时失败'}},
    {time:29999,kind:'entry_preflight_blocked',data:{threshold:3.7,reason:'校时失败'}},
    ...Array.from({length:12},(_,i)=>({time:20000-i*1000,kind:'entry_threshold_applied',data:{value:i}})),
    {time:1000,kind:'entry_preflight_blocked',data:{threshold:3.7}}];
  const {el}=pageFixture(false,{'/api/trading/reconcile':()=>({state:{groups:[],orders:[]},events})});
  el('trade-events').scrollTop=150;
  await el('trading-reconcile').onclick();
  const content=el('trade-events').textContent;
  assert.match(content,/开仓预检暂未通过（合并 2 条）/);
  assert.match(content,/开仓阈值 3.7 USD\/盎司；校时失败/);
  assert.match(content,/旧日志未记录具体原因/);
  assert.match(content,/数值：11/);
  assert.doesNotMatch(content,/entry_preflight_blocked|"threshold"/);
  assert.equal(el('trade-events').scrollTop,150);
});

test('reconcile, start and pause buttons send POST; chart remains GET', async () => {
  const {el, calls} = pageFixture();
  await el('trading-reconcile').onclick();
  assert.doesNotMatch(el('trading-result').textContent, /本次操作未完成/);
  await el('trading-toggle').onclick();
  assert.equal(el('trading-toggle').disabled,true);
  assert.equal(el('trading-pause').disabled,false);
  assert.match(el('new-entry-status').textContent,/运行中/);
  await el('trading-pause').onclick();
  assert.equal(el('trading-toggle').textContent, '启动自动开仓');
  assert.equal(el('trading-pause').disabled,true);
  assert.match(el('new-entry-status').textContent,/已暂停/);
  const actions=calls.filter(x=>!x.url.includes('chart?'));
  assert.deepEqual(actions.map(x=>x.url), ['reconcile','start','pause'].map(x=>'/api/trading/'+x));
  for (const call of actions) {
    assert.equal(call.method, 'POST');
    assert.deepEqual(JSON.parse(call.body), {});
    assert.equal(call.headers['X-Local-App'], 'GoldPairLocal');
  }
  assert.ok(calls.some(x=>x.url.includes('chart?') && x.method==='GET'));
});

test('observation window sets the full axis even when only one day has records',async()=>{
 const now=Date.now(),day=86400000;
 const f=pageFixture(false,{
  '/api/trading/chart?minutes=10080':()=>({samples:[{time_ms:now-day/2,entry:2,exit:3},{time_ms:now-1000,entry:3,exit:4}]})
 });
 f.el('chart-window').value='10080';await f.el('chart-window').onchange();
 const chart=f.charts.at(-1);
 assert.equal(chart.xAxis.max-chart.xAxis.min,7*day);
 assert.equal(chart.dataZoom[0].start,0);assert.equal(chart.dataZoom[0].end,100);
 assert.match(f.el('chart-coverage').textContent,/最近 7 天/);
 assert.match(f.el('chart-coverage').textContent,/前段暂无本机记录/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});
test('changing observation windows supersedes old chart requests without blocking pause',async()=>{
 let release;
 const f=pageFixture(false,{
  '/api/trading/reconcile':()=>({connected:true,state:{enabled:true,groups:[],orders:[]}}),
  '/api/trading/chart?minutes=10080':()=>new Promise(resolve=>{release=resolve;}),
  '/api/trading/chart?minutes=60':()=>({samples:[]})
 });
 await f.el('trading-reconcile').onclick();
 f.el('chart-window').value='10080';const first=f.el('chart-window').onchange();
 const signal=f.calls.at(-1).signal;
 f.el('chart-window').value='60';await f.el('chart-window').onchange();
 assert.equal(signal.aborted,true);
 assert.equal(f.charts.at(-1).xAxis.max-f.charts.at(-1).xAxis.min,3600000);
 const count=f.charts.length;release({samples:[]});await first;
 assert.equal(f.charts.length,count);
 await f.el('trading-pause').onclick();
 assert.ok(f.calls.some(c=>c.url==='/api/trading/pause'&&c.method==='POST'));
});
test('long chart windows and custom duration only reload on valid apply',async()=>{
 const f=pageFixture();const select=f.el('chart-window');
 for(const days of [90,180]){
  select.value=String(days*1440);await select.onchange();
  assert.equal(f.charts.at(-1).xAxis.max-f.charts.at(-1).xAxis.min,days*86400000);
  assert.ok(f.calls.some(c=>c.url==='/api/trading/chart?minutes='+days*1440));
 }
 const before=f.calls.length;select.value='custom';f.el('chart-unit').value='1440';select.onchange();
 assert.equal(f.el('chart-custom').hidden,false);
 f.el('chart-duration').value='181';await f.el('chart-apply').onclick();
 assert.equal(f.calls.length,before);assert.match(f.el('chart-duration-hint').textContent,/最长 180 天/);
 f.el('chart-duration').value='45';await f.el('chart-duration').onkeydown({key:'Enter',preventDefault(){}});
 assert.equal(f.charts.at(-1).xAxis.max-f.charts.at(-1).xAxis.min,45*86400000);
 f.el('chart-unit').value='1';f.el('chart-duration').value='17';await f.el('chart-apply').onclick();
 assert.match(f.el('chart-coverage').textContent,/最近 17 分钟/);
 assert.ok(f.calls.some(c=>c.url==='/api/trading/chart?minutes=17'));
});

test('observation window still reloads while a trading connection check is in flight',async()=>{
 let release;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>new Promise(resolve=>{release=resolve;})});
 const pending=f.el('trading-reconcile').onclick();
 f.el('chart-window').value='43200';await f.el('chart-window').onchange();
 assert.ok(f.calls.some(c=>c.url==='/api/trading/chart?minutes=43200'));
 assert.equal(f.charts.at(-1).xAxis.max-f.charts.at(-1).xAxis.min,30*86400000);
 release({state:{groups:[],orders:[]}});await pending;
});

test('healthy live stream still refreshes local archives once a minute',async()=>{
 const f=pageFixture();
 f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).onopen();await f.refresh();
 const count=f.calls.filter(c=>c.url.includes('/chart?')).length;
 await f.refresh();assert.equal(f.calls.filter(c=>c.url.includes('/chart?')).length,count);
 f.ageRisk(60001);await f.refresh();
 assert.equal(f.calls.filter(c=>c.url.includes('/chart?')).length,count+1);
 await f.refresh();assert.equal(f.calls.filter(c=>c.url.includes('/chart?')).length,count+1);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('entry threshold can be applied while connected without reconnecting', async () => {
  const {el, calls} = pageFixture(false, {
    '/api/trading/apply-entry': body => {
      assert.equal(body.entry_spread_usd, '3.5');
      return {connected:true, state:{enabled:true, groups:[], orders:[]}, capabilities:{mode:'live', reconciled:true}, strategy_runtime:{entry_spread_usd:3.5}};
    }
  });
  el('entry').value='3.5';
  await el('apply-entry').onclick();
  const call=calls.find(x=>x.url==='/api/trading/apply-entry');
  assert.equal(call.method,'POST');
  assert.equal(el('entry-effective').textContent,'当前生效：3.5（已有交易组不变）');
  assert.equal(calls.some(x=>x.url==='/api/trading/connect'),false);
});

test('negative exchange threshold applies to effective label and chart without reconnecting',async()=>{
 const f=pageFixture(false,{'/api/trading/apply-entry':body=>{
  assert.equal(body.entry_spread_usd,'-15');
  return {connected:true,pair:{type:'exchange_mt5',exchange:'lighter'},
    state:{enabled:false,groups:[],orders:[]},capabilities:{mode:'live',reconciled:true},
    strategy_runtime:{entry_spread_usd:-15}};
 }});
 f.el('entry').value='-15';
 await f.el('apply-entry').onclick();await flushUI();f.paint();
 assert.match(f.el('entry-effective').textContent,/当前生效：-15/);
 const line=f.charts.at(-1).series[0].markLine.data[0];
 assert.equal(line.yAxis,-15);assert.match(line.label.formatter,/-15\.00/);
 assert.equal(f.calls.some(x=>x.url==='/api/trading/connect'||x.url==='/api/trading/start'),false);
});

test('failed reconcile refreshes status and preserves the actionable error', async () => {
  const {el, calls} = pageFixture(true);
  await el('trading-reconcile').onclick();
  assert.match(el('trading-result').textContent, /持仓不一致/);
  assert.deepEqual(calls.map(x=>[x.url,x.method]), [
    ['/api/trading/reconcile','POST'], ['/api/trading/status','GET']
  ]);
  assert.equal(el('trading-reconcile').disabled, false);
});

test('adoption buttons send explicit POST, confirmation stays paused, management is separate', async () => {
  const group={id:'old-basket',imported:true,management_enabled:false,status:'open',mode:'live',
    entry:6,qty:1,lots:.01,opened_ms:1500,parameters:{take_contraction_usd:2,min_net_profit_usd:0}};
  const status=()=>({state:{enabled:false,groups:[group],orders:[]}});
  const {el,calls,charts}=pageFixture(false,{
    '/api/trading/chart?minutes=1440':()=>({samples:[{time_ms:1000,entry:6,exit:7},{time_ms:2000,entry:5,exit:6}]}),
    '/api/trading/adoption/preview':body=>{
      assert.deepEqual(body.tickets,['123']);assert.equal(body.entry_fx,'1');
      return {preview:{...group,positions:[{ticket:'123'}],entry_fx:1,binance_entry:4306,mt5_entry:4300,
        history_fees_usd:0,history_funding_usd:0}};
    },
    '/api/trading/adoption/confirm':body=>{assert.equal(body.preview_id,group.id);return status();},
    '/api/trading/adoption/manage':body=>{
      assert.equal(body.group,group.id);group.management_enabled=body.enabled;return status();
    }
  });
  el('adoption-tickets').querySelectorAll=()=>[{value:'123'}];
  el('adoption-fx').value='1';el('adoption-costs-confirmed').checked=true;
  await el('adoption-preview').onclick();
  assert.equal(el('adoption-confirm').disabled,false);
  await el('adoption-confirm').onclick();
  assert.equal(el('adoption-manage').textContent,'启动已有仓位管理');
  await el('adoption-manage').onclick();
  assert.equal(el('adoption-manage').textContent,'暂停已有仓位管理');
  await el('adoption-manage').onclick();
  assert.equal(el('adoption-manage').textContent,'启动已有仓位管理');
  assert.ok(calls.every(c=>c.method==='POST' && c.url.startsWith('/api/trading/adoption/')));
  await el('chart-latest').onclick();
  await new Promise(setImmediate);
  assert.doesNotMatch(el('trading-result').textContent,/本次操作未完成/);
  assert.equal(charts.at(-1).series.find(s=>s.id==='open').data.length,0);
  assert.ok(charts.at(-1).series.find(s=>s.id==='exit').markLine.data.some(x=>x.name.includes('旧仓')&&x.name.includes('暂停')));
});


test('hidden page disconnects quotes; resume loads history once and never sends trading commands',async()=>{
  const {doc,listeners,streams,calls,charts}=pageFixture();
  const flush=()=>new Promise(resolve=>setImmediate(resolve));
  listeners.visibilitychange();await flush();
  assert.equal(streams.length,1);
  streams[0].emit({reset:true,samples:[]});await flush();
  const initial=calls.length;
  doc.hidden=true;listeners.visibilitychange();
  assert.equal(streams[0].closed,true);
  streams[0].emit({reset:true,samples:[]});await flush();
  assert.equal(calls.length,initial);
  doc.hidden=false;listeners.visibilitychange();await flush();
  assert.equal(streams.length,2);
  streams[0].emit({reset:true,samples:[]});
  streams[1].emit({reset:true,samples:[]});await flush();
  assert.equal(calls.filter(c=>c.url.includes('/chart?')).length,2);
  assert.ok(calls.every(c=>c.method==='GET'));
  assert.equal(charts.length,2);
});

test('resume restores pending frames, subsecond spikes and true gaps without replaying them as live',async()=>{
 const start=Date.now()-4000,snapshot=monitoredSnapshot(start);
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
   '/api/trading/chart?minutes=1440':()=>({samples:[snapshot.quote]}),
   detail:()=>({key:'a',samples:[{time_ms:start+100,entry:8,exit:9},
     {time_ms:start+120,valid:false,kind:'quote_wait'}, {time_ms:start+140,entry:6,exit:7}]})});
 await f.refresh();f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({samples:[{...snapshot.quote,time_ms:start+10,entry:4}]});
 f.doc.hidden=true;f.listeners.visibilitychange();
 snapshot.quote={...snapshot.quote,time_ms:start+3000};
 f.doc.hidden=false;f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({reset:true,samples:[snapshot.quote]});await flushUI();f.paint();
 const data=f.charts.at(-1).series.find(s=>s.id==='entry').data;
 assert.deepEqual(Array.from(data,p=>p[1]),[4,8,null,6,3]);
 assert.equal(f.calls.filter(c=>c.url.includes('chart-detail?')).length,1);
 assert.ok(f.calls.every(c=>c.method==='GET'));
 assert.doesNotMatch(f.el('chart-live-status').textContent,/等待 Lighter/);
});

test('a delayed detail response cannot cross a market switch',async()=>{
 let finish;const snapshot=monitoredSnapshot();
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,detail:()=>new Promise(resolve=>{finish=resolve;})});
 await f.refresh();f.doc.hidden=true;f.listeners.visibilitychange();
 f.doc.hidden=false;f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({reset:true,samples:[snapshot.quote]});await flushUI();
 snapshot.quote={...snapshot.quote,key:'b'};await f.refresh();
 finish({key:'a',samples:[{time_ms:f.now()-100,entry:77,exit:78}]});await flushUI();f.paint();
 assert.ok(!f.charts.at(-1).series.find(s=>s.id==='entry').data.some(p=>p[1]===77));
});

test('hidden page cancels outstanding historical request and ignores late response',async()=>{
  let release,signal;
  const f=pageFixture(false,{'/api/trading/chart?minutes=1440':()=>new Promise(r=>{release=r;})});
  const work=f.el('chart-latest').onclick();
  signal=f.calls.find(c=>c.url.includes('/chart?')).signal;
  f.doc.hidden=true;f.listeners.visibilitychange();
  assert.equal(signal.aborted,true);
  release({samples:[]});await work;
  assert.equal(f.charts.length,0);
});

test('chart keeps backend threshold while input is pending; no zero threshold before connection',async()=>{
  let connected=false;
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected,state:{groups:[],orders:[]},strategy_runtime:connected?{entry_spread_usd:3.5}:null})});
  f.el('entry').value='9';
  await f.el('trading-reconcile').onclick();
  assert.equal(f.charts.at(-1).series[0].markLine.data.length,0);
  connected=true;
  await f.el('trading-reconcile').onclick();
  assert.equal(f.charts.at(-1).series[0].markLine.data[0].yAxis,3.5);
  assert.match(f.el('entry-effective').textContent,/当前生效：3.5 · 待应用：9/);
  f.el('entry').value='8';f.el('entry').oninput();
  assert.match(f.el('entry-effective').textContent,/待应用：8/);
});

test('unwound group and cumulative carry are explicit; rejected order never claims confirmed fill',async()=>{
  const g={id:'failed-pair',status:'closed',reason:'币安拒单、部分成交或状态未知',qty:1,lots:.01,contract:100,valuation:{net:-.47,carry:0}};
  const order={id:'rejected',group:g.id,leg:'binance',action:'open',requested:1,created_ms:1000,result:{status:'done',qty:0,price:0,error:'币安接口错误 -1021'}};
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({state:{groups:[g],orders:[order]}})});
  await f.el('trading-reconcile').onclick();
  assert.match(f.el('groups').innerHTML,/异常撤回已完成/);
  assert.match(f.el('pnl-stats').innerHTML,/累计资金费 \+ Swap（含已平仓）/);
  assert.doesNotMatch(f.el('orders').innerHTML,/已通过对账确认|查询确认|发送→回报/);
});

test('execution timing names local stages and missing paired spread stays unknown',async()=>{
  const order={id:'one',group:'g',leg:'binance',action:'close',created_ms:1000,dispatch_ms:1010,
    signal_time_ms:990,intent_journal_ms:7,actual_spread:null,signal_spread:null,spread_slippage:null,
    result:{status:'done',qty:1,price:4300,request_ms:40,response_received_ms:1050,reconcile_time_ms:2000}};
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({state:{groups:[],orders:[order]}})});
  await f.el('trading-reconcile').onclick();
  const html=f.el('orders').innerHTML;
  assert.match(html,/采样→调用 20 ms/);
  assert.match(html,/意图落盘 7 ms/);
  assert.match(html,/适配器调用 40 ms/);
  assert.match(html,/非实际成交延迟/);
  assert.match(html,/等待双边成交/);
  assert.doesNotMatch(html,/偏移 \+0/);
});

test('closed single-platform rollback does not claim paired fill or verified missing zero fee',async()=>{
  const g={id:'rollback',status:'closed',qty:1,lots:.01,contract:100,
    pair:{type:'exchange_mt5',exchange:'lighter'},costs:{binance_taker_percent:0},valuation:{net:-.5}};
  const orders=['open','close'].map((action,i)=>({id:'o'+i,group:g.id,leg:'binance',action,
    requested:1,created_ms:1000,result:{status:'done',qty:1,price:3500,fee:null,
      confirmation_source:'private_push',timings:{lighter_signer_queue_ms:2,lighter_sign_ms:3,lighter_send_tx_ms:35,lighter_send_wait_ms:40}}}));
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,pair:g.pair,
    auto_values:{exchange_fee_reference:{state:'verified',taker_percent:0}},state:{groups:[g],orders}})});
  await f.el('trading-reconcile').onclick();
  const html=f.el('orders').innerHTML;
  assert.match(html,/保护性撤回完成，MT5 未下单/);
  assert.doesNotMatch(html,/等待双边成交|0\.0000 USDC · 已核验/);
  assert.match(html,/锁定费率 0% · 成交费用待核对/);
  assert.match(html,/Lighter 签名通道排队 2 ms/);
  assert.match(html,/Lighter 本机签名 3 ms/);
  assert.match(html,/Lighter SDK 发送至返回 35 ms/);
  assert.match(html,/账户实时推送/);
  assert.match(f.el('exchange-fee-status').textContent,/当前账户零交易手续费/);
});


test('unfinished groups and unknown fills disable start even if connection was reconciled', async()=>{
  for(const status of ['opening','unwinding','closing','attention']) {
    const fixture=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,
      capabilities:{reconciled:true},state:{enabled:false,groups:[{id:'g1',status,parameters:{}}],orders:[]}})});
    await fixture.el('trading-reconcile').onclick();
    assert.equal(fixture.el('trading-toggle').disabled,true);
    assert.match(fixture.el('workflow-status').textContent,/尚未完成/);
  }
});

function unknownSnapshot(status='unwinding') {
  return {connected:true,capabilities:{reconciled:true},state:{enabled:false,groups:[{
    id:'g1',status,qty:1,lots:.01,contract:100,parameters:{},valuation:{net:3.04,remaining:{binance:1,mt5:0}}}],
    orders:[{id:'m1',group:'g1',leg:'mt5',action:'open',requested:1,result:{status:'unknown',qty:0,price:0}}]}};
}

test('unknown exposure and income are labelled as unconfirmed on both views', async()=>{
  const f=pageFixture(false,{'/api/trading/reconcile':()=>unknownSnapshot()});
  await f.el('trading-reconcile').onclick();
  assert.match(f.el('groups').innerHTML,/MT5 日志 0（实际待核对）/);
  assert.match(f.el('groups').innerHTML,/<strong>—<\/strong>.*收益待核对/);
  assert.match(f.el('pnl-stats').innerHTML,/收益待核对/);
  assert.match(f.el('orders').innerHTML,/成交待确认/);
  assert.match(f.el('live-exposure').textContent,/实际持仓待核对；日志余额不代表平台剩余仓位/);
  assert.equal(f.el('records-feedback').textContent,f.el('trading-result').textContent);
});

test('record close button shows pending response in the records view', async()=>{
  const f=pageFixture(false,{'/api/trading/reconcile':()=>unknownSnapshot(),
    '/api/trading/close':body=>{assert.equal(body.group,'g1');return {...unknownSnapshot('closing'),message:'平仓请求已记录；尚未双平'};}});
  await f.el('trading-reconcile').onclick();
  await f.el('groups').querySelectorAll('[data-close]')[0].onclick();
  assert.match(f.el('records-feedback').textContent,/平仓请求已记录；尚未双平/);
  assert.match(f.el('groups').innerHTML,/核对成交后继续平仓/);
});

test('record close errors remain visible where the user pressed the button', async()=>{
  const f=pageFixture(false,{'/api/trading/reconcile':()=>unknownSnapshot(),
    '/api/trading/close':()=>{throw Error('请先完成持仓对账');}});
  await f.el('trading-reconcile').onclick();
  await f.el('groups').querySelectorAll('[data-close]')[0].onclick();
  assert.match(f.el('records-feedback').textContent,/本次操作未完成：请先完成持仓对账/);
});

const flushUI=()=>new Promise(resolve=>setImmediate(resolve));
function monitoredSnapshot(now=Date.now()) {
  return {connected:true,capabilities:{mode:'live',reconciled:true},
    strategy_runtime:{entry_spread_usd:2.7,max_quote_age_ms:3000},
    position_report:{time_ms:now-10000,mt5:[],binance:[],binance_orders:[]},
    quote:{key:'a',time_ms:now,entry:3,exit:3.1,valid:true,
      mt5:{observed_ms:now,bid:100,ask:100.1},binance:{observed_ms:now,bid:103,ask:103.1}},
    state:{groups:[],orders:[]}};
}

test('opening markers distinguish trigger and unknown orders from confirmed dual fills',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 const group=(id,status,extra={})=>({id,key:'a',status,mode:'live',opened_ms:now-1000,entry:3,
   qty:1,lots:.01,contract:100,parameters:{},costs:{},valuation:{remaining:{binance:0,mt5:0}},...extra});
 snapshot.state.groups=[group('failed','closed'),group('waiting<img>','opening'),group('recovery','unwinding'),
   group('zero','closed'),group('partial','closed'),group('legacy','open'),group('filled','closed'),
   group('confirmed','closed',{execution_open:{confirmed_ms:now-500}}),
   group('invalid-confirmation','closed',{execution_open:{confirmed_ms:0}}),
   group('imported','open',{imported:true})];
 const order=(id,g,leg,status,qty)=>({id,group:g,action:'open',leg,requested:1,result:{status,qty,price:100}});
 snapshot.state.orders=[order('wait','waiting<img>','binance','pending',0),order('unknown','recovery','binance','unknown',0),
   order('zero','zero','binance','done',0),order('partial-a','partial','binance','done',1),
   order('partial-b','partial','mt5','done',.5),order('fill-a','filled','binance','done',1),order('fill-b','filled','mt5','done',1)];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
   '/api/trading/chart?minutes=60':()=>({samples:[{...snapshot.quote,time_ms:now-2000},snapshot.quote]})});
 f.el('chart-window').value='60';await f.refresh();
 const chart=f.charts.at(-1),series=id=>chart.series.find(s=>s.id===id);
 assert.deepEqual(Array.from(series('open').data,x=>x.name),['#legacy']);
 assert.deepEqual(Array.from(series('past-open').data,x=>x.name).sort(),['#confirmed','#filled']);
 assert.equal(series('past-open').symbol,'circle');
 assert.equal(series('open').symbol,'triangle');
 assert.equal(series('past-open').data.find(x=>x.name==='#confirmed').value[0],now-500);
 assert.deepEqual(Array.from(series('open-attempt').data,x=>x.name).sort(),['#failed','#invalid-confirmation','#partial','#zero']);
 assert.deepEqual(Array.from(series('open-unconfirmed').data,x=>x.name).sort(),['#recovery','#waiting<img>']);
 assert.equal(series('open-unconfirmed').symbol,'emptyRect');
 const point=series('open-unconfirmed').data.find(x=>x.name==='#waiting<img>');
 const hint=chart.tooltip.formatter([{seriesId:'open-unconfirmed',seriesName:'开仓待确认／未配平',value:point.value,data:point}]);
 assert.match(hint,/#waiting&lt;img&gt;.*不代表开仓成功/);assert.doesNotMatch(hint,/<img>|undefined|NaN/);
});

test('a later channel pause never borrows the cause of an earlier failed exchange reconnect',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 snapshot.state={...snapshot.state,enabled:false,boot_ms:now-1000000,last_start_ms:now-500000,
  alarm:'报价过期或不可用',last_pause:{time_ms:now-10000,reason_code:'CHANNEL_ERROR',reason_label:'行情或交易通道异常'}};
 snapshot.last_error='';
 snapshot.exchange_connection={state:'failed',started_ms:now-600000,stage:'MT5_SESSION',stage_label:'读取 MT5 会话与账户'};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const lines=f.el('trading-result').textContent.split('\n');
 assert.match(lines[0],/自动开仓已暂停.*行情或交易通道异常/);
 assert.doesNotMatch(lines[0],/重新连接|报价过期/);
 assert.ok(lines.some(line=>/上次重新连接失败.*开始于.*读取 MT5 会话与账户/.test(line)));
 snapshot.state.enabled=true;snapshot.state.alarm='';snapshot.state.last_start_ms=now;
 await f.refresh();
 assert.match(f.el('trading-result').textContent.split('\n')[0],/自动开仓运行中/);
 assert.doesNotMatch(f.el('trading-result').textContent.split('\n')[0],/暂停|重新连接/);
});

test('failed native reconnect stays separate from a retained session pause reason',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 snapshot.state={...snapshot.state,enabled:false,last_start_ms:now-1000,
  last_pause:{time_ms:now,reason_code:'USER_PAUSE',reason_label:'手动暂停新开仓'}};
 snapshot.connection_attempt={state:'failed',started_ms:now+1,stage:'读取账户与交易权限',message:'重新连接读取超时'};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const lines=f.el('trading-result').textContent.split('\n');
 assert.match(lines[0],/已手动暂停新开仓/);assert.doesNotMatch(lines[0],/读取超时/);
 assert.ok(lines.some(line=>/上次重新连接失败.*读取账户与交易权限/.test(line)));
});

test('SSE refresh waits cannot replace prices or advertise an entry and recover on a new quote',async()=>{
 const snapshot=monitoredSnapshot();snapshot.quote.pair={exchange:'lighter'};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 f.listeners.visibilitychange();await flushUI();const stream=f.streams.at(-1);stream.onopen();
 const entry=f.el('live-entry').textContent,exit=f.el('live-exit').textContent;
 const wait={kind:'quote_wait',key:'a',time_ms:snapshot.quote.time_ms+1,valid:false,pair:{exchange:'lighter'},
  refresh:{in_flight:true,elapsed_ms:1250},quote_health:{issues:['A_STALE'],a_age_ms:59000,stage:'waiting_exchange'}};
 stream.emit({samples:[wait]});
 assert.match(f.el('chart-live-status').textContent,/等待 Lighter 新鲜盘口.*REST 补取中/);
 assert.match(f.el('quote-latency').textContent,/1,250 ms.*缓存年龄 59,000 ms（已排除）/);
 assert.match(f.el('live-opportunity').textContent,/等待 Lighter 新鲜盘口.*禁止开仓/);
 assert.equal(f.el('live-distance').textContent,'—');
 assert.equal(f.el('live-entry').textContent,entry);assert.equal(f.el('live-exit').textContent,exit);
 const recovered={...snapshot.quote,time_ms:wait.time_ms+1};stream.emit({samples:[recovered]});
 assert.match(f.el('chart-live-status').textContent,/图表长连接/);
 assert.doesNotMatch(f.el('quote-latency').textContent,/等待|缓存年龄/);
 assert.match(f.el('live-opportunity').textContent,/达到基础阈值/);
 await f.refresh();assert.doesNotMatch(f.el('chart-live-status').textContent,/等待/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('snapshot refresh wait masks current profit and recovers without SSE or a browser command',async()=>{
 const snapshot=monitoredSnapshot(),now=snapshot.quote.time_ms;snapshot.quote.pair={exchange:'lighter'};
 snapshot.state.groups=[{id:'g1',key:'a',status:'open',parameters:{max_quote_age_ms:3000},costs:{},
  valuation:{net:7,gross:8,fees:1,remaining:{binance:1,mt5:1}}}];
 snapshot.quote_wait={kind:'quote_wait',key:'a',time_ms:now+1,valid:false,pair:{exchange:'lighter'},
  refresh:{in_flight:false,error_code:'READ_FAILED',retry_ms:4000},
  quote_health:{issues:['A_STALE'],stage:'waiting_exchange'}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('chart-live-status').textContent,/等待 Lighter 新鲜盘口/);
 assert.match(f.el('quote-latency').textContent,/读取失败.*4,000 ms/);
 assert.match(f.el('pnl-stats').innerHTML,/收益待核对/);
 snapshot.quote={...snapshot.quote,time_ms:now+2};snapshot.quote_wait=null;await f.refresh();
 assert.doesNotMatch(f.el('chart-live-status').textContent,/等待 Lighter/);
 assert.doesNotMatch(f.el('quote-latency').textContent,/读取失败|等待重试|已排除/);
 assert.doesNotMatch(f.el('pnl-stats').innerHTML,/收益待核对/);
 snapshot.quote={...snapshot.quote,key:'b',time_ms:now};snapshot.quote_wait={kind:'quote_wait',key:'b',
  time_ms:now+1,valid:false,pair:{exchange:'binance'},refresh:{in_flight:true},quote_health:{issues:['A_STALE']}};
 await f.refresh();assert.match(f.el('chart-live-status').textContent,/等待 币安 新鲜盘口/);
 assert.doesNotMatch(f.el('chart-live-status').textContent,/Lighter/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('gray tooltip distinguishes old REST cache from live socket gap and concrete failure',async()=>{
 const snapshot=monitoredSnapshot(),now=snapshot.quote.time_ms;snapshot.quote.pair={exchange:'lighter'};
 const health={issues:['A_STALE','LOCAL_SKEW'],stage:'waiting_exchange',a_quote_role:'rest_cache',a_age_ms:60000,
  exchange_stream:{state:'streaming',route:'proxy',since_last_book_ms:3200,pong_age_ms:1000},
  refresh_policy:{reason:'RESERVE',needed:true,allowed:false,budget_used:34,budget_read_limit:46,reserved_reads:12},
  refresh_failure:{error_code:'LIGHTER_PUBLIC',http_status:503},
  refresh_cause:{error_code:'TIMEOUT',exception_type:'TimeoutError'}};
 const gap={kind:'quote_wait',key:'a',pair:{exchange:'lighter'},time_ms:now+10,valid:false,
  refresh:{in_flight:true},quote_health:health};
 snapshot.quote_wait=gap;
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=1440':()=>({samples:[snapshot.quote,gap,{...snapshot.quote,time_ms:now+20}]})});
 await f.refresh();f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({reset:true,samples:[snapshot.quote,gap,{...snapshot.quote,time_ms:now+20}]});await flushUI();
 const tooltip=f.charts.at(-1).tooltip.formatter([{axisValue:now+10,seriesName:'入场',value:[now+10,null]}]);
 assert.match(tooltip,/REST 缓存年龄 60,000 ms（不代表断线时长）/);
 assert.match(tooltip,/长连接在线（经代理）.*距上次 WS 盘口 3,200 ms.*距上次心跳响应 1,000 ms/);
 assert.match(tooltip,/查询额度预留，补取暂缓.*滚动请求 34.*普通读取上限 46，预留 12/);
 assert.match(tooltip,/上次 REST 失败：HTTP 503/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('return from a hidden page restores a brief stored wait and its REST timing',async()=>{
 const snapshot=monitoredSnapshot(),now=snapshot.quote.time_ms;snapshot.quote.pair={exchange:'lighter'};
 let rows=[snapshot.quote];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=1440':()=>({samples:rows})});
 f.listeners.visibilitychange();await flushUI();f.streams.at(-1).emit({reset:true,samples:[]});await flushUI();
 f.doc.hidden=true;f.listeners.visibilitychange();
 const gap={kind:'quote_wait',key:'a',time_ms:now+10,valid:false,quote_health:{issues:['A_STALE'],
  stage:'waiting_exchange',refresh_in_flight:true,refresh_elapsed_ms:250,refresh_request_ms:80,wait_elapsed_ms:300}};
 snapshot.quote={...snapshot.quote,time_ms:now+20};rows=[rows[0],{...snapshot.quote,gap_before:gap}];
 f.doc.hidden=false;f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({reset:true,samples:[snapshot.quote]});await flushUI();
 assert.equal(f.calls.filter(c=>c.url.includes('/chart?')).length,2);
 const chart=f.charts.at(-1),line=chart.series[0];
 assert.equal(line.data.filter(x=>x[1]===null).length,1);
 assert.match(f.el('chart-gaps').textContent,/等待 Lighter 新鲜盘口.*REST 补取中 250 ms.*上次 REST 请求 80 ms.*本次等待 300 ms/);
 assert.match(chart.tooltip.formatter([{axisValue:now+10,seriesName:'入场',value:[now+10,null]}]),/等待 Lighter 新鲜盘口/);
 assert.doesNotMatch(f.el('chart-live-status').textContent,/等待 Lighter/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('recovery masks stale profit even when all journal orders are confirmed',async()=>{
 const snapshot=monitoredSnapshot();snapshot.state.recovery=true;snapshot.capabilities.reconciled=false;
 snapshot.state.groups=[{id:'g1',key:'a',status:'open',qty:1,lots:.01,contract:100,parameters:{},
   valuation:{net:123.45,gross:124,fees:.55,remaining:{binance:1,mt5:1}}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('groups').innerHTML,/<strong>—<\/strong>.*收益待核对/);
 assert.match(f.el('groups').innerHTML,/币安 日志 1（实际待核对）/);
 assert.doesNotMatch(f.el('groups').innerHTML,/123\.45/);
 f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({samples:[{...snapshot.quote,time_ms:snapshot.quote.time_ms+1,binance:{ask:999,bid:998}}]});
 await f.refresh();
 assert.match(f.el('pnl-stats').innerHTML,/收益待核对.*<strong>—<\/strong>/);
 assert.doesNotMatch(f.el('groups').innerHTML,/123\.45/);
});

test('each group rule expansion and keyboard focus survive quote and status refreshes',async()=>{
 const snapshot=monitoredSnapshot();snapshot.state.groups=['g1','g2'].map(id=>({id,key:'a',status:'open',
   qty:1,lots:.01,contract:100,parameters:{target_mode:'absolute',exit_spread_usd:2},valuation:{net:1,remaining:{binance:1,mt5:1}}}));
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const rules=()=>f.el('groups').querySelectorAll('details[data-group-rules]');
 rules().find(d=>d.dataset.groupRules==='g1').open=true;
 rules().find(d=>d.dataset.groupRules==='g1').querySelector('summary').focus();
 await f.refresh();
 assert.match(f.el('groups').innerHTML,/data-group-rules="g1" open/);
 assert.doesNotMatch(f.el('groups').innerHTML,/data-group-rules="g2" open/);
 assert.equal(f.doc.activeElement.closest().dataset.groupRules,'g1');
 rules().find(d=>d.dataset.groupRules==='g1').open=false;
 rules().find(d=>d.dataset.groupRules==='g2').open=true;
 f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({samples:[{...snapshot.quote,time_ms:snapshot.quote.time_ms+10}]});
 await f.refresh();
 assert.doesNotMatch(f.el('groups').innerHTML,/data-group-rules="g1" open/);
 assert.match(f.el('groups').innerHTML,/data-group-rules="g2" open/);
 snapshot.state.groups[1].parameters.exit_spread_usd=1.25;
 await f.refresh();assert.match(f.el('groups').innerHTML,/止盈：退出价差 ≤ 1\.25/);
});

test('background confirmation clears obsolete reconciliation failure and enables start',async()=>{
 let snapshot=unknownSnapshot();snapshot.state.recovery=true;snapshot.capabilities={mode:'live',reconciled:false};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/reconcile':()=>{throw Error('旧组成交待回补');}});
 await flushUI();await f.el('trading-reconcile').onclick();
 assert.match(f.el('trading-result').textContent,/旧组成交待回补/);
 snapshot={connected:true,capabilities:{mode:'live',reconciled:true},state:{enabled:false,recovery:false,
   groups:[{id:'g1',status:'closed',parameters:{},valuation:{net:-2,remaining:{binance:0,mt5:0}}}],orders:[]}};
 await f.refresh();
 assert.doesNotMatch(f.el('trading-result').textContent,/旧组成交待回补/);
 assert.equal(f.el('trading-toggle').disabled,false);
 assert.match(f.el('groups').innerHTML,/已平仓/);
});

test('background refresh does not erase unrelated close errors',async()=>{
 const snapshot=monitoredSnapshot();snapshot.state.groups=[{id:'g1',status:'open',parameters:{},valuation:{remaining:{}}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/close':()=>{throw Error('平仓请求失败');}});
 await f.refresh();await f.el('groups').querySelectorAll('[data-close]')[0].onclick();await f.refresh();
 assert.match(f.el('records-feedback').textContent,/平仓请求失败/);
});

test('returning to the trading view reloads a reset missed while records were visible',async()=>{
 const snapshot=monitoredSnapshot();
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,'/api/trading/status':()=>snapshot});
 await f.el('trading-reconcile').onclick();
 const initial=f.calls.filter(c=>c.url.includes('chart?')).length;
 assert.ok(f.charts.length);
 f.listeners.visibilitychange();await flushUI();
 f.el('view-trading').hidden=true;
 f.streams.at(-1).emit({reset:true,samples:[snapshot.quote]});await flushUI();
 assert.equal(f.calls.filter(c=>c.url.includes('chart?')).length,initial);
 f.el('view-trading').hidden=false;
 f.windowListeners['gold-workspace-changed']();await flushUI();
 assert.equal(f.calls.filter(c=>c.url.includes('chart?')).length,initial+1);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,1);
});

test('live ticks do not repeatedly abort a history recovery already in flight',async()=>{
 const snapshot=monitoredSnapshot();let finishHistory,hold=false;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,'/api/trading/status':()=>snapshot,
   '/api/trading/chart?minutes=1440':()=>hold?new Promise(resolve=>{finishHistory=resolve;}):{samples:[]}});
 await f.el('trading-reconcile').onclick();
 f.listeners.visibilitychange();await flushUI();
 hold=true;
 const before=f.calls.filter(c=>c.url.includes('chart?')).length;
 f.streams.at(-1).emit({reset:true,samples:[snapshot.quote]});await flushUI();
 for(let i=1;i<=5;i++)f.streams.at(-1).emit({samples:[{...snapshot.quote,time_ms:snapshot.quote.time_ms+i}]});
 f.streams.at(-1).emit({reset:true,samples:[snapshot.quote]});
 await flushUI();
 assert.equal(f.calls.filter(c=>c.url.includes('chart?')).length,before+1);
 finishHistory({samples:[]});await flushUI();
 assert.doesNotMatch(f.el('trading-result').textContent,/恢复历史失败/);
 hold=false;f.windowListeners['gold-workspace-changed']();await flushUI();
 assert.equal(f.calls.filter(c=>c.url.includes('chart?')).length,before+2);
});

test('reconciliation freshness expires locally and distinguishes valuation from platform checks',async()=>{
 const snapshot=monitoredSnapshot();
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});
 await f.el('trading-reconcile').onclick();
 assert.match(f.el('records-position-check').textContent,/上次完整对账.*10 秒前.*非持续进行/);
 const calls=f.calls.length;f.ageRisk(5000);
 assert.match(f.el('records-position-check').textContent,/报价已过期.*15 秒前/);
 assert.equal(f.calls.length,calls);
 assert.equal(f.el('position-check-status').textContent,f.el('records-position-check').textContent);
});

test('group rules stay visible when pending main parameters change and abnormal groups have no ordinary TP line',async()=>{
 const snapshot=monitoredSnapshot();snapshot.config_pending=true;
 snapshot.state.groups=['open','unwinding','closing'].map((status,i)=>({id:'g'+i,status,
   entry:3,lots:.01,qty:1,contract:100,parameters:{take_contraction_usd:2.3,max_slippage_usd:.2,unwind_slippage_usd:1},
   valuation:{remaining:{mt5:1,binance:1}}}));
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});
 f.el('take-contraction').value='9';
 await f.el('trading-reconcile').onclick();
 assert.match(f.el('parameter-scope').textContent,/尚未全部生效.*现有组保留原规则/);
 assert.match(f.el('groups').innerHTML,/本组已锁定规则.*收窄 ≥ 2.3/);
 const marks=f.charts.at(-1).series.find(s=>s.id==='exit').markLine.data;
 assert.ok(marks.some(x=>x.name.includes('#g0 已锁定止盈')));
 assert.ok(!marks.some(x=>/#g1|#g2/.test(x.name)));
});

test('chart shades missing samples and disconnects invalid quotes',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 const rows=[now-500000,now-499000,now-498000,now-2000,now-1000,now]
   .map(time_ms=>({...snapshot.quote,time_ms}));
 rows.at(-1).valid=false;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,
   '/api/trading/chart?minutes=1440':()=>({samples:rows})});
 await f.el('trading-reconcile').onclick();
 const line=f.charts.at(-1).series[0];
 assert.equal(line.connectNulls,false);
 assert.equal(line.data.filter(x=>x[1]===null).length,2);
 assert.match(f.el('chart-gaps').textContent,/2 处.*灰色/);
 assert.ok(line.markArea.data.some(x=>x[0].name==='本机采样缺失'));
 assert.ok(line.markArea.data.some(x=>x[0].name==='报价无效或过期'));
});

test('exchange pair keeps inherited positive entry threshold visible above negative spreads and updates on switch',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 snapshot.pair={id:'new-lighter',type:'exchange_mt5',exchange:'lighter'};
 snapshot.quote={...snapshot.quote,pair:snapshot.pair,entry:-8.3,exit:-7.7};
 snapshot.strategy_runtime.entry_spread_usd=8.5;
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-window').value='60';await f.refresh();
 let chart=f.charts.at(-1),line=chart.series.find(s=>s.id==='entry');
 assert.deepEqual(Array.from(line.markLine.data,m=>m.yAxis),[8.5]);
 assert.ok(chart.yAxis.max({min:-8.3,max:-7.7})>8.5);
 assert.ok(chart.yAxis.min({min:-8.3,max:-7.7})< -8.3);
 // A trigger area ends at the plot edge, rather than reversing into negative prices.
 assert.equal(line.markArea.data.find(m=>m[0].name==='开仓触发区')[1].yAxis,Infinity);
 assert.equal(snapshot.strategy_runtime.entry_spread_usd,8.5);
 snapshot.pair={...snapshot.pair,id:'other-lighter'};snapshot.quote={...snapshot.quote,pair:snapshot.pair};
 snapshot.strategy_runtime.entry_spread_usd=-7.5;await f.refresh();chart=f.charts.at(-1);
 assert.deepEqual(Array.from(chart.series.find(s=>s.id==='entry').markLine.data,m=>m.yAxis),[-7.5]);
 assert.ok(chart.yAxis.max({min:-8.3,max:-7.7})> -7.5);
 assert.ok(chart.yAxis.max({min:-8.3,max:-7.7})<0);
 snapshot.strategy_runtime.entry_spread_usd=0;await f.refresh();chart=f.charts.at(-1);
 assert.equal(chart.series.find(s=>s.id==='entry').markLine.data[0].yAxis,0);
 assert.ok(chart.yAxis.max({min:-8.3,max:-7.7})>0);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('chart zoom refines the visible price scale and tooltip, then restores full thresholds',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 snapshot.strategy_runtime.entry_spread_usd=8.5;
 const samples=Array.from({length:61},(_,i)=>({...snapshot.quote,time_ms:now-(60-i)*60000,
  entry:i===10?99:2+i*.00001,exit:i===10?100:2.00002+i*.00001}));
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples})});
 f.el('chart-window').value='60';await f.refresh();
 assert.ok(f.charts.at(-1).yAxis.max({min:2,max:100})>100);
 const calls=f.calls.length;f.zoomChart(90,100);f.paint();
 let option=f.charts.at(-1),axis=option.yAxis;
 assert.ok(axis.min({min:2,max:100})>2.0004);
 assert.ok(axis.max({min:2,max:100})<2.001);
 assert.ok(axis.interval<=.00005);
 assert.notEqual(axis.axisLabel.formatter(2.00054,0),axis.axisLabel.formatter(2.00056,1));
 assert.match(option.tooltip.formatter([{value:[now,2.0006],seriesName:'入场'}]),/2\.0006/);
 assert.match(f.el('chart-scale-status').textContent,/刻度间隔.*8\.500.*图外上方/);
 assert.equal(option.series[0].markLine.data[0].yAxis,8.5);
 assert.equal(f.calls.length,calls);
 // Ordinary repaint keeps both the viewport and its fine scale.
 f.el('chart-dynamic-lines').onchange();option=f.charts.at(-1);
 assert.equal(option.dataZoom[0].start,90);assert.ok(option.yAxis.max({min:2,max:100})<2.001);
 await f.el('chart-latest').onclick();option=f.charts.at(-1);
 assert.equal(option.dataZoom[0].start,0);assert.equal(option.dataZoom[0].end,100);
 assert.ok(option.yAxis.max({min:2,max:100})>100);
 assert.equal(option.yAxis.interval,undefined);
 assert.doesNotMatch(f.el('chart-scale-status').textContent,/图外上方/);
 assert.equal(snapshot.strategy_runtime.entry_spread_usd,8.5);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('chart hover retains its inspected time and popup location through live repaints',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 const samples=[{...snapshot.quote,time_ms:now-2000},{...snapshot.quote}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples})});
 f.el('chart-window').value='60';await f.refresh();
 const at=now-2000,calls=f.calls.length,originalX=f.hoverChart(at);
 assert.equal(f.calls.length,calls);
 f.ageRisk(4000);snapshot.quote={...snapshot.quote,time_ms:f.now(),entry:4,exit:4.1};
 samples.push(snapshot.quote);await f.refresh();f.paint();
 const show=f.chartActions.filter(a=>a.type==='showTip').at(-1);
 assert.ok(show);assert.ok(show.x<originalX);
 assert.ok(Math.abs((show.x/1000*3600000+f.charts.at(-1).xAxis.min)-at)<1);
 assert.deepEqual(Array.from(show.position),[originalX+12,132]);
 f.hoverChart(f.now(),140);f.el('chart-dynamic-lines').onchange();
 assert.ok(f.chartActions.filter(a=>a.type==='showTip').at(-1).x>show.x);
 assert.equal(f.chartActions.filter(a=>a.type==='showTip').at(-1).y,140);
 f.leaveChart();const count=f.chartActions.filter(a=>a.type==='showTip').length;
 f.el('chart-dynamic-lines').onchange();
 assert.equal(f.chartActions.filter(a=>a.type==='showTip').length,count);
 assert.ok(f.chartActions.some(a=>a.type==='hideTip'));
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('a pending chart repaint cannot reopen a tooltip after exit, zoom or context changes',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 const f=pageFixture(false,{deferChartRender:true,'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-window').value='60';await f.refresh();
 for(const leave of [()=>f.leaveChart(),()=>f.moveChart(20,-10),()=>f.zoomChart(90,100),
  ()=>f.windowListeners.resize(),()=>f.windowListeners['gold-workspace-changed']()]){
  f.hoverChart(now);f.el('chart-dynamic-lines').onchange();leave();f.renderChart();
  assert.equal(f.chartActions.filter(a=>a.type==='showTip').length,0);
 }
 f.hoverChart(now);f.el('chart-dynamic-lines').onchange();snapshot.quote.key='other-market';
 await f.refresh();f.renderChart();
 assert.equal(f.chartActions.filter(a=>a.type==='showTip').length,0);
 f.hoverChart(now);f.el('chart-dynamic-lines').onchange();f.doc.hidden=true;f.listeners.visibilitychange();f.renderChart();
 assert.equal(f.chartActions.filter(a=>a.type==='showTip').length,0);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('legend visibility immediately rescales a zoom without resurrecting hidden lines',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 const samples=[now-2000,now-1000,now].map((time_ms,i)=>({...snapshot.quote,time_ms,entry:-.00002+i*.00002,exit:10+i}));
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples})});
 f.el('chart-focus').value='both';
 f.el('chart-window').value='60';await f.refresh();f.zoomChart(99,100);f.paint();
 let option=f.charts.at(-1);assert.ok(option.yAxis.max({})>10);
 const name=option.series.find(s=>s.id==='exit').name,calls=f.calls.length;
 f.selectSeries(name,false);f.paint();option=f.charts.at(-1);
 assert.ok(option.yAxis.max({})<.0001);assert.ok(option.yAxis.min({})>-.0001);
 assert.equal(option.legend.selected[name],false);
 assert.notEqual(option.yAxis.axisLabel.formatter(-.00002),option.yAxis.axisLabel.formatter(.00002));
 assert.doesNotMatch(option.yAxis.axisLabel.formatter(-0),/^-/);
 assert.doesNotMatch(option.yAxis.axisLabel.formatter(-1e-12),/^-/);
 f.el('chart-dynamic-lines').onchange();assert.equal(f.charts.at(-1).legend.selected[name],false);
 assert.equal(f.calls.length,calls);
});

test('scrolling to a later legend page survives streamed quotes and line toggles',async()=>{
 const snapshot=nativeChartSnapshot(),q=snapshot.quote;
 Object.assign(q,{reference_ready:true,reference_entry:2,reference_exit:3});
 snapshot.strategy_runtime.dynamic_reference_enabled=true;
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
   '/api/trading/chart?minutes=60':()=>({samples:[q]})});
 f.el('chart-focus').value='midpoint';f.el('chart-window').value='60';
 await f.refresh();f.listeners.visibilitychange();await flushUI();f.paint();
 const legend=()=>f.charts.at(-1).legend;
 const name=legend().data[3];assert.match(name,/动态上限/);
 legend().scrollDataIndex=3;
 f.streams.at(-1).emit({samples:[{...q,time_ms:q.time_ms+25}]});f.paint();
 assert.equal(legend().scrollDataIndex,3);
 f.selectSeries(name,false);f.paint();
 assert.equal(legend().scrollDataIndex,3);assert.equal(legend().selected[name],false);
 f.el('chart-dynamic-lines').checked=false;f.el('chart-dynamic-lines').onchange();
 assert.equal(legend().scrollDataIndex,0);
});

test('zoomed native band uses its absolute edges and leaves invalid slices empty',async()=>{
 const snapshot=nativeChartSnapshot(),now=snapshot.quote.time_ms;
 const samples=[now-2000,now-1000,now].map((time_ms,i)=>({...snapshot.quote,time_ms,
  entry:-7.90005+i*.00001,exit:-7.89995+i*.00001}));
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples})});
 f.el('chart-focus').value='midpoint';
 f.el('chart-window').value='60';await f.refresh();f.zoomChart(99,100);f.paint();
 let option=f.charts.at(-1);
 assert.ok(option.yAxis.min({})< -7.90005);assert.ok(option.yAxis.max({})> -7.89993);
 assert.ok(option.yAxis.min({})> -7.901&&option.yAxis.max({})< -7.899);
 assert.match(option.tooltip.formatter([{seriesId:'midpoint',value:[now,-7.89998]}]),/-7\.90003/);
 // No nearby point or interpolation may fill a viewport with no samples.
 f.zoomChart(10,20);f.paint();option=f.charts.at(-1);
 assert.equal(option.yAxis.min({}),0);assert.equal(option.yAxis.max({}),1);
 assert.match(f.el('chart-scale-status').textContent,/暂无可见曲线数据/);
 assert.deepEqual(Array.from(option.series.find(s=>s.id==='band-base').data,p=>p[1]),samples.map(s=>s.entry));
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('grey intervals identify Lighter and show recorded ages and limits without accepting raw text',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);snapshot.quote.pair={exchange:'lighter'};
 const rows=[{...snapshot.quote,time_ms:now-2000},{...snapshot.quote,time_ms:now-1000,valid:false,
  quote_health:{issues:['A_STALE','LOCAL_SKEW','<img src=x>'],checked_ms:now-1000,
   a_age_ms:4200,b_age_ms:100,local_skew_ms:4100,max_quote_age_ms:3000,max_clock_skew_ms:2000}},
  snapshot.quote];
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,
  '/api/trading/chart?minutes=1440':()=>({samples:rows})});
 await f.el('trading-reconcile').onclick();
 const chart=f.charts.at(-1),line=chart.series[0],message=f.el('chart-gaps').textContent;
 assert.ok(line.markArea.data.some(x=>/Lighter报价过期/.test(x[0].name)));
 assert.ok(line.markArea.data.filter(x=>x[0].xAxis!==undefined).every(x=>x[0].label.show===false));
 assert.match(message,/Lighter报价过期、两侧报价不同步.*Lighter年龄 4,200 ms.*MT5年龄 100 ms.*年龄上限 3,000 ms.*收到时间差 4,100 ms.*时间差上限 2,000 ms/);
 const tooltip=chart.tooltip.formatter([{axisValue:now-1000,seriesName:'入场<img src=x>',value:[now-1000,null]}]);
 assert.match(tooltip,/区间内存在：Lighter报价过期.*最近无效采样/);
 for(const at of [now-2000,now-1001,now])
  assert.doesNotMatch(chart.tooltip.formatter([{axisValue:at,seriesName:'入场',value:[at,3]}]),/区间内存在/);
 assert.match(tooltip,/入场&lt;img src=x&gt;/);assert.doesNotMatch(tooltip,/<img|undefined|NaN/);
 const outside=chart.tooltip.formatter([{axisValue:now-3000,seriesName:'入场',value:[now-3000,3]}]);
 assert.doesNotMatch(outside,/区间内存在/);assert.match(outside,/3\.000/);
 assert.equal(chart.tooltip.formatter([]),'');
 f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({samples:[{...rows[1],time_ms:now+1}]});await flushUI();
 assert.match(f.el('quote-latency').textContent,/Lighter报价过期.*年龄上限 3,000 ms/);
 assert.doesNotMatch(f.el('quote-latency').textContent,/<img/);
});

test('diagnostic wrapper retains native price and terminal tooltip details',async()=>{
 const snapshot=nativeChartSnapshot(),now=snapshot.quote.time_ms;
 snapshot.quote.pair.endpoints={binance:{name:'平台甲<&'},mt5:{name:'平台乙'}};
 const rows=[{...snapshot.quote,time_ms:now-2000},{...snapshot.quote,time_ms:now-1000,valid:false,
  quote_health:{issues:['B_STALE'],checked_ms:now-1000,b_age_ms:4000,max_quote_age_ms:3000}},snapshot.quote];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:rows})});
 f.el('chart-focus').value='midpoint';
 f.el('chart-window').value='60';await f.refresh();
 const chart=f.charts.at(-1),hint=chart.tooltip.formatter([
  {seriesId:'midpoint',axisValue:now,value:[now,(snapshot.quote.entry+snapshot.quote.exit)/2]}]);
 assert.match(hint,/下沿 · 开仓 · 卖 平台甲&lt;&amp;／买 平台乙/);
 assert.doesNotMatch(hint,/区间内存在/);
 const gapHint=chart.tooltip.formatter([{seriesId:'midpoint',axisValue:now-1000,value:[now-1000,null]}]);
 assert.match(gapHint,/区间内存在：平台乙报价过期.*年龄 4,000 ms.*年龄上限 3,000 ms/);
 assert.match(hint,/仅表示当时报价条件/);assert.doesNotMatch(hint,/平台甲<&/);
});

function editableSnapshot(mode='group') {
 const snapshot=monitoredSnapshot();
 snapshot.state.groups=[{id:'g1',key:'a',mode:'live',status:'open',entry:5.7,lots:.01,qty:1,contract:100,
  parameters:{...JSON.parse(fs.readFileSync(path.join(__dirname,'../config.example.json'),'utf8')).strategy,exit_mode:mode},
  valuation:{fees:.3,remaining:{mt5:1,binance:1}}}];
 return snapshot;
}

test('existing group exits require a preview and explicit apply without saving main parameters',async()=>{
 const snapshot=editableSnapshot();let applied;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,'/api/trading/exit-rules':body=>{
   applied=body;return {...snapshot,message:'已更新所选已有组',state:{...snapshot.state,
     groups:[{...snapshot.state.groups[0],exit_rules_revision:1,parameters:{...snapshot.state.groups[0].parameters,...body.rules}}]}};
 }});
 await f.el('trading-reconcile').onclick();
 f.el('groups').querySelectorAll('[data-edit-exit]')[0].onclick();
 assert.equal(f.el('exit-rules-panel').open,true);
 assert.equal(f.el('exit-rule-group').value,'group:g1');
 assert.equal(f.el('exit-rule-take').value,'2');
 f.el('exit-rule-take').value='1.5';f.el('exit-rule-confirm').value='4';f.el('exit-rule-fields').oninput();
 assert.equal(f.el('exit-rule-apply').disabled,true);
 f.el('exit-rule-preview').onclick();
 assert.match(f.el('exit-rule-result').textContent,/#g1 原规则.*收窄 ≥ 2[\s\S]*修改为.*收窄 ≥ 1.5[\s\S]*可能立即触发平仓/);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,1);
 assert.equal(f.el('exit-rule-apply').disabled,false);
 await f.el('exit-rule-apply').onclick();
 assert.deepEqual(applied.groups,['g1']);assert.deepEqual(applied.expected_revisions,{g1:0});
 assert.equal(applied.rules.take_contraction_usd,1.5);assert.equal(applied.rules.exit_confirmation_ticks,4);
 assert.equal(f.el('exit-rule-apply').disabled,true);
 assert.equal(f.el('exit-rule-result').textContent,'已更新所选已有组');
 assert.ok(!f.calls.some(c=>c.url==='/api/config'||c.url.includes('/close')));
});

test('native exit editor previews the actual negative target and maps A B rebates',async()=>{
 const snapshot=editableSnapshot(),pair={type:'mt5_mt5',name:'A × B',short_symbol:'GC',long_symbol:'XAUUSD'};
 snapshot.pair=pair;const group=snapshot.state.groups[0];
 Object.assign(group,{pair,entry:-.55,direction:'forward',leg_contracts:{binance:100,mt5:100},
   costs:{mt5_short_rebate_percent:30,mt5_rebate_percent:50}});
 let applied;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,'/api/trading/exit-rules':body=>{
   applied=body;return {...snapshot,message:'已更新已有组'};
 }});
 await f.el('trading-reconcile').onclick();
 f.el('exit-rule-group').value='group:g1';f.el('exit-rule-load').onclick();
 assert.equal(f.el('exit-rule-binance-rebate').value,'30');assert.equal(f.el('exit-rule-mt5-rebate').value,'50');
 f.el('exit-rule-take').value='.5';f.el('exit-rule-binance-rebate').value='60';
 f.el('exit-rule-preview').onclick();
 assert.match(f.el('exit-rule-result').textContent,/A−B 平仓价差 ≤ -1\.05/);
 assert.match(f.el('exit-rule-result').textContent,/品种 A 60%.*品种 B 50%/);
 assert.match(f.el('exit-rule-result').textContent,/无手续费则返佣为 0/);
 await f.el('exit-rule-apply').onclick();
 assert.equal(applied.rules.take_contraction_usd,.5);
 assert.deepEqual(applied.rebates,{binance_rebate_percent:60,mt5_rebate_percent:50});
});

test('editing after preview and a newer server rule version both invalidate apply',async()=>{
 let snapshot=editableSnapshot();
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,'/api/trading/status':()=>snapshot});
 await f.el('trading-reconcile').onclick();
 f.el('exit-rule-group').value='group:g1';f.el('exit-rule-load').onclick();
 f.el('exit-rule-preview').onclick();assert.equal(f.el('exit-rule-apply').disabled,false);
 f.el('exit-rule-take').value='1';f.el('exit-rule-fields').oninput();assert.equal(f.el('exit-rule-apply').disabled,true);
 f.el('exit-rule-preview').onclick();
 snapshot={...snapshot,state:{...snapshot.state,groups:[{...snapshot.state.groups[0],exit_rules_revision:1}]}};
 await f.windowListeners['gold-config-saved']();
 assert.equal(f.el('exit-rule-apply').disabled,true);
 assert.equal(f.el('exit-rule-preview').disabled,true);
 assert.match(f.el('exit-rule-result').textContent,/已变化.*重新载入/);
 assert.equal(f.el('exit-rule-take').value,'1');
});

test('existing group rebate edit is previewed and changing it invalidates confirmation',async()=>{
 const snapshot=editableSnapshot();snapshot.state.groups[0].costs={binance_rebate_percent:20,mt5_rebate_percent:0};
 let applied;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,'/api/trading/exit-rules':body=>{applied=body;return {...snapshot,message:'已更新返佣'};}});
 await f.el('trading-reconcile').onclick();f.el('groups').querySelectorAll('[data-edit-exit]')[0].onclick();
 assert.equal(f.el('exit-rule-binance-rebate').value,'20');
 f.el('exit-rule-binance-rebate').value='30';f.el('exit-rule-mt5-rebate').value='50';
 f.el('exit-rule-preview').onclick();
 assert.match(f.el('exit-rule-result').textContent,/币安 20%.*MT5 0%[\s\S]*币安 30%.*MT5 50%/);
 assert.match(f.el('exit-rule-result').textContent,/计入净收益及平仓判断，非已到账/);
 f.el('exit-rule-binance-rebate').value='31';f.el('exit-rule-fields').oninput();
 assert.equal(f.el('exit-rule-apply').disabled,true);
 f.el('exit-rule-preview').onclick();await f.el('exit-rule-apply').onclick();
 assert.deepEqual(applied.rebates,{binance_rebate_percent:31,mt5_rebate_percent:50});
 assert.ok(!f.calls.some(c=>c.url==='/api/config'||c.url.includes('/close')));
});

test('invalid rebate percent prevents preview and applying a forged stale preview',async()=>{
 const f=pageFixture(false,{'/api/trading/reconcile':()=>editableSnapshot()});
 await f.el('trading-reconcile').onclick();f.el('groups').querySelectorAll('[data-edit-exit]')[0].onclick();
 for(const value of ['','101','-1','Infinity']){
  f.el('exit-rule-binance-rebate').value=value;f.el('exit-rule-preview').onclick();
  assert.equal(f.el('exit-rule-apply').disabled,true);assert.match(f.el('exit-rule-result').textContent,/返佣比例请填/);
 }
 assert.equal(f.calls.filter(c=>c.method==='POST').length,1);
});

test('verified commissions do not label expected cashback as settled profit',async()=>{
 const snapshot=editableSnapshot();const g=snapshot.state.groups[0];g.status='closed';
 g.costs={binance_rebate_percent:30,mt5_rebate_percent:0};
 g.valuation={fees:10,net_before_rebate:-2,net:1,estimated_rebate:3,costs_verified:true,remaining:{binance:0,mt5:0}};
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});await f.el('trading-reconcile').onclick();
 assert.match(f.el('groups').innerHTML,/已核验成交手续费 -10.00 USD/);
 assert.match(f.el('groups').innerHTML,/预计返佣 \+3.00 USD（未确认到账）/);
 assert.match(f.el('groups').innerHTML,/未含返佣净收益 -2.00 USD/);
 assert.match(f.el('groups').innerHTML,/平仓净收益 · 含预计返佣/);
 assert.match(f.el('pnl-stats').innerHTML,/已平仓净收益（含预计返佣）.*\+1.00 USD/);
 assert.match(f.el('pnl-stats').innerHTML,/预计返佣（未确认到账）.*\+3.00 USD/);
});

test('basket preview identifies every current member and unknown fills disable changes',async()=>{
 const snapshot=editableSnapshot('basket');snapshot.state.groups.push({...snapshot.state.groups[0],id:'g2'});
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});
 await f.el('trading-reconcile').onclick();
 assert.match(f.el('exit-rule-group').innerHTML,/整篮子.*全部 2 组/);
 assert.doesNotMatch(f.el('exit-rule-group').innerHTML,/group:g1/);
 f.el('exit-rule-group').value='basket';f.el('exit-rule-load').onclick();f.el('exit-rule-preview').onclick();
 assert.match(f.el('exit-rule-result').textContent,/#g1 原规则[\s\S]*#g2 原规则/);
 const unknown=pageFixture(false,{'/api/trading/reconcile':()=>({...snapshot,state:{...snapshot.state,
   orders:[{id:'unknown',group:'g1',leg:'mt5',result:{status:'unknown'}}]}})});
 await unknown.el('trading-reconcile').onclick();
 unknown.el('exit-rule-group').value='basket';unknown.el('exit-rule-group').onchange();
 assert.equal(unknown.el('exit-rule-load').disabled,true);
});

test('dedicated pause remains usable during another in-flight action and never closes positions',async()=>{
 const snapshot=editableSnapshot();snapshot.state.enabled=true;let finish;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,
  '/api/trading/pause':()=>({...snapshot,state:{...snapshot.state,enabled:false}}),
  '/api/trading/apply-entry':()=>new Promise(resolve=>{finish=resolve;})});
 await f.el('trading-reconcile').onclick();
 const pending=f.el('apply-entry').onclick();
 assert.equal(f.el('trading-pause').disabled,false);
 await f.el('trading-pause').onclick();
 assert.match(f.el('new-entry-status').textContent,/已暂停/);
 assert.ok(!f.calls.some(c=>c.url.includes('/close')));
 finish({...snapshot,state:{...snapshot.state,enabled:false}});await pending;
 assert.equal(f.el('trading-pause').textContent,'暂停新开仓');
});

test('failed pause keeps the running state and does not claim success',async()=>{
 const snapshot=editableSnapshot();snapshot.state.enabled=true;
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot,'/api/trading/status':()=>snapshot,
  '/api/trading/pause':()=>{throw Error('连接已断开');}});
 await f.el('trading-reconcile').onclick();await f.el('trading-pause').onclick();
 assert.match(f.el('new-entry-status').textContent,/运行中/);
 assert.match(f.el('trading-result').textContent,/暂停尚未确认/);
});

test('fees label estimates, platform-verified costs and paper results accurately',async()=>{
 for(const [mode,verified,label] of [['live',false,'成交手续费（含估算）'],['live',true,'已核验成交手续费'],['paper',false,'模拟成交手续费']]){
  const snapshot=editableSnapshot();snapshot.state.groups[0].mode=mode;
  snapshot.state.groups[0].valuation.costs_verified=verified;
  if(verified)snapshot.state.groups[0].valuation.fees=-.3;
  const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});
  await f.el('trading-reconcile').onclick();
  assert.ok(f.el('groups').innerHTML.includes(label));
  if(verified)assert.match(f.el('groups').innerHTML,/已核验成交手续费 \+0.30 USD/);
  assert.doesNotMatch(f.el('groups').innerHTML,/已由成交回报或平台记录确认/);
 }
});

test('opening fee verification is distinct from closing estimates and cumulative historical fees',async()=>{
 const snapshot=editableSnapshot();const g=snapshot.state.groups[0];
 g.mode='live';g.valuation={gross:1,net:-1,fees:1.66,fees_verified:true,costs_verified:false,
  estimated_exit_fee:1.62,estimated_exit_fee_binance:1.62,remaining:{binance:1,mt5:1}};
 snapshot.state.groups.push({id:'closed-history',status:'closed',mode:'live',parameters:{},
  valuation:{fees:3.28,costs_verified:true,remaining:{binance:0,mt5:0}}});
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});await f.el('trading-reconcile').onclick();
 assert.match(f.el('groups').innerHTML,/已核验成交手续费 -1.66 USD/);
 assert.match(f.el('groups').innerHTML,/预计平仓费 -1.62 USD/);
 assert.match(f.el('pnl-stats').innerHTML,/累计成交手续费（已核验）<\/span><strong>-4.94 USD/);
 assert.match(f.el('pnl-stats').innerHTML,/当前持仓预计平仓费<\/span><strong>-1.62 USD/);
});

test('recovered fill explicitly says positions are managed while new entries stay paused',async()=>{
 const now=Date.now();const snapshot=editableSnapshot();
 snapshot.state.enabled=false;snapshot.state.recovery=false;snapshot.state.boot_ms=now-10000;
 snapshot.state.last_pause={time_ms:now,reason_code:'ORDER_UNCONFIRMED'};
 snapshot.state.alarm='双边开仓已确认；新开仓仍暂停，核对后可手动启动';
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});await f.el('trading-reconcile').onclick();
 assert.match(f.el('trading-result').textContent,/已有仓位继续按退出规则管理/);
 assert.equal(f.calls.filter(c=>c.url==='/api/trading/start').length,0);
});

test('background external-close checks are distinguished from complete reconciliation and expire',async()=>{
 const snapshot=monitoredSnapshot();
 snapshot.state.groups=[{id:'external',status:'attention',external_attention:true,parameters:{},valuation:{remaining:{binance:1,mt5:0}}}];
 snapshot.state.recovery=true;snapshot.capabilities.reconciled=false;
 snapshot.external_close_status={time_ms:Date.now(),level:'warning',message:'已回补可确认成交；仍有剩余仓位，请核对后处理'};
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});
 await f.el('trading-reconcile').onclick();
 assert.match(f.el('position-check-status').textContent,/后台核对：已回补.*剩余仓位/);
 assert.match(f.el('records-position-check').textContent,/等待完整持仓对账/);
 assert.match(f.el('new-entry-status').textContent,/管理暂未恢复/);
 f.ageRisk(21000);
 assert.match(f.el('records-position-check').textContent,/后台核对：数据已过期/);
});

test('external fills show actual platform time and source without fabricated execution speed',async()=>{
 const snapshot=monitoredSnapshot();
 snapshot.state.groups=[{id:'external',status:'closed',external_close:true,mode:'live',contract:100,parameters:{},valuation:{remaining:{binance:0,mt5:0}}}];
 snapshot.state.orders=[{id:'manual',group:'external',leg:'mt5',action:'close',source:'external',symbol:'XAUUSD',created_ms:1000,requested:1,
  result:{status:'done',qty:1,price:4300,fee:.1,platform_time_ms:1000,reconcile_time_ms:9000}}];
 const f=pageFixture(false,{'/api/trading/reconcile':()=>snapshot});
 await f.el('trading-reconcile').onclick();
 const tables=f.el('orders').innerHTML;
 assert.match(tables,/平台外部平仓 · 已回补/);
 assert.match(tables,/平台成交时间 · 后台回补/);
 assert.doesNotMatch(tables,/查询确认 8000|适配器调用|意图→本机回报/);
});


test('completed protective unwind stays visibly paused and requires manual start',async()=>{
 const now=Date.now();
 const snapshot={connected:true,capabilities:{mode:'live',live_orders:true,reconciled:true},
  state:{enabled:false,recovery:false,boot_ms:now-10000,last_start_ms:now-5000,
   alarm:'开仓确认窗口已结束，正在保护性平仓',
   last_pause:{time_ms:now-3000,reason_code:'ENTRY_WINDOW_EXPIRED'},
   groups:[{id:'g1',status:'closed',parameters:{},valuation:{remaining:{binance:0,mt5:0}}}],orders:[]}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const text=f.el('trading-result').textContent;
 assert.match(text,/自动开仓已暂停/);
 assert.match(text,/已完成保护性处理/);
 assert.match(text,/手动恢复/);
 assert.doesNotMatch(text,/尚未启动自动开仓|正在保护性平仓/);
 assert.equal(f.el('trading-toggle').disabled,false);
 assert.equal(f.calls.filter(c=>c.url==='/api/trading/start').length,0);
});

test('fresh idle, manual pause, and resumed running remain distinct',async()=>{
 const now=Date.now();
 let snapshot={connected:true,capabilities:{mode:'live',reconciled:true},
  state:{enabled:false,recovery:false,groups:[],orders:[]}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('trading-result').textContent,/尚未启动自动开仓/);
 snapshot.state.last_pause={time_ms:now,reason_code:'USER_PAUSE'};
 await f.refresh();assert.match(f.el('trading-result').textContent,/已手动暂停新开仓/);
 snapshot.state.enabled=true;
 await f.refresh();assert.match(f.el('trading-result').textContent,/自动开仓运行中/);
 assert.doesNotMatch(f.el('trading-result').textContent,/已手动暂停新开仓/);
});


test('unresolved attention group never claims protective handling is complete',async()=>{
 const f=pageFixture(false,{'/api/trading/status':()=>({connected:true,
  capabilities:{mode:'live',reconciled:false},state:{enabled:false,recovery:true,
   alarm:'第二腿状态未知，正在保护性平仓',
   groups:[{id:'g1',status:'attention',parameters:{}}],orders:[]}})});
 await f.refresh();
 assert.doesNotMatch(f.el('trading-result').textContent,/已完成保护性处理/);
 assert.match(f.el('trading-result').textContent,/等待持仓对账/);
 assert.equal(f.el('trading-toggle').disabled,true);
});

test('MT5 confirmation stage is visible only for an active group and never starts trading',async()=>{
 const snapshot={connected:true,capabilities:{mode:'live',reconciled:false},
  state:{enabled:false,recovery:true,groups:[{id:'g1',status:'attention',parameters:{}}],
   orders:[{id:'o1',group:'g1',leg:'mt5',action:'open',requested:1,
    result:{status:'unknown',qty:0,price:0},reconcile:{last_query:{confirmation:{stage:'order_history_missing'}}}}]}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('trading-result').textContent,/MT5 成交仍未确认/);
 assert.match(f.el('trading-result').textContent,/历史订单/);
 assert.equal(f.el('trading-toggle').disabled,true);
 assert.equal(f.calls.filter(c=>c.url==='/api/trading/start'||c.url==='/api/trading/close').length,0);
 snapshot.state.groups[0].status='closed';await f.refresh();
 assert.doesNotMatch(f.el('trading-result').textContent,/MT5 成交仍未确认/);
});

test('close retry exhaustion keeps platform and old exposure in the hover hint after backfill',async()=>{
 const group={id:'g-retry',status:'attention',qty:1,lots:.01,contract:100,parameters:{unwind_slippage_usd:2},
  valuation:{remaining:{binance:1,mt5:0}},close_attempts:{binance:3,mt5:1},
  close_halt:{leg:'binance',retry_limit:3,remaining_binance:1,remaining_mt5:0},
  close_protection:{remaining_binance:1,remaining_mt5:0}};
 const snapshot={connected:true,capabilities:{mode:'live',reconciled:true},
  state:{enabled:false,recovery:false,groups:[group],orders:[]}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('groups').innerHTML,/币安平仓请求达到本组每个平台 3 次上限/);
 assert.match(f.el('groups').innerHTML,/当时剩余币安 1 XAU、MT5 0 盎司/);
 assert.match(f.el('groups').innerHTML,/保护滑点 2 USD/);
 assert.match(f.el('groups').innerHTML,/重试平仓/);
 group.status='closed';group.valuation.remaining={binance:0,mt5:0};await f.refresh();
 assert.match(f.el('groups').innerHTML,/上次自动减仓停止/);
 assert.match(f.el('groups').innerHTML,/当前已确认本组双边平仓/);
 assert.equal(f.calls.filter(c=>c.url==='/api/trading/start'||c.url==='/api/trading/close').length,0);
});

function changeRecordPage(f,key,page) {
  f.el('view-records').onclick({target:{closest:()=>({disabled:false,dataset:{recordTable:key,recordPage:String(page)}})}});
}
const recordBodies=html=>[...html.matchAll(/<tbody>([\s\S]*?)<\/tbody>/g)].map(m=>m[1]);

test('record pagination is independent, survives refresh, clamps after removal, and leaves totals global',async()=>{
  const snapshot=monitoredSnapshot();
  snapshot.state.groups=Array.from({length:25},(_,i)=>({id:'g'+(i+1),status:'closed',parameters:{},valuation:{net:1,remaining:{}}}));
  snapshot.state.orders=Array.from({length:125},(_,i)=>({id:'o'+(i+1),group:'g1',leg:'binance',action:'open',result:{status:'done',qty:1,price:100}}));
  const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
  assert.equal((recordBodies(f.el('groups').innerHTML)[0].match(/<tr>/g)||[]).length,10);
  assert.match(f.el('groups').innerHTML,/#g25/);assert.doesNotMatch(f.el('groups').innerHTML,/#g15</);
  assert.match(f.el('pnl-stats').innerHTML,/已平仓净收益.*\+25\.00 USD/);
  const calls=f.calls.length;
  changeRecordPage(f,'groups',2);
  assert.match(f.el('groups').innerHTML,/第 2 \/ 3 页/);assert.match(f.el('groups').innerHTML,/#g15</);
  assert.match(f.el('orders').innerHTML,/第 1 \/ 13 页/);
  changeRecordPage(f,'orders',13);
  assert.equal(f.calls.length,calls,'paging must not request any platform or trading endpoint');
  assert.match(f.el('orders').innerHTML,/>o1</);assert.match(f.el('orders').innerHTML,/当前 121–125 条/);
  await f.refresh();
  assert.match(f.el('groups').innerHTML,/第 2 \/ 3 页/);assert.match(f.el('orders').innerHTML,/第 13 \/ 13 页/);
  snapshot.state.groups=snapshot.state.groups.slice(0,3);await f.refresh();
  assert.match(f.el('groups').innerHTML,/第 1 \/ 1 页/);assert.match(f.el('groups').innerHTML,/#g1</);
});

test('all three platform snapshot tables have independent read-only pagination',async()=>{
  const snapshot=monitoredSnapshot(),report=snapshot.position_report;
  report.binance=Array.from({length:12},(_,i)=>({positionSide:'SHORT',positionAmt:-1,entryPrice:4100+i}));
  report.mt5=Array.from({length:24},(_,i)=>({ticket:'ticket-'+(i+1),side:0,lots:.01,price_open:4000,managed:true}));
  report.binance_orders=Array.from({length:21},(_,i)=>({orderId:'pending-'+(i+1),side:'SELL',type:'LIMIT',origQty:1,executedQty:0,price:4200,status:'NEW'}));
  const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
  assert.deepEqual(recordBodies(f.el('platform-positions').innerHTML).map(body=>(body.match(/<tr>/g)||[]).length),[10,10,10]);
  const calls=f.calls.length;changeRecordPage(f,'mt5-positions',3);
  let bodies=recordBodies(f.el('platform-positions').innerHTML);
  assert.match(bodies[1],/ticket-21/);assert.doesNotMatch(bodies[1],/ticket-1</);assert.match(bodies[2],/pending-1</);
  changeRecordPage(f,'binance-orders',3);changeRecordPage(f,'binance-positions',2);
  bodies=recordBodies(f.el('platform-positions').innerHTML);
  assert.deepEqual(bodies.map(body=>(body.match(/<tr>/g)||[]).length),[2,4,1]);
  assert.match(bodies[1],/ticket-21/);assert.match(bodies[2],/pending-21/);
  assert.equal(f.calls.length,calls);
  await f.refresh();assert.match(recordBodies(f.el('platform-positions').innerHTML)[1],/ticket-21/);
});

test('group details are escaped hover hints while unresolved exposure remains visibly unknown',async()=>{
  const snapshot=unknownSnapshot('attention');
  snapshot.state.groups[0].reason='拒单 <script>bad()</script> "原因"';
  snapshot.state.groups[0].execution_warning='等待平台成交回执';
  const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
  const html=f.el('groups').innerHTML,visible=recordBodies(html)[0].replace(/<[^>]+>/g,'');
  assert.match(visible,/成交待确认/);assert.match(visible,/币安 待核对MT5 待核对/);
  assert.doesNotMatch(visible,/等待平台成交回执|拒单|实际待核对|实盘估算/);
  assert.match(html,/data-record-hint="[^"]*等待平台成交回执/);
  assert.match(html,/data-record-hint="[^"]*原因：拒单 &lt;script&gt;/);
  assert.doesNotMatch(html,/<script>bad/);assert.match(html,/tabindex="0"[^>]*aria-label=/);
});

test('record hints appear on hover or keyboard focus and dismiss on Escape and workspace change',async()=>{
  const f=pageFixture();const target={dataset:{recordHint:'订单尚未确认，请核对平台持仓',recordHintKey:'g1-status'},getBoundingClientRect:()=>({left:20,bottom:60,top:40})};
  f.el('view-records').onpointerover({target:{closest:()=>target}});
  assert.equal(f.el('record-tooltip').hidden,false);assert.match(f.el('record-tooltip').textContent,/订单尚未确认/);
  f.listeners.keydown({key:'Escape'});assert.equal(f.el('record-tooltip').hidden,true);
  f.el('view-records').onfocusin({target:{closest:()=>target}});assert.equal(f.el('record-tooltip').hidden,false);
  f.windowListeners['gold-workspace-changed']();assert.equal(f.el('record-tooltip').hidden,true);
});


test('closed group reason hint shows trigger profit separately from final result',async()=>{
 const snapshot=unknownSnapshot('closed');
 snapshot.state.orders=[];
 Object.assign(snapshot.state.groups[0],{reason:'逐组止盈',exit_decision:{signal_spread:.5,contraction:2.1,
  estimated_net:.2,estimated_rebate:1.2,min_net_profit:0,require_net_profit:true}});
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const html=f.el('groups').innerHTML;
 assert.match(html,/data-record-hint="[^"]*原因：逐组止盈[^"]*触发时[^"]*预估净收益/);
 assert.match(html,/实际成交与费用可能改变最终结果/);
});


test('native connection phase stays visible while connect request is in flight',async()=>{
 let finish;
 const snapshot={connected:false,connection_attempt:{state:'connecting',stage:'读取双品种首轮报价',elapsed_ms:12000},
   state:{enabled:false,groups:[],orders:[],alarm:''},capabilities:{mode:'live',reconciled:false}};
 const f=pageFixture(false,{'/api/trading/connect':()=>new Promise(resolve=>{finish=resolve;}),'/api/trading/status':()=>snapshot});
 const pending=f.el('trading-connect').onclick();await flushUI();await f.refresh();
 assert.match(f.el('trading-result').textContent,/正在连接：读取双品种首轮报价.*12.0 秒/);
 assert.match(f.el('new-entry-status').textContent,/等待连接完成/);
 assert.equal(f.el('trading-toggle').disabled,true);
 finish({...snapshot,connected:true,connection_attempt:{state:'connected'},state:{enabled:false,groups:[],orders:[]}});
 await pending;
 assert.match(f.el('trading-result').textContent,/等待持仓对账/);
});

test('connect timeout refreshes final backend outcome and does not claim a failed connection',async()=>{
 const f=pageFixture(false,{
   '/api/trading/connect':()=>{throw Object.assign(Error('aborted'),{name:'AbortError'});},
   '/api/trading/status':()=>({connected:true,connection_attempt:{state:'connected',started_ms:f.now()},state:{enabled:false,groups:[],orders:[]},capabilities:{mode:'live',reconciled:false}})
 });
 await f.el('trading-connect').onclick();
 assert.match(f.el('trading-result').textContent,/已连接，等待持仓对账/);
 assert.doesNotMatch(f.el('trading-result').textContent,/本次操作未完成|超过 30 秒/);
 assert.equal(f.el('trading-reconcile').disabled,false);
});

test('timed out native connection remains pending then clears timeout after backend completion',async()=>{
 const snapshot={connected:false,connection_attempt:{state:'connecting',stage:'初始化 MT5 行情会话',elapsed_ms:23000},state:{groups:[],orders:[]}};
 const f=pageFixture(false,{
   '/api/trading/connect':()=>{throw Object.assign(Error('aborted'),{name:'AbortError'});},
   '/api/trading/status':()=>snapshot
 });
 await f.el('trading-connect').onclick();
 assert.match(f.el('trading-result').textContent,/后台连接结果尚待确认/);
 assert.equal(f.el('trading-connect').disabled,true);assert.equal(f.el('trading-toggle').disabled,true);
 snapshot.connected=true;snapshot.connection_attempt={state:'connected',started_ms:f.now()};
 await f.refresh();
 assert.doesNotMatch(f.el('trading-result').textContent,/本次操作未完成|超时/);
 assert.equal(f.el('trading-connect').disabled,false);
});

test('failed native first quote shows phase and suppresses stale connected alarm',async()=>{
 const snapshot={connected:false,connection_attempt:{state:'failed',message:'双品种连接失败（读取双品种首轮报价）：MT5 请求超时'},
   state:{enabled:false,groups:[],orders:[],alarm:'双品种已连接；启动新开仓前请核对持仓'}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/connect':()=>{throw Error(snapshot.connection_attempt.message);}});
 await f.el('trading-connect').onclick();await f.refresh();
 assert.match(f.el('trading-result').textContent,/未连接，不能开仓.*读取双品种首轮报价/);
 assert.equal(f.el('trading-result').textContent.split('读取双品种首轮报价').length,2);
 assert.doesNotMatch(f.el('trading-result').textContent,/双品种已连接/);
 assert.equal(f.el('trading-toggle').disabled,true);
 delete snapshot.connection_attempt;await f.refresh();
 assert.doesNotMatch(f.el('trading-result').textContent,/双品种已连接/);
});


test('connect timeout never treats the previous successful attempt as this request success',async()=>{
 const snapshot={connected:true,connection_attempt:{state:'connected',started_ms:1},state:{groups:[],orders:[]}};
 const f=pageFixture(false,{
   '/api/trading/connect':()=>{throw Object.assign(Error('aborted'),{name:'AbortError'});},
   '/api/trading/status':()=>snapshot
 });
 await f.el('trading-connect').onclick();
 assert.match(f.el('trading-result').textContent,/后台连接结果尚待确认/);
 snapshot.connection_attempt={state:'failed',started_ms:f.now(),message:'双品种连接失败（读取账户与交易权限）：读取超时'};
 await f.refresh();
 assert.match(f.el('trading-result').textContent,/读取账户与交易权限/);
 assert.doesNotMatch(f.el('trading-result').textContent,/后台连接结果尚待确认/);
});

test('historical reference stays separate from executable prices and order decisions',async()=>{
 const now=Date.now();
 const reference={state:'ready',period:'M5',interval_ms:300000,source:'MT5 双品种收盘价',
  samples:[{time_ms:now-600000,spread:500}],coverage_start:now-600000,coverage_end:now-300000,
  stats:{count:1,minimum:500,maximum:500,median:500,p10:500,p90:500}};
 const f=pageFixture(false,{'/api/trading/chart?minutes=10080':()=>({samples:[],reference})});
 f.el('chart-window').value='10080';await f.el('chart-window').onchange();
 const chart=f.charts.at(-1);
 assert.equal(chart.series.find(s=>s.id==='reference').data[0][1],500);
 assert.equal(chart.series.find(s=>s.id==='entry').data.length,0);
 assert.equal(chart.series.find(s=>s.id==='exit').data.length,0);
 assert.ok(!f.el('spread-stats').innerHTML.includes('500'));
 assert.match(f.el('chart-reference-stats').textContent,/历史收盘参考区间.*500/);
 assert.match(f.el('chart-reference-status').textContent,/MT5 双品种收盘价/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('seven-day history error survives live repaints and recovers automatically alongside local rows',async()=>{
 const now=Date.now(),day=86400000;
 let fail=true;
 const f=pageFixture(false,{'/api/trading/chart?minutes=10080':()=>{
  if(fail)throw Error('本机连接中断');
  return {samples:[{time_ms:now-day/2,entry:-17,exit:-16}],reference:{state:'ready',period:'M5',interval_ms:300000,
   message:'已补取双边参考',samples:[{time_ms:now-6*day,spread:-19},{time_ms:now-6*day+300000,spread:-18}]}};
 }});
 f.el('chart-window').value='10080';await f.el('chart-window').onchange();
 f.paint();f.el('chart-focus').onchange();
 assert.match(f.el('chart-reference-status').textContent,/7 天.*本机连接中断.*自动重试/);
 fail=false;await f.refresh();
 assert.match(f.el('chart-reference-status').textContent,/已补取双边参考/);
 assert.doesNotMatch(f.el('chart-reference-status').textContent,/连接中断/);
 const series=f.charts.at(-1).series;
 assert.equal(series.find(s=>s.id==='reference').data.length,2);
 assert.equal(series.find(s=>s.id==='entry').data.length,1);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('pending reference fetch refreshes until ready and errors do not pause execution',async()=>{
 let loading=true;
 const f=pageFixture(false,{'/api/trading/chart?minutes=1440':()=>({samples:[],reference:loading?
  {state:'loading',message:'正在后台补取平台历史',samples:[]}:
  {state:'error',message:'历史时基尚未确认',samples:[]}})});
 f.el('chart-window').value='1440';await f.refresh();
 assert.match(f.el('chart-reference-status').textContent,/后台补取/);
 f.listeners.visibilitychange();await flushUI();f.streams.at(-1).onopen();
 loading=false;await f.refresh();
 assert.match(f.el('chart-reference-status').textContent,/历史时基尚未确认/);
 const reads=f.calls.filter(c=>c.url.includes('chart?')).length;
 await f.refresh();assert.equal(f.calls.filter(c=>c.url.includes('chart?')).length,reads);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('disabling history reference clears the line without changing trading state',async()=>{
 const f=pageFixture(false,{'/api/trading/chart?minutes=60&reference=0':()=>({samples:[],reference:{state:'disabled',message:'已关闭',samples:[]}})});
 f.el('chart-window').value='60';f.el('chart-reference-enabled').checked=false;
 await f.el('chart-reference-enabled').onchange();
 assert.match(f.el('chart-reference-status').textContent,/已关闭/);
 assert.equal(f.charts.at(-1).series.find(s=>s.id==='reference').data.length,0);
 assert.equal(f.calls.at(-1).url,'/api/trading/chart?minutes=60&reference=0');
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('late reference result cannot overwrite a newly selected observation window',async()=>{
 let finish;
 const f=pageFixture(false,{
  '/api/trading/chart?minutes=10080':()=>new Promise(r=>{finish=r;}),
  '/api/trading/chart?minutes=60':()=>({samples:[],reference:{state:'ready',message:'新窗口',samples:[]}})});
 f.el('chart-window').value='10080';const old=f.el('chart-window').onchange();
 f.el('chart-window').value='60';await f.el('chart-window').onchange();
 finish({samples:[],reference:{state:'ready',message:'旧窗口',samples:[]}});await old;
 assert.match(f.el('chart-reference-status').textContent,/新窗口/);
 assert.equal(f.charts.at(-1).xAxis.max-f.charts.at(-1).xAxis.min,3600000);
});


test('reverse MT5 rows, fills and chart targets use the saved direction and canonical A minus B',async()=>{
 const now=Date.now(),pair={type:'mt5_mt5',short_symbol:'FUT',long_symbol:'SPOT',name:'双品种'};
 const group={id:'reverse-1',pair,key:'a',symbol:'FUT',mt5_symbol:'SPOT',status:'open',direction:'reverse',mode:'paper',opened_ms:now-1000,lots:.01,qty:.01,
  entry:9.8,leg_contracts:{binance:100,mt5:10},costs:{usdt_usd:1},parameters:{target_mode:'contraction',take_contraction_usd:2,exit_mode:'group'},
  valuation:{gross:0,fees:.08,estimated_exit_fee:.08,net:-.16,net_before_rebate:-.16,remaining:{binance:.01,mt5:.01}}};
 const q={key:'a',pair,time_ms:now,entry:-10,exit:-9.8,binance:{bid:90,ask:90.1,time_ms:now},mt5:{bid:99.9,ask:100,time_ms:now}};
 const orders=['binance','mt5'].map((leg,i)=>({id:'open-'+i,group:group.id,leg,action:'open',native_position_side:i,symbol:i?'SPOT':'FUT',requested:.01,created_ms:now-1000,signal_spread:9.8,actual_spread:9.7,spread_slippage:-.1,result:{status:'done',qty:.01,price:i?99.9:90.1}}));
 const state={enabled:true,groups:[group],orders};
 const snapshot={connected:true,pair,quote:q,state,strategy_runtime:{direction_mode:'auto',entry_spread_usd:5,entry_lower_usd:-5},capabilities:{reconciled:true,mode:'paper'}};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,'/api/trading/reconcile':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[{...q,time_ms:now-1000},q]})});
 f.el('chart-window').value='60';await f.refresh();
 assert.match(f.el('groups').innerHTML,/买 FUT \/ 卖 SPOT/);
 assert.match(f.el('orders').innerHTML,/开仓 · 买入/);assert.match(f.el('orders').innerHTML,/开仓 · 卖出/);
 assert.match(f.el('native-direction-status').textContent,/锁定买 FUT／卖 SPOT/);
 assert.match(f.el('orders').innerHTML,/-9.8[\s\S]*-9.7[\s\S]*偏移 \+0.1/);
 assert.match(f.el('live-distance').textContent,/0 USD · 买 FUT／卖 SPOT/);
 assert.match(f.el('live-opportunity').textContent,/买 FUT／卖 SPOT达到阈值/);
 f.el('chart-focus').value='auto';f.el('chart-focus').onchange();
 const series=f.charts.at(-1).series,marks=series.find(s=>s.id==='entry').markLine.data;
 assert.ok(marks.some(m=>Math.abs(m.yAxis-(-7.8))<1e-8));
 // Auto focus shows reverse exits (entry side); reverse entry's lower bound
 // belongs to the other quote side and must not masquerade as an exit target.
 assert.ok(!marks.some(m=>m.yAxis===-5));
 assert.equal(series.find(s=>s.id==='exit').data.length,0);
 assert.match(f.el('chart-focus-description').textContent,/已有持仓：买 FUT／卖 SPOT/);
 assert.ok(series.find(s=>s.id==='open').data.some(p=>p.value[1]===-9.8));
});

test('disconnected native pair shows pending settings without NaN or an effective direction',async()=>{
 const f=pageFixture(false,{'/api/trading/status':()=>({connected:false,pair:{type:'mt5_mt5'},strategy_runtime:null,state:{groups:[],orders:[]}})});
 await f.refresh();
 assert.match(f.el('native-direction-status').textContent,/尚未连接/);
 assert.equal(f.el('entry-lower-effective').textContent,'当前生效下限：未连接');
 assert.doesNotMatch(f.el('native-direction-status').textContent,/NaN|生效模式/);
});

function nativeChartSnapshot() {
 const now=Date.now(),pair={type:'mt5_mt5',short_symbol:'GC',long_symbol:'XAUUSD.s'};
 const quote={key:'native-chart',pair,time_ms:now,entry:2.43,exit:3.02,
  binance:{bid:3873,ask:3873.3,time_ms:now},mt5:{bid:3870.28,ask:3870.57,time_ms:now}};
 return {connected:true,pair,quote,state:{enabled:true,groups:[],orders:[]},
  strategy_runtime:{direction_mode:'auto',entry_spread_usd:3,entry_lower_usd:2.1},capabilities:{reconciled:true,mode:'paper'}};
}

test('pool chart shows reached-price blocker and only locks directions for its own pair',async()=>{
 const snapshot=nativeChartSnapshot();snapshot.quote.entry=3.2;
 snapshot.pool={chart_pair:'t1~t2',candidates:[{edge:'t1~t2',direction:'forward',ready:false,reason:'开仓冷却中'}]};
 snapshot.state.groups=[{id:'other',key:'other-pair',pair:snapshot.pair,status:'open',direction:'reverse',
  entry:0,qty:.01,lots:.01,leg_contracts:{binance:100,mt5:100},costs:{},parameters:{target_mode:'contraction',take_contraction_usd:1},valuation:{}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-window').value='60';await f.refresh();
 assert.match(f.el('spread-stats').innerHTML,/已到价；当前候选阻拦：开仓冷却中/);
 assert.doesNotMatch(f.el('spread-stats').innerHTML,/被持仓锁定/);
 assert.match(f.el('chart-focus-description').textContent,/切换视角仅改变图表，不改变买卖方式/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('native single-line view never treats the other quote touching the upper bound as an entry',async()=>{
 const snapshot=nativeChartSnapshot();
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-window').value='60';f.el('chart-focus').value='auto';await f.refresh();
 const chart=f.charts.at(-1),entry=chart.series.find(s=>s.id==='entry'),exit=chart.series.find(s=>s.id==='exit');
 assert.equal(entry.data.length,1);assert.equal(entry.data[0][1],2.43);assert.equal(exit.data.length,0);
 assert.ok(entry.markLine.data.some(m=>m.yAxis===3));
 assert.ok(chart.yAxis.max({min:2.4,max:2.5})>3); // Keep the bound on-screen in single-line view.
 assert.equal(entry.markArea.data.length,0); // No full-width trigger shading.
 assert.match(f.el('spread-stats').innerHTML,/卖 GC／买 XAUUSD.s[\s\S]*还差 0.57/);
 assert.match(f.el('spread-stats').innerHTML,/买 GC／卖 XAUUSD.s[\s\S]*还差 0.92/);
 const hint=chart.tooltip.formatter([{seriesId:'entry',value:[snapshot.quote.time_ms,2.43]}]);
 assert.match(hint,/卖 GC／买 XAUUSD.s[^<]*2.430[^<]*≥ 3.000：未达到/);
 assert.match(hint,/买 GC／卖 XAUUSD.s[^<]*3.020[^<]*≤ 2.100：未达到/);
 assert.match(hint,/两侧报价差：0.590/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
 // A delayed stream tick must not override a newer status quote in the cards.
 f.listeners.visibilitychange();await flushUI();
 f.streams.at(-1).emit({samples:[{...snapshot.quote,time_ms:snapshot.quote.time_ms+1,entry:2.44}]});await flushUI();
 snapshot.quote={...snapshot.quote,time_ms:snapshot.quote.time_ms+2,entry:2.5};await f.refresh();
 assert.match(f.el('spread-stats').innerHTML,/卖 GC／买 XAUUSD.s[^]*?<strong>2.500<\/strong>/);
});

test('native chart perspective switches quote sides and bounds locally without trading or history calls',async()=>{
 const snapshot=nativeChartSnapshot(),f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-window').value='60';await f.refresh();const calls=f.calls.length;
 f.el('chart-focus').value='reverse';f.el('chart-focus').onchange();
 let chart=f.charts.at(-1);
 assert.equal(chart.series.find(s=>s.id==='entry').data.length,0);
 assert.equal(chart.series.find(s=>s.id==='exit').data[0][1],3.02);
 assert.deepEqual(Array.from(chart.series.find(s=>s.id==='exit').markLine.data,m=>m.yAxis),[2.1]);
 f.el('chart-focus').value='both';f.el('chart-focus').onchange();chart=f.charts.at(-1);
 assert.equal(chart.series.find(s=>s.id==='entry').data.length,1);
 assert.equal(chart.series.find(s=>s.id==='exit').data.length,1);
 assert.equal(f.calls.length,calls);
 await f.refresh();assert.equal(f.el('chart-focus').value,'both');
 assert.equal(snapshot.state.enabled,true);assert.equal(snapshot.strategy_runtime.direction_mode,'auto');
});

test('native auto focus follows held forward exit quote and puts its target only on that side',async()=>{
 const snapshot=nativeChartSnapshot();snapshot.state.groups=[{id:'held',pair:snapshot.pair,status:'open',direction:'forward',
  entry:3.5,qty:.01,lots:.01,leg_contracts:{binance:100,mt5:100},costs:{},
  parameters:{target_mode:'contraction',take_contraction_usd:1},valuation:{}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-window').value='60';f.el('chart-focus').value='auto';await f.refresh();
 let chart=f.charts.at(-1);
 assert.equal(chart.series.find(s=>s.id==='entry').data.length,0);
 assert.ok(chart.series.find(s=>s.id==='exit').markLine.data.some(m=>m.yAxis===2.5));
 assert.ok(!chart.series.find(s=>s.id==='exit').markLine.data.some(m=>m.yAxis===2.1));
 assert.match(f.el('chart-focus-description').textContent,/已有持仓：卖 GC／买 XAUUSD.s/);
 f.el('chart-focus').value='forward';f.el('chart-focus').onchange();chart=f.charts.at(-1);
 assert.ok(!chart.series.find(s=>s.id==='entry').markLine.data.some(m=>m.yAxis===2.5));
 assert.match(f.el('chart-focus-description').textContent,/不含另一侧平仓目标/);
 snapshot.state.groups[0].status='closed';f.el('chart-focus').value='auto';await f.refresh();
 assert.equal(f.charts.at(-1).series.find(s=>s.id==='entry').data.length,1);
});


test('native midpoint band preserves negative values, zero crossings and missing intervals',async()=>{
 const snapshot=nativeChartSnapshot(),at=snapshot.quote.time_ms;
 const samples=[[-10,-8],[-1,1],[8,10]].map(([entry,exit],i)=>({...snapshot.quote,time_ms:at-4000+i*1000,entry,exit}));
 samples.push({...snapshot.quote,time_ms:at-1000,valid:false},{...snapshot.quote});
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples})});
 f.el('chart-focus').value='midpoint';
 f.el('chart-window').value='60';await f.refresh();
 const chart=f.charts.at(-1),middle=chart.series.find(s=>s.id==='midpoint'),base=chart.series.find(s=>s.id==='band-base'),band=chart.series.find(s=>s.id==='band-width');
 assert.deepEqual(Array.from(middle.data.slice(0,3),p=>p[1]),[-9,0,9]);
 assert.deepEqual(Array.from(base.data.slice(0,3),p=>p[1]),[-10,-1,8]);
 assert.deepEqual(Array.from(band.data.slice(0,3),p=>p[1]),[2,2,2]);
 assert.equal(band.stackStrategy,'all');assert.equal(base.stackStrategy,'all');
 assert.ok(middle.data.some(p=>p[1]===null));assert.ok(base.data.some(p=>p[1]===null));assert.ok(band.data.some(p=>p[1]===null));
 assert.equal(chart.series.find(s=>s.id==='entry').data.length,0);
 assert.equal(chart.series.find(s=>s.id==='exit').data.length,0);
 assert.ok(middle.markLine.data.some(m=>m.yAxis===3&&m.label.formatter==='整条带 ≥ 3.00 → 卖 GC／买 XAUUSD.s'));
 assert.ok(middle.markLine.data.some(m=>m.yAxis===2.1&&m.label.formatter==='整条带 ≤ 2.10 → 买 GC／卖 XAUUSD.s'));
 const hint=chart.tooltip.formatter([{seriesId:'midpoint',value:middle.data[0]}]);
 assert.match(hint,/中间价差（参考）：-9.000/);assert.match(hint,/卖 GC／买 XAUUSD.s[^<]*-10.000/);assert.match(hint,/买 GC／卖 XAUUSD.s[^<]*-8.000/);
 assert.match(f.el('chart-focus-description').textContent,/主线碰线不代表可以开仓/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('midpoint held-position target identifies the executable band edge',async()=>{
 const snapshot=nativeChartSnapshot();snapshot.state.groups=[{id:'held',status:'open',direction:'forward',entry:3.5,
  parameters:{target_mode:'contraction',take_contraction_usd:1},valuation:{}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-focus').value='midpoint';
 f.el('chart-window').value='60';await f.refresh();
 const marks=f.charts.at(-1).series.find(s=>s.id==='midpoint').markLine.data;
 assert.ok(marks.some(m=>m.yAxis===2.5&&/上沿/.test(m.name)));
 assert.ok(!marks.some(m=>m.yAxis===2.1));
});


test('native chart names follow the displayed terminals and stay escaped when switching pairs',async()=>{
 const snapshot=nativeChartSnapshot();
 snapshot.pair={...snapshot.pair,endpoints:{binance:{name:'全局旧平台'},mt5:{name:'另一旧平台'}}};
 snapshot.quote.pair={...snapshot.quote.pair,endpoints:{binance:{name:'平台甲<&'},mt5:{name:'平台乙'}}};
 snapshot.pool={chart_pair:'t1~t2',candidates:[]};
 snapshot.state.groups=[{id:'unrelated',key:'another-pair',pair:snapshot.pair,status:'open',direction:'reverse',entry:1,
  qty:.01,lots:.01,leg_contracts:{binance:100,mt5:100},costs:{},parameters:{},valuation:{}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-focus').options=[{value:'forward'},{value:'reverse'}];
 f.el('direction-mode').options=[{value:'auto'},{value:'forward'},{value:'reverse'}];
 f.el('chart-focus').value='midpoint';
 f.el('chart-window').value='60';await f.refresh();
 assert.equal(f.el('live-entry-label').textContent,'卖 平台甲<&／买 平台乙');
 assert.equal(f.el('chart-focus').options[0].textContent,'卖 平台甲<&／买 平台乙');
 assert.equal(f.el('direction-mode').options[2].textContent,'买 平台甲<&／卖 平台乙');
 assert.match(f.el('spread-stats').innerHTML,/卖 平台甲&lt;&amp;／买 平台乙/);
 assert.doesNotMatch(f.el('native-direction-status').textContent,/锁定|旧平台|正向|反向/);
 let chart=f.charts.at(-1),middle=chart.series.find(s=>s.id==='midpoint');
 assert.ok(middle.markLine.data.some(m=>m.label.formatter==='整条带 ≥ 3.00 → 卖 平台甲<&／买 平台乙'));
 const tooltip=chart.tooltip.formatter([{seriesId:'midpoint',value:middle.data[0]}]);
 assert.match(tooltip,/下沿 · 开仓 · 卖 平台甲&lt;&amp;／买 平台乙/);
 assert.doesNotMatch(tooltip,/平台甲<&|旧平台/);
 snapshot.quote={...snapshot.quote,key:'selected-next',time_ms:snapshot.quote.time_ms+1,
  pair:{...snapshot.quote.pair,endpoints:{binance:{name:'平台乙'},mt5:{name:'平台丙'}}}};
 snapshot.pool.chart_pair='t2~t3';await f.refresh();
 assert.equal(f.el('live-entry-label').textContent,'卖 平台乙／买 平台丙');
 assert.equal(f.el('chart-focus').options[1].textContent,'买 平台乙／卖 平台丙');
 assert.doesNotMatch(f.el('chart-focus-description').textContent,/平台甲|正向|反向/);
 f.el('chart-focus').value='both';f.el('chart-focus').onchange();chart=f.charts.at(-1);
 assert.equal(chart.series.find(s=>s.id==='entry').name,'开仓 · 卖 平台乙／买 平台丙');
 assert.equal(chart.series.find(s=>s.id==='exit').name,'开仓 · 买 平台乙／卖 平台丙');
 assert.equal(snapshot.strategy_runtime.direction_mode,'auto');
 assert.ok(f.calls.every(c=>c.method==='GET'));
});


test('native window extremes use unthinned valid quotes and exclude reference prices',async()=>{
 const snapshot=nativeChartSnapshot(),at=snapshot.quote.time_ms;
 const samples=Array.from({length:7000},(_,i)=>({...snapshot.quote,time_ms:at-130000+i*10,entry:-.4,exit:.4}));
 samples[1].entry=.031;samples[2].exit=-.321;samples[2].entry=-.8;
 samples.push({...snapshot.quote,time_ms:at-1000,entry:999,exit:1000,valid:false});
 samples.push({...snapshot.quote,time_ms:at-999,key:'other-pair',entry:888,exit:889});
 samples.push({...snapshot.quote,time_ms:at,entry:-.1,exit:.2});
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples,reference:{state:'ready',samples:[{time_ms:at,spread:777}]}})});
 f.el('chart-window').value='60';await f.refresh();
 assert.match(f.el('spread-stats').innerHTML,/卖 GC／买 XAUUSD.s[\s\S]*窗口最高 0.031 · 最低 -0.800/);
 assert.match(f.el('spread-stats').innerHTML,/买 GC／卖 XAUUSD.s[\s\S]*窗口最低 -0.321 · 最高 0.400/);
 assert.doesNotMatch(f.el('spread-stats').innerHTML,/窗口最高 (999|888|777)/);
 assert.match(f.el('spread-stats').innerHTML,/按显示前原始样本计算/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('equal entry thresholds show an explicit wait if both executable sides reach them',async()=>{
 const snapshot=nativeChartSnapshot();snapshot.strategy_runtime.entry_spread_usd=0;snapshot.strategy_runtime.entry_lower_usd=-0;
 snapshot.quote.entry=0;snapshot.quote.exit=0;
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
  '/api/trading/chart?minutes=60':()=>({samples:[snapshot.quote]})});
 f.el('chart-window').value='60';await f.refresh();
 assert.match(f.el('live-opportunity').textContent,/同时到价，等待报价区分/);
 assert.match(f.el('native-direction-status').textContent,/同时到价，等待报价区分/);
 assert.match(f.el('spread-stats').innerHTML,/同时到价，等待报价区分/);
 assert.doesNotMatch(f.el('spread-stats').innerHTML,/data-reached="true"/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('execution rows distinguish renewed quotes from serial wait and flag actual slippage',async()=>{
 const snapshot=nativeChartSnapshot(),at=snapshot.quote.time_ms;
 const g={id:'latency-group',key:snapshot.quote.key,pair:snapshot.pair,status:'open',direction:'forward',
  entry:-.129,lots:.04,qty:.04,leg_contracts:{binance:100,mt5:100},parameters:{},costs:{},valuation:{},
  execution_open:{started_ms:at-1000,signal_spread:.521,dispatch_gap_ms:453,elapsed_ms:562}};
 snapshot.state.groups=[g];
 snapshot.state.orders=[{id:'slow-first',group:g.id,leg:'binance',action:'open',native_position_side:1,requested:.04,
  created_ms:at-999,signal_time_ms:at-1000,dispatch_ms:at-992,execution_to_dispatch_ms:0,dispatch_mode:'serial',
  signal_spread:.521,quote_spread:.521,actual_spread:-.129,spread_slippage:-.65,adverse_slippage:.42,slippage:.3,slippage_exceeded:true,
  result:{status:'done',qty:.04,price:3719.931,request_ms:453,timings:{order_send_ms:999}},
  initial_result:{timings:{order_send_ms:438},execution_request:{price:3720.351,bid:3720.351,ask:3720.591,deviation_points:300,trade_execution_mode:2}}},
 {id:'second',group:g.id,leg:'mt5',action:'open',native_position_side:0,requested:.04,
  created_ms:at-547,signal_time_ms:at-555,dispatch_ms:at-547,execution_to_dispatch_ms:453,dispatch_mode:'serial',
  signal_spread:.521,quote_spread:-.119,actual_spread:-.129,spread_slippage:-.65,adverse_slippage:.01,slippage:.3,
  result:{status:'done',qty:.04,price:3720.06,request_ms:94,timings:{order_send_ms:79}}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 const html=f.el('orders').innerHTML;
 assert.match(html,/采样→调用 8 ms/);assert.match(html,/本组执行→调用 453 ms/);
 assert.match(html,/串行发单间隔 453 ms/);assert.match(html,/MT5 order_send 438 ms/);
 assert.doesNotMatch(html,/MT5 order_send 999 ms/);
 assert.match(html,/本腿超设定滑点/);assert.match(html,/不利滑点 0.42/);
 assert.match(html,/本组原始触发价差 0.521/);assert.match(html,/调用前双边报价差 -0.119/);
 assert.match(html,/同组两行重复展示，不能相加/);assert.match(html,/执行模式码 2/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('exact-value entry displays confirmation progress by terminal and rejects a merely better spread',async()=>{
 const snapshot=nativeChartSnapshot();snapshot.strategy_runtime.direction_mode='forward';
 Object.assign(snapshot.strategy_runtime,{entry_spread_usd:.01,entry_forward_confirmation_mode:'equal',entry_confirmation_decimals:2,
  entry_confirmation:{forward:{mode:'equal',decimals:2,count:3,required:5,ready:false}}});
 snapshot.quote.entry=.02;
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.match(f.el('entry-confirmation-progress').textContent,/连续确认 3\/5/);
 assert.match(f.el('entry-confirmation-progress').textContent,/等于（2位）/);
 assert.doesNotMatch(f.el('live-opportunity').textContent,/达到阈值/);
 assert.match(f.el('native-direction-status').textContent,/0.02 = 0.01，等待/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});


test('group records show profit confirmation progress without issuing trade requests',async()=>{
 for(const native of [false,true]){
  const snapshot=editableSnapshot();const g=snapshot.state.groups[0];
  g.parameters.exit_confirmation_ticks=5;g.exit_confirmation={count:2,required:5,matched:true,ready:false};
  if(native){g.pair={type:'mt5_mt5',name:'平台甲 × 平台乙'};g.leg_contracts={binance:100,mt5:100};g.costs={};}
  const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
  assert.match(f.el('groups').innerHTML,/止盈确认 2\/5/);
  assert.match(f.el('groups').innerHTML,/止盈连续新报价：5 次/);
  assert.ok(f.calls.every(c=>c.method==='GET'));
 }
});

test('Lighter fee fallback is visible beside chart with units and provenance',async()=>{
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,
    pair:{type:'exchange_mt5',exchange:'lighter'},state:{groups:[],orders:[]},
    auto_values:{exchange_fee_reference:{state:'fallback',exchange:'lighter',taker_percent:.05,
      error_code:'UNITS_UNVERIFIED',attempted_ms:Date.now()}}})});
  await f.el('trading-reconcile').onclick();
  assert.match(f.el('exchange-fee-status').textContent,/Lighter.*0\.0500%.*备用估算.*60 秒/);
  assert.match(f.el('exchange-fee-status').title,/计量|单位/);
  assert.match(f.el('exchange-fee-status').title,/0\.05 表示 0\.05%/);
  assert.equal(f.calls.filter(c=>c.url.includes('fee')).length,0);
});

test('chart explains the last missed touch after current spread recedes',async()=>{
  const now=Date.now();
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,
    pair:{type:'exchange_mt5',exchange:'lighter'},state:{groups:[],orders:[]},
    entry_evaluation:{current:[{code:'WAIT_THRESHOLD',direction:'forward',
      sample:{evaluated_ms:now,executable_spread:2.1,threshold:2.5}}],recent_touches:[{
      code:'LIQUIDITY_SPREAD',direction:'forward',sample:{evaluated_ms:now-1000,
        executable_spread:2.641,liquidity:{executable_spread:2.478,threshold:2.5}}}]}})});
  await f.el('trading-reconcile').onclick();
  const text=f.el('entry-evaluation-status').textContent;
  assert.match(text,/卖 Lighter.*最近触线未开仓/);
  assert.match(text,/2\.641.*2\.478.*2\.5/);
  assert.match(text,/等待不低于 2\.5/);
});

test('chart shows profit equation with rebate and buffer instead of blaming latency',async()=>{
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,
    pair:{type:'exchange_mt5',exchange:'lighter'},state:{groups:[],orders:[]},
    entry_evaluation:{current:[{code:'LIQUIDITY_PROFIT',direction:'forward',sample:{evaluated_ms:Date.now(),
      liquidity:{expected_gross:1,estimated_round_trip_fees:3.526,estimated_rebate:0,
        buffer_usd:.1,expected_net:-2.626,required_net:0}}}]}})});
  await f.el('trading-reconcile').onclick();
  assert.match(f.el('entry-evaluation-status').textContent,/目标毛收益 1.*3\.526.*缓冲 0\.1.*-2\.626/);
});

test('per-group preview shows each platform round-trip fee and total separately',async()=>{
  const fees={binance:{open:1.75,close:1.7501,round_trip:3.5001,estimated_rebate:0,spread_loss:.2,
    taker_percent:.05,basis:{state:'fallback'}},mt5:{open:.04,close:.04,round_trip:.08,estimated_rebate:0,
    spread_loss:.1,basis:{open:{source:'manual',rate_per_lot_side:4},close:{source:'manual',rate_per_lot_side:4}}}};
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,
    pair:{type:'exchange_mt5',exchange:'lighter'},state:{groups:[],orders:[]},
    entry_economics:{lots:.01,mode:'live',quote_fresh:true,checked_ms:Date.now(),balanced:true,
      exposures:{binance:1,mt5:1},usd_per_spread:1,rows:[{direction:'forward',fees,total_fees:3.5801,
        target_contraction:1,target_gross:1,target_net:-2.6801,estimated_rebate:0,buffer_usd:.1,
        break_even_contraction:3.6801,required_contraction:3.6801,immediate_round_trip_loss:3.8801}]}})});
  await f.el('trading-reconcile').onclick();
  assert.equal(f.el('entry-economics').hidden,false);
  const html=f.el('entry-economics-rows').innerHTML;
  assert.match(html,/Lighter 3\.50 USD.*备用估算/);
  assert.match(html,/MT5 0\.08 USD.*手填/);
  assert.match(html,/合计 3\.58 USD/);
  assert.match(html,/价差有利变化 1 ≈ 1\.00 USD/);
  assert.match(html,/预计净 -2\.68 USD/);
  const details=f.el('entry-economics-details').innerHTML;
  assert.match(details,/开仓 1\.75 USD.*平仓 1\.75 USD/);
  assert.match(details,/即开即平预计损耗 3\.88 USD/);
  assert.match(details,/不再重复扣算/);
  assert.equal(f.calls.filter(c=>!c.url.includes('reconcile')&&!c.url.includes('chart')&&!c.url.includes('status')).length,0);
});

test('unequal MT5 contracts show each exposure and no invented fixed spread profit',async()=>{
  const fee={open:.03,close:.03,round_trip:.06,spread_loss:.1,basis:{open:{source:'manual'},close:{source:'manual'}}};
  const f=pageFixture(false,{'/api/trading/reconcile':()=>({connected:true,
    pair:{type:'mt5_mt5',endpoints:{binance:{name:'期货 A'},mt5:{name:'现货 B'}}},state:{groups:[],orders:[]},
    entry_economics:{lots:.01,mode:'live',quote_fresh:false,balanced:false,exposures:{binance:1,mt5:.1},
      usd_per_spread:null,rows:[{direction:'forward',fees:{binance:fee,mt5:fee},total_fees:.12,
        target_gross:null,target_net:null,break_even_contraction:null,buffer_usd:0,estimated_rebate:0}]}})});
  await f.el('trading-reconcile').onclick();
  assert.match(f.el('entry-economics-basis').textContent,/报价过期或未就绪/);
  const html=f.el('entry-economics-rows').innerHTML;
  assert.match(html,/两腿点值不匹配，不能固定换算/);
  assert.match(html,/期货 A 1／现货 B 0\.1/);
  assert.doesNotMatch(html,/价差有利变化 1 ≈/);
  assert.match(html,/需按两腿点值分别估算/);
});

test('monitor shows tiny negative boundary miss and only eligible missed checks, with escaped reasons',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 snapshot.state.enabled=true;snapshot.strategy_runtime.entry_spread_usd=-20.6;snapshot.quote.entry=-20.600881;
 const sample={time_ms:now-500,threshold:-20.6,executable_spread:-20.59};
 snapshot.entry_evaluation={touch_history:[{direction:'forward',label:'冷却 <img>',sample},
   {direction:'reverse',sample:{...sample,direction_enabled:false}},{direction:'forward',sample:{...sample,pair_matches:false}}]};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
   '/api/trading/chart?minutes=60':()=>({samples:[{...snapshot.quote,time_ms:now-2000},snapshot.quote]})});
 f.el('chart-window').value='60';f.el('entry-checks').open=true;await f.refresh();
 assert.match(f.el('live-distance').textContent,/0\.000881/);
 assert.match(f.el('entry-check-list').innerHTML,/还差 0\.000881/);
 const chart=f.charts.at(-1),missed=chart.series.find(s=>s.id==='missed-touch').data;
 assert.equal(missed.length,1);
 const hint=chart.tooltip.formatter([{seriesId:'missed-touch',seriesName:'触线未开仓',value:missed[0].value,data:missed[0]}]);
 assert.match(hint,/冷却 &lt;img&gt;/);assert.doesNotMatch(hint,/<img>|undefined|NaN/);
});

test('stream distinguishes platform acceptance, partial fill, and other pairs without sending requests',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);snapshot.pair={exchange:'lighter'};
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});
 await f.refresh();f.listeners.visibilitychange();await flushUI();
 const send=event=>f.streams.at(-1).emit({progress:[{key:'a',group:'g',leg:'binance',action:'open',time_ms:now,...event}],samples:[]});
 send({stage:'accepted'});const box=f.el('execution-progress');assert.match(box.textContent,/Lighter 平台已接受，待成交/);
 send({stage:'filled',key:'other'});assert.doesNotMatch(box.textContent,/已成交/);
 send({stage:'partial',qty:0.2,requested:1});assert.match(box.textContent,/部分成交 0.2\/1/);
 assert.ok(f.calls.every(c=>c.method!=='POST'));
});

test('manual PAXG shows signed net and follows the close quote, hides estimates on stale quotes',async()=>{
 const s=manualSnapshot(),q=s.quote;
 s.strategy_runtime.direction_mode='forward';q.entry=-23.05;q.exit=-21.1;
 s.state.groups=[{id:'paxg',key:q.key,pair:q.pair,status:'open',entry_source:'manual',entry:-22.032,
   qty:1,contract:100,lots:.01,costs:{},parameters:{target_mode:'contraction',take_contraction_usd:1},
   valuation:{net:-.99,remaining:{binance:1,mt5:1}}}];
 const f=pageFixture(false,{'/api/trading/status':()=>s,'/api/trading/chart?minutes=60':()=>({samples:[q]})});
 f.el('chart-window').value='60';await f.refresh();
 assert.equal(f.el('position-net').textContent,'-0.99 USD');assert.match(f.el('position-side').textContent,/上沿.*买 Lighter.*卖 MT5/);
 assert.match(f.el('position-levels').textContent,/保本约 -22.09 · 再降 0.99/);
 assert.match(f.el('position-levels').textContent,/止盈价差 ≤ -23.032 · 再降 1.932/);
 const line=id=>f.charts.at(-1).series.find(x=>x.id===id);
 assert.ok(line('exit').lineStyle.width>line('entry').lineStyle.width);
 assert.deepEqual(Array.from(line('exit').markLine.data,m=>m.name),['实际开仓','动态保本','#paxg 已锁定止盈']);
 f.el('chart-position-levels').checked=false;f.el('chart-position-levels').onchange();
 assert.equal(line('exit').markLine.data.length,0);assert.equal(line('entry').data.length,0);
 f.el('chart-focus').value='both';f.el('chart-focus').onchange();
 assert.equal(line('entry').markLine.data.length,1);
 f.ageRisk(4000);assert.equal(f.el('position-net').textContent,'—');assert.equal(f.el('position-levels').textContent,'');
 assert.ok(f.calls.every(c=>c.method!=='POST'));
});

test('manual PnL scopes follow group selection and never include another combination or pending fills',async()=>{
 const snapshot=manualSnapshot('manual'),q=snapshot.quote;
 const g={id:'a',key:q.key,pair:q.pair,mode:'paper',status:'open',entry:-9.8,qty:1,contract:100,lots:.01,
   costs:{},parameters:{target_mode:'absolute',exit_spread_usd:-10},valuation:{net:1,remaining:{binance:1,mt5:1}}};
 snapshot.state.groups=[g,{...g,id:'b'},{...g,id:'c',key:'other'}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot});await f.refresh();
 assert.equal(f.el('position-net').textContent,'+2.00 USD');assert.match(f.el('position-note').textContent,/自动止盈未启用/);
 f.el('manual-close-group').value='b';f.el('manual-close-group').onchange();
 assert.equal(f.el('position-net').textContent,'+1.00 USD');assert.match(f.el('position-scope').textContent,/#b/);
 snapshot.state.groups[1].status='opening';await f.refresh();
 assert.equal(f.el('position-net').textContent,'—');assert.match(f.el('position-side').textContent,/待确认/);
 snapshot.state.groups=[];await f.refresh();assert.ok(f.el('position-card').hidden&&f.el('position-trend').hidden);
});

test('closed Lighter group retains the deferred exit and separates pending commission from verified funding',async()=>{
 const now=Date.now(),snapshot=monitoredSnapshot(now);
 const marker={time_ms:now-500,signal_spread:-23.083617,target_spread:-23.03166,recheck_spread:-22.02644,
   signal_net:1.144,recheck_net:.08684,buffered_net:-.01316,recheck_ms:68,code:'RECHECK_TARGET'};
 snapshot.state.groups=[{id:'g',key:'a',mode:'live',status:'closed',opened_ms:now-1000,closed_ms:now-100,entry:-22.03166,
   qty:1,lots:.01,contract:100,pair:{exchange:'lighter'},parameters:{},costs:{},deferred_exits:[marker],
   cost_checks:{binance_fees:'FEE_FIELDS_MISSING',mt5_fees:'verified',binance_funding:'verified',verified_orders:1,total_orders:2},
   valuation:{net:.47838,binance_funding:.17635,remaining:{binance:0,mt5:0}}}];
 const f=pageFixture(false,{'/api/trading/status':()=>snapshot,
   '/api/trading/chart?minutes=60':()=>({samples:[{...snapshot.quote,time_ms:now-2000},snapshot.quote]})});
 f.el('chart-window').value='60';await f.refresh();
 const series=f.charts.at(-1).series.find(s=>s.id==='exit-deferred');
 assert.equal(series.data.length,1);
 const hint=series.tooltip.formatter({value:series.data[0].value,data:series.data[0]});
 assert.match(hint,/价差已不达标.*-23.0836.*-22.0264.*-0.0132.*68/);
 assert.match(f.el('groups').innerHTML,/Lighter 成交手续费 1\/2.*缺少手续费字段.*资金费 · 已核验/);
 assert.doesNotMatch(f.el('groups').innerHTML,/资金费待核对|整组费用已核验/);
});


test('smart chart follows a PAXG position, then reverts to entry after closing; profit view is scoped',async()=>{
 const s=manualSnapshot(),q=s.quote;s.strategy_runtime.direction_mode='forward';
 const f=pageFixture(false,{'/api/trading/status':()=>s,'/api/trading/chart?minutes=60':()=>({samples:[q]})});
 const series=id=>f.charts.at(-1).series.find(r=>r.id===id);
 f.el('chart-window').value='60';await f.refresh();
 assert.equal(series('entry').data.length,1);assert.equal(series('exit').data.length,0);
 s.state.groups=[{id:'paxg',key:q.key,pair:q.pair,status:'open',entry:-10,qty:1,contract:100,lots:.01,costs:{},
   parameters:{target_mode:'contraction',take_contraction_usd:1},valuation:{net:-.3,remaining:{binance:1,mt5:1}}}];
 await f.refresh();f.paint();assert.equal(series('exit').data.length,1);assert.equal(series('entry').data.length,0);
 f.el('chart-focus').value='profit';f.el('chart-focus').onchange();
 assert.equal(series('net-profit').data.at(-1)[1],-.3);assert.equal(series('net-profit').markLine.data[0].yAxis,0);
 assert.ok(Math.abs(series('net-profit').markLine.data[1].yAxis-.9)<1e-8);
 s.state.groups=[];await f.refresh();f.paint();assert.equal(series('net-profit').data.length,0);
 f.el('chart-focus').value='auto';f.el('chart-focus').onchange();assert.equal(series('entry').data.length,1);
 assert.equal(series('exit').data.length,0);assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('round-trip widget rejects stale or incomplete depth and shows immediate cost only once',async()=>{
 const s=manualSnapshot(),q=s.quote;
 const row={direction:'forward',state:'ready',round_trip:{loss:1.146,top:.84,impact:.306,fees:0,rebate:0,lots:.01}};
 s.manual_entry_preview={key:q.key,checked_ms:q.time_ms,quote_time_ms:q.time_ms,quote_valid:true,rows:[row]};
 const f=pageFixture(false,{'/api/trading/status':()=>s,'/api/trading/chart?minutes=60':()=>({samples:[q]})});
 f.el('chart-window').value='60';await f.refresh();
 assert.equal(f.el('chart-cost-total').textContent,'1.146 USD');assert.match(f.el('chart-cost-detail').textContent,/0.840.*0.306/);
 delete row.round_trip;row.depth={code:'LIQUIDITY_DEPTH'};await f.refresh();f.paint();
 assert.equal(f.el('chart-cost-total').textContent,'—');assert.match(f.el('chart-cost-detail').textContent,/深度不足/);
 f.ageRisk(4000);assert.match(f.el('chart-cost-detail').textContent,/等待新鲜同步报价/);
});

test('Lighter checks and cost survive faster quotes but retire blocked, invalid or expired estimates',async()=>{
 const s=manualSnapshot(),q=s.quote,t=q.time_ms;
 s.strategy_runtime.direction_mode='forward';
 const row={direction:'forward',depth:{code:'LIQUIDITY_READY'},state:'ready',allowed_qty:8.15864,required_qty:1,
   round_trip:{loss:1.075,top:.88,impact:.195,fees:0,rebate:0,lots:.01}};
 const preview={key:q.key,checked_ms:t,quote_time_ms:t,valid_until_ms:t+3000,quote_valid:true,rows:[row]};
 const f=pageFixture(false,{'/api/trading/status':()=>({...s,manual_entry_preview:preview}),'/api/trading/chart?minutes=60':()=>({samples:[q]})});
 f.el('chart-window').value='60';f.el('entry-checks').open=true;await f.refresh();f.listeners.visibilitychange();await flushUI();
 const checks=()=>f.el('entry-check-list').innerHTML,total=()=>f.el('chart-cost-total').textContent;
 const count=()=>checks().match(/<div/g).length,initial=count();
 const tick=(ms,detail,valid=true)=>{
   const time_ms=t+ms;
   f.streams.at(-1).emit({samples:[{...q,time_ms,valid,entry:q.entry+ms/1000}],
     live:detail&&{key:q.key,time_ms,preview:{...preview,checked_ms:time_ms,quote_time_ms:time_ms,...detail}}});f.paint();
 };
 for(const ms of [20,45,80]){
   tick(ms);assert.deepEqual([count(),total()],[initial,'1.075 USD']);assert.match(checks(),/8\.15864/);
 }
 tick(100,{rows:[{...row,round_trip:undefined,state:'blocked',depth:{code:'LIQUIDITY_DEPTH'}}]});
 tick(130);assert.equal(total(),'—');assert.match(f.el('chart-cost-detail').textContent,/深度不足/);assert.doesNotMatch(checks(),/试算通过/);
 tick(200,{});assert.equal(total(),'1.075 USD');tick(220,null,false);assert.equal(total(),'—');
 tick(240);assert.equal(total(),'—');assert.doesNotMatch(checks(),/8\.15864/);
 tick(300,{valid_until_ms:t+340});tick(320);f.ageRisk(400);
 assert.deepEqual([count(),total()],[initial,'—']);assert.doesNotMatch(checks(),/8\.15864/);
 tick(420,{});tick(960);assert.equal(total(),'—');assert.doesNotMatch(checks(),/8\.15864/);
 assert.ok(f.calls.every(c=>c.method==='GET'));
});

test('US index cost tracks the latest streamed quote with both lot sizes and hides the empty sparkline',async()=>{
 const s=manualSnapshot(),q=s.quote;
 s.pair=q.pair={type:'mt5_mt5',short_symbol:'US30cash',long_symbol:'US500cash',index_factor:7};
 s.plan={lots:.01,leg_lots:{binance:.01,mt5:.07},leg_contracts:{binance:1,mt5:1}};
 const fees={binance:{round_trip:.01},mt5:{round_trip:0}};
 s.entry_economics={mode:'paper',lots:.01,quote_fresh:true,quote_time_ms:q.time_ms,exposures:{binance:.01,mt5:.07},
   rows:[{direction:'forward',fees,total_fees:.01,estimated_rebate:0,immediate_round_trip_loss:12}]};
 const f=pageFixture(false,{'/api/trading/status':()=>s,'/api/trading/chart?minutes=60':()=>({samples:[q]})});
 f.el('chart-window').value='60';await f.refresh();f.listeners.visibilitychange();await flushUI();
 const tick={...q,time_ms:q.time_ms+25,entry:-712.76,exit:-709.66,
   binance:{...q.binance,bid:48290.04,ask:48290.34},mt5:{...q.mt5,bid:7000,ask:7000.4}};
 f.streams.at(-1).emit({samples:[tick]});f.paint();
 assert.equal(f.el('chart-cost-total').textContent,'0.041 USD');
 assert.match(f.el('chart-cost-label').textContent,/US30cash 0.01 手.*US500cash 0.07 手/);
 assert.match(f.el('chart-cost-detail').textContent,/3.100 点/);
 assert.equal(f.el('cost-history').hidden,true);
 f.streams.at(-1).emit({samples:[{...tick,time_ms:tick.time_ms+100,valid:false}]});f.paint();
 assert.equal(f.el('chart-cost-total').textContent,'—');
});
