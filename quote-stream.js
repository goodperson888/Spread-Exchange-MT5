/* Bounded immutable client sample buffer; transport cadence is independent of paint cadence. */
(function(root) {
  const quoteIssueCodes=new Set(['MISSING_QUOTE','KEY_MISMATCH','A_INVALID_PRICES','B_INVALID_PRICES',
    'A_MISSING_TIME','B_MISSING_TIME','A_FUTURE','B_FUTURE','A_STALE','B_STALE','LOCAL_SKEW','UNKNOWN']);
  function sameChartMarket(a,b) {
    if(a===b)return true;
    const left=String(a||'').split('|'),right=String(b||'').split('|');
    if(left.length===12&&right.length===12&&left[0]==='lighter'&&right[0]==='lighter')
      return left.every((value,i)=>i===7||value===right[i]);
    if(left.length===10&&right.length===10&&left[0]==='mt5_mt5'&&right[0]==='mt5_mt5')
      return left.every((value,i)=>i===3||value===right[i]);
    return left.length===9&&right.length===9&&left.every((value,i)=>i===4||value===right[i]);
  }
  class QuoteBuffer {
    constructor(capacity=100000) {this.capacity=capacity;this.points=new Map();this.rows=[];this.key=null;}
    merge(samples, since=0, key=null) {
      if(key!==this.key){
        this.rows=this.rows.filter(q=>!key||!q.key||sameChartMarket(q.key,key));
        this.points=new Map(this.rows.map(q=>[q.time_ms,q]));this.key=key;
      }
      let unordered=false,tail=this.rows.at(-1)?.time_ms??-Infinity;
      function* withGaps(){
        for(const q of samples){
          const gap=q.gap_before;
          if(gap?.kind==='quote_wait'&&gap.valid===false&&gap.key===q.key&&Number.isFinite(gap.time_ms)&&gap.time_ms<q.time_ms)yield gap;
          yield q;
        }
      }
      for(const q of withGaps()) {
        const gapMarker=q.kind==='quote_wait'&&q.valid===false;
        if(!Number.isFinite(q.time_ms)||(!gapMarker&&(!Number.isFinite(q.entry)||!Number.isFinite(q.exit)))||q.time_ms<since)continue;
        if(key && q.key && !sameChartMarket(q.key,key))continue;
        if(this.points.has(q.time_ms))continue;
        if(q.time_ms<tail)unordered=true;
        tail=Math.max(tail,q.time_ms);this.points.set(q.time_ms,q);this.rows.push(q);
      }
      // Normal live batches are ordered appends. Only backfilled history needs sorting.
      if(unordered)this.rows.sort((a,b)=>a.time_ms-b.time_ms);
      let remove=Math.max(0,this.rows.length-this.capacity);
      while(remove<this.rows.length&&this.rows[remove].time_ms<since)remove++;
      if(remove){
        for(let i=0;i<remove;i++)this.points.delete(this.rows[i].time_ms);
        this.rows=this.rows.slice(remove);
      }
      return this.rows;
    }
    replaceHistory(samples,since,key) {
      const fresh=new QuoteBuffer(this.capacity);
      // Live samples already shown take precedence over repeated history rows.
      fresh.merge([...this.points.values()],since,key);
      const rows=fresh.merge(samples,since,key);this.points=fresh.points;this.rows=fresh.rows;this.key=fresh.key;return rows;
    }
  }
  // Historical display points have their own budget. A busy live stream must
  // not evict a week/month of archived minutes from the selected window.
  function combineRows(base,priority) {
    if(!priority.length)return base;
    if(!base.length)return priority;
    const rows=[];let i=0,j=0;
    while(i<base.length||j<priority.length){
      if(i===base.length)rows.push(priority[j++]);
      else if(j===priority.length||base[i].time_ms<priority[j].time_ms)rows.push(base[i++]);
      else {if(base[i].time_ms===priority[j].time_ms)i++;rows.push(priority[j++]);}
    }
    return rows;
  }
  class ChartBuffer {
    constructor(liveCapacity=30000,historyCapacity=20000) {
      this.live=new QuoteBuffer(liveCapacity);this.historyCapacity=historyCapacity;
      this.history=new QuoteBuffer(historyCapacity);this.focus=new QuoteBuffer(20000);this.rows=[];
    }
    merge(samples,since=0,key=null) {
      const live=this.live.merge(samples,since,key),history=this.history.merge([],since,key);
      this.rows=combineRows(combineRows(history,this.focus.merge([],since,key)),live);
      return this.rows;
    }
    replaceFocus(samples,since,key) {
      this.focus=new QuoteBuffer(20000);
      this.focus.merge(samples,since,key);
      return this.merge([],since,key);
    }
    replaceHistory(samples,since,key) {
      this.history=new QuoteBuffer(this.historyCapacity);
      this.history.merge(samples,since,key);
      return this.merge([],since,key);
    }
  }
  // Retain real paired observations, never independent prices stitched into a fake quote.
  function renderPoints(rows,windowMs,view=null,edges=null) {
    if(rows.length<=6000)return rows;
    const step=Math.max(1,Math.ceil(windowMs/1200));
    const zoomStep=view?Math.max(1,Math.ceil((view.end-view.start)/1200)):step;
    const liveStart=rows.at(-1).time_ms-60000,points=[];
    for(let i=0;i<rows.length;){
      const t=rows[i].time_ms;
      if(t>=liveStart){for(;i<rows.length;i++)points.push(rows[i]);break;}
      const zoom=view&&t>=view.start&&t<=view.end,width=zoom?zoomStep:step;
      let stop=Math.min(liveStart,(Math.floor(t/width)+1)*width);
      if(view&&t<view.start)stop=Math.min(stop,view.start);
      else if(zoom)stop=Math.min(stop,view.end+1);
      let lowA=i,highA=i,lowB=i,highB=i,j=i+1;
      for(;j<rows.length&&rows[j].time_ms<stop;j++){
        const row=rows[j];
        if(row.entry<rows[lowA].entry)lowA=j;
        if(row.entry>rows[highA].entry)highA=j;
        if(row.exit<rows[lowB].exit)lowB=j;
        if(row.exit>rows[highB].exit)highB=j;
      }
      for(let k=i;k<j;k++)if(k===i||k===j-1||k===lowA||k===highA||k===lowB||k===highB||edges?.has(rows[k]))points.push(rows[k]);
      i=j;
    }
    return points;
  }
  function chartSeries(rows,windowMs,view=null) {
    // Detect holes before display thinning; never draw through invalid quotes.
    const intervals=[];
    for(let i=1;i<rows.length;i++)if(rows[i].time_ms>rows[i-1].time_ms)intervals.push(rows[i].time_ms-rows[i-1].time_ms);
    intervals.sort((a,b)=>a-b);
    const tolerance=Math.max(10000,Math.min(60000,intervals[Math.floor(intervals.length/2)]||0)*3);
    const gaps=[],valid=[],edges=new Set();let previous=null,invalidStart=null,invalidHealth=null;
    const health=row=>{
      const raw=row?.quote_health;
      if(!raw||!Array.isArray(raw.issues))return null;
      const issues=[...new Set(raw.issues.filter(code=>quoteIssueCodes.has(code)))];
      if(!issues.length)return null;
      const clean={issues};
      for(const field of ['checked_ms','a_age_ms','b_age_ms','local_skew_ms','max_quote_age_ms','max_clock_skew_ms'])
        if(Number.isFinite(raw[field]))clean[field]=raw[field];
      if(raw.stage==='waiting_exchange')clean.stage=raw.stage;
      if(['rest_cache','selected_quote'].includes(raw.a_quote_role))clean.a_quote_role=raw.a_quote_role;
      if(['AGE_HEADROOM','ALIGNMENT_HEADROOM','WS_UNAVAILABLE'].includes(raw.refresh_trigger))clean.refresh_trigger=raw.refresh_trigger;
      if(['NONE','READ_FAILED'].includes(raw.refresh_error_code))clean.refresh_error_code=raw.refresh_error_code;
      for(const field of ['refresh_elapsed_ms','refresh_request_ms','refresh_retry_ms','wait_elapsed_ms'])
        if(Number.isFinite(raw[field])&&raw[field]>=0)clean[field]=raw[field];
      if(typeof raw.refresh_in_flight==='boolean')clean.refresh_in_flight=raw.refresh_in_flight;
      const policy=raw.refresh_policy;
      if(policy&&typeof policy==='object') {
        const selected={};
        if(['NORMAL','RECOVERY','RECOVERY_PRIORITY','BACKOFF','RESERVE'].includes(policy.reason))selected.reason=policy.reason;
        for(const field of ['allowed','needed','urgent'])
          if(typeof policy[field]==='boolean')selected[field]=policy[field];
        for(const field of ['lead_ms','interval_ms','budget_used','budget_read_limit','reserved_reads','budget_backoff_ms'])
          if(Number.isFinite(policy[field])&&policy[field]>=0&&policy[field]<=1e12)selected[field]=policy[field];
        if(Object.keys(selected).length)clean.refresh_policy=selected;
      }
      const stream=raw.exchange_stream;
      if(stream&&typeof stream==='object') {
        const selected={};
        if(['idle','connecting','subscribed','streaming','reconnecting','unavailable','closed'].includes(stream.state))selected.state=stream.state;
        if(['direct','proxy'].includes(stream.route))selected.route=stream.route;
        for(const field of ['reconnects','connection_number','data_messages','book_messages','same_price_messages','same_price_streak','app_pings',
          'client_pings','control_pongs','since_last_message_ms','since_last_book_ms','pong_age_ms',
          'pending_ping_ms','heartbeat_rtt_ms','book_gap_ms','max_book_gap_ms','decode_ms','book_apply_ms'])
          if(Number.isFinite(stream[field])&&stream[field]>=0)selected[field]=stream[field];
        if(Object.keys(selected).length)clean.exchange_stream=selected;
      }
      for(const field of ['refresh_failure','refresh_cause']) {
        const failure=raw[field];if(!failure||typeof failure!=='object')continue;
        const selected={};
        if(['UNKNOWN','NETWORK','TIMEOUT','INVALID_RESPONSE','LIGHTER_PUBLIC','LIGHTER_RATE_LIMIT','LIGHTER_REGION'].includes(failure.error_code))selected.error_code=failure.error_code;
        if(Number.isInteger(failure.http_status)&&failure.http_status>=100&&failure.http_status<=599)selected.http_status=failure.http_status;
        if(['TimeoutError','URLError','HTTPError','ApiError','gaierror','SSLError','SSLCertVerificationError',
          'ConnectionError','ConnectionResetError','ConnectionRefusedError','OSError','ValueError','JSONDecodeError','OTHER'].includes(failure.exception_type))selected.exception_type=failure.exception_type;
        if(Object.keys(selected).length)clean[field]=selected;
      }
      return clean;
    };
    const finishInvalid=(end,open=false)=>{
      gaps.push({start:invalidStart,end,reason:'报价无效或过期',...(open?{open:true}:{}),...(invalidHealth?{quote_health:invalidHealth}:{})});
      invalidStart=null;invalidHealth=null;
    };
    const cadence=row=>Number.isFinite(row?.sample_interval_ms)?Math.max(0,row.sample_interval_ms):0;
    for(const row of rows) {
      if(invalidStart===null&&previous&&row.time_ms-previous.time_ms>Math.max(tolerance,3*cadence(previous),3*cadence(row))){
        edges.add(previous);edges.add(row);
        gaps.push({start:previous.time_ms,end:row.time_ms,reason:'本机采样缺失'});
      }
      // Start shading at the first failed observation, never at the last good tick.
      if(row.valid===false) {invalidStart??=row.time_ms;invalidHealth=health(row);continue;}
      if(invalidStart!==null){edges.add(previous);edges.add(row);finishInvalid(row.time_ms);}
      valid.push(row);previous=row;
    }
    if(invalidStart!==null){edges.add(previous);finishInvalid(rows.at(-1).time_ms,true);}
    const samples=renderPoints(valid,windowMs,view,edges),lines=[];let gapIndex=0;
    const breakLine=gap=>lines.push({time_ms:gap.start+(gap.reason==='本机采样缺失'?1:0),entry:null,exit:null});
    for(const row of samples) {
      while(gapIndex<gaps.length&&gaps[gapIndex].end<=row.time_ms)breakLine(gaps[gapIndex++]);
      lines.push(row);
    }
    while(gapIndex<gaps.length)breakLine(gaps[gapIndex++]);
    return {samples,lines,gaps,tolerance};
  }
  // Display projection only; execution decisions remain in the backend.
  // Always project from one coherent server snapshot, never accumulate deltas.
  function markGroups(groups,basis,q) {
    if(!basis||!q||basis.key!==q.key||q.time_ms<basis.time_ms)return groups;
    return groups.map(g=>{
      const v=g.valuation, c=g.costs;
      if(g.status!=='open'||g.valuation_status==='unverified'||!v||!c||g.key!==q.key)return g;
      const b=Number(v.remaining?.binance||0),m=Number(v.remaining?.mt5||0);
      if(g.pair?.type==='mt5_mt5') {
        // Converted positions use the server's signed P/L and current MT5 rates.
        if(g.conversion)return g;
        const reverse=g.direction==='reverse';
        const shortMove=(reverse?b*(q.binance.bid-basis.binance.bid):-b*(q.binance.ask-basis.binance.ask))*g.leg_contracts.binance;
        const longMove=(reverse?-m*(q.mt5.ask-basis.mt5.ask):m*(q.mt5.bid-basis.mt5.bid))*g.leg_contracts.mt5;
        if(![shortMove,longMove,v.gross,v.net_before_rebate,v.net].every(Number.isFinite))return g;
        return {...g,valuation:{...v,gross:v.gross+shortMove+longMove,
          binance_pnl_usdt:v.binance_pnl_usdt+shortMove,mt5_pnl_usd:v.mt5_pnl_usd+longMove,
          net_before_rebate:v.net_before_rebate+shortMove+longMove,net:v.net+shortMove+longMove}};
      }
      const fx=q.usdt_usd??c.usdt_usd, oldFx=basis.usdt_usd??c.usdt_usd;
      const decomposed=Number.isFinite(v.binance_pnl_usdt)&&Number.isFinite(v.mt5_pnl_usd);
      const backwards=g.direction==='reverse';
      const exchangeMove=backwards?b*(q.binance.bid-basis.binance.bid):-b*(q.binance.ask-basis.binance.ask);
      const mt5Move=backwards?-m*(q.mt5.ask-basis.mt5.ask):m*(q.mt5.bid-basis.mt5.bid);
      const binancePnl=decomposed?v.binance_pnl_usdt+exchangeMove:undefined;
      const mt5Pnl=decomposed?v.mt5_pnl_usd+mt5Move:undefined;
      // Older snapshots lack the PnL split; project price moves at their saved
      // FX until the next server snapshot, without revaluing contract notional.
      const gross=decomposed?binancePnl*fx+mt5Pnl:v.gross+exchangeMove*oldFx+mt5Move;
      const exitBinance=b*q.binance[backwards?'bid':'ask']*fx*c.binance_taker_percent/100;
      const exitMt5=m/g.contract*(Number.isFinite(g.commission_estimates?.mt5_close)?g.commission_estimates.mt5_close:c.mt5_commission_per_lot_side);
      const exit=exitBinance+exitMt5;
      if(![gross,exit,v.fees,v.carry].every(Number.isFinite))return g;
      const rebateBinance=(Number(v.rebate_fee_base_binance||0)+Math.max(0,exitBinance))*Number(c.binance_rebate_percent||0)/100;
      const rebateMt5=(Number(v.rebate_fee_base_mt5||0)+Math.max(0,exitMt5))*Number(c.mt5_rebate_percent||0)/100;
      const before=gross-v.fees-exit+v.carry;
      return {...g,valuation:{...v,...(decomposed?{binance_pnl_usdt:binancePnl,mt5_pnl_usd:mt5Pnl,valuation_fx:fx}:{}),gross,estimated_exit_fee:exit,estimated_exit_fee_binance:exitBinance,estimated_exit_fee_mt5:exitMt5,
        estimated_rebate:rebateBinance+rebateMt5,estimated_rebate_binance:rebateBinance,estimated_rebate_mt5:rebateMt5,
        net_before_rebate:before,net:before+rebateBinance+rebateMt5}};
    });
  }
  function referenceSeries(reference,localRows,since) {
    const interval=Number(reference?.interval_ms);
    if(!Number.isFinite(interval)||interval<=0)return [];
    const covered=new Set(localRows.filter(q=>q.valid!==false).map(q=>Math.floor(q.time_ms/interval)));
    const rows=(reference.samples||[]).filter(q=>q.time_ms>=since&&Number.isFinite(q.spread)&&!covered.has(Math.floor(q.time_ms/interval))).sort((a,b)=>a.time_ms-b.time_ms);
    const lines=[];let previous=null;
    for(const row of rows){
      if(previous!==null&&row.time_ms-previous>interval*1.5)lines.push([previous+interval,null]);
      lines.push([row.time_ms,row.spread]);previous=row.time_ms;
    }
    return lines;
  }
  // Prices on the chart always use A minus B. The engine stores reverse
  // entries with the opposite sign, including when both prices are negative.
  function positionTarget(group,open){
    const reverse=group.direction==='reverse',sign=reverse?-1:1;
    const basket=g=>!g.imported&&g.parameters?.exit_mode==='basket';
    const members=basket(group)?open.filter(g=>g.key===group.key&&basket(g)&&(g.direction==='reverse')===reverse):[group];
    const entry=members.length===1?group.entry:
      members.reduce((v,g)=>v+g.entry*g.qty,0)/members.reduce((v,g)=>v+g.qty,0);
    const limits=members.map(g=>g.parameters?.target_mode==='absolute'?sign*g.parameters.exit_spread_usd:
      entry-g.parameters?.take_contraction_usd);
    return sign*Math.min(...limits);
  }
  function positionSummary(groups,open,q){
    const total=groups.every(g=>Number.isFinite(g.valuation?.net))?groups.reduce((v,g)=>v+g.valuation.net,0):null;
    const reverse=groups[0].direction==='reverse',sign=reverse?-1:1;
    if(groups.some(g=>(g.direction==='reverse')!==reverse))return {total};
    const field=reverse?'entry':'exit',price=q[field];
    const targets=groups.map(g=>positionTarget(g,open));
    const target=targets.every(v=>Number.isFinite(v)&&v===targets[0])?targets[0]:null;
    const distance=target===null?null:Math.max(0,sign*(price-target));
    const summary={total,field,price,target,distance};
    if(groups.length===1&&Number.isFinite(groups[0].entry))summary.entry=sign*groups[0].entry;
    // At today's FX and costs, one unit of spread is worth the matched
    // exposure. Unequal contract multipliers have no unique break-even spread.
    let units=0,weighted=0;
    for(const g of groups){
      if(g.conversion)return summary;
      const lots=g.pair?.type==='mt5_mt5',remaining=g.valuation?.remaining;
      const a=remaining?.binance*(lots?g.leg_contracts?.binance:1);
      const b=remaining?.mt5*(lots?g.leg_contracts?.mt5:1);
      if(!Number.isFinite(a)||a<=0||!Number.isFinite(b)||Math.abs(a*(g.index_factor||1)-b)>1e-8)return summary;
      units+=a;weighted+=a*g.entry;
    }
    summary.units=units;
    if(total!==null)summary.even=price+sign*total/units;
    if(Number.isFinite(weighted))summary.entry=sign*weighted/units;
    return summary;
  }
  // One sample per second per open group plus the current basket. Do not
  // back-calculate historical fees, carry, or rebates from today's values.
  class PositionHistory {
    constructor(){this.series=new Map();}
    update(groups,selected,now){
      const key=rows=>JSON.stringify(rows.map(g=>[g.key,g.id]));
      const previous=this.series;this.series=new Map();
      const record=rows=>{
        const id=key(rows),points=previous.get(id)||[];
        const net=rows.every(g=>Number.isFinite(g.net))?rows.reduce((v,g)=>v+g.net,0):null;
        const last=points.at(-1);
        if(last&&now-last[0]>5000&&last[1]!==null)points.push([last[0]+1000,null]);
        if(last&&Math.floor(last[0]/1000)===Math.floor(now/1000)&&last[1]!==null&&net!==null)points.pop();
        if(!last||last[1]!==null||net!==null)points.push([now,net]);
        while(points.length&&(points[0][0]<now-1800000||points.length>3602))points.shift();
        this.series.set(id,points);
      };
      for(const row of groups)record([row]);
      if(groups.length>1)record(groups);
      return this.series.get(key(selected))||[];
    }
  }
  // Display-only bounds for the visible time slice. Interpolate only the two
  // viewport edges of an existing line segment; nulls still break real gaps.
  function chartAxisScale(series,view,selected={}) {
    let low=Infinity,high=-Infinity;
    const edges=[view.start,view.end];
    const add=value=>{low=Math.min(low,value);high=Math.max(high,value);};
    for(const item of series) {
      if(selected[item.name]===false)continue;
      let previous=null;
      for(const row of item.data) {
        const point=Array.isArray(row)?row:row?.value;
        const time=point?.[0],value=point?.[1];
        if(!Number.isFinite(time)||!Number.isFinite(value)){previous=null;continue;}
        if(time>=view.start&&time<=view.end)add(value);
        if(item.line!==false&&previous&&time>previous[0]) {
          for(const edge of edges)if(previous[0]<edge&&edge<time)
            add(previous[1]+(value-previous[1])*(edge-previous[0])/(time-previous[0]));
        }
        previous=point;
      }
    }
    if(!Number.isFinite(low)||!Number.isFinite(high))return null;
    const span=high-low;
    const padding=Math.max(Number.EPSILON*Math.max(1,Math.abs(low),Math.abs(high))*8,
      span>0?span*.08:Math.max(.0005,Math.abs(low)*.000001));
    const rough=Math.max((span+2*padding)/5,1e-12),power=10**Math.floor(Math.log10(rough));
    const factor=[1,2,2.5,5,10].find(x=>x*power>=rough),interval=factor*power;
    const precision=Math.max(0,-Math.floor(Math.log10(interval))+(factor===2.5?1:0));
    const round=value=>Number(value.toFixed(Math.min(14,precision+2)));
    return {min:round(Math.floor((low-padding)/interval)*interval),
      max:round(Math.ceil((high+padding)/interval)*interval),interval,precision};
  }
  // Keep platform requests separate from pair timings and count a two-leg
  // spread change once. Imported/external fills have no local dispatch clock.
  function executionStats(state,key,mode,limit=10,dispatch='all') {
    const orders=new Map(),values={},add=(name,x)=>{
      if(Number.isFinite(x)&&x>=0)(values[name]??=[]).push(x);
    };
    for(const o of state?.orders||[]){
      if(!orders.has(o.group))orders.set(o.group,[]);
      orders.get(o.group).push(o);
    }
    const groups=(state?.groups||[]).filter(g=>key&&g.key===key&&g.mode===mode&&!g.imported&&
      (dispatch==='all'||(g.entry_dispatch||orders.get(g.id)?.find(o=>o.action==='open')?.dispatch_mode)===dispatch))
      .sort((a,b)=>b.opened_ms-a.opened_ms).slice(0,limit);
    let partial=0,terminal=0,oneSided=0,settled=0,adverse=[];
    for(const g of groups)for(const action of ['open','close']){
      const all=(orders.get(g.id)||[]).filter(o=>o.action===action),t=g['execution_'+action]||{};
      const rows=all.filter(o=>o.source!=='external'&&Number.isFinite(o.dispatch_ms)&&o.result?.submitted!==false);
      if(!rows.length)continue;
      for(const o of rows){
        const r=o.result||{};
        add(o.leg+'_'+action,r.request_ms);
        add('journal',o.intent_journal_ms);
        add('confirm',r.timings?.lighter_confirmation_wait_ms);
        if(r.status==='done'&&o.requested>0&&Number.isFinite(r.qty)){
          terminal++;if(r.qty>0&&r.qty+1e-8<o.requested)partial++;
        }
      }
      const offsets=rows.map(o=>o.execution_to_dispatch_ms).filter(Number.isFinite);
      if(offsets.length)add(action+'_dispatch',Math.min(...offsets));
      if(offsets.length&&Number.isFinite(t.quote_to_execution_ms))add(action+'_signal',t.quote_to_execution_ms+Math.min(...offsets));
      add(action+'_gap',action==='open'?t.dispatch_gap_ms:t.last_dispatch_gap_ms);
      if(action==='open'){
        for(const k of ['entry_preflight_ms','entry_depth_ms','entry_prepare_ms'])add(k,t[k]);
        if(g.status!=='opening'&&all.length&&all.every(o=>o.result?.status==='done'&&Number.isFinite(o.result?.qty))){
          settled++;if(new Set(all.filter(o=>o.result.qty>0).map(o=>o.leg)).size===1)oneSided++;
        }
      }
      if(all.some(o=>o.source==='external')||new Set(rows.filter(o=>o.result?.qty>0).map(o=>o.leg)).size!==2)continue;
      if(t.confirmed_ms)add(action,t.elapsed_ms);
      const delta=rows.find(o=>Number.isFinite(o.spread_slippage))?.spread_slippage;
      if(Number.isFinite(delta))adverse.push(Math.max(0,action==='open'?-delta:delta));
    }
    const mean=v=>v.reduce((sum,x)=>sum+x,0)/v.length;
    for(const [k,v] of Object.entries(values)){
      v.sort((a,b)=>a-b);values[k]={samples:v.length,avg:mean(v),p95:v[Math.ceil(.95*v.length)-1],max:v.at(-1)};
    }
    return {count:groups.length,values,partial,terminal,oneSided,settled,adverse:adverse.length?mean(adverse):null};
  }
  const api={QuoteBuffer,ChartBuffer,renderPoints,chartSeries,referenceSeries,sameChartMarket,markGroups,chartAxisScale,executionStats,positionSummary,positionTarget,PositionHistory};
  if(typeof module!=='undefined')module.exports=api;
  else root.GoldPairQuotes=api;
})(typeof window!=='undefined'?window:globalThis);
