/* Bounded immutable client sample buffer; transport cadence is independent of paint cadence. */
(function(root) {
  const quoteIssueCodes=new Set(['MISSING_QUOTE','KEY_MISMATCH','A_INVALID_PRICES','B_INVALID_PRICES',
    'A_MISSING_TIME','B_MISSING_TIME','A_FUTURE','B_FUTURE','A_STALE','B_STALE','LOCAL_SKEW','UNKNOWN']);
  function sameChartMarket(a,b) {
    if(a===b)return true;
    const left=String(a||'').split('|'),right=String(b||'').split('|');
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
  class ChartBuffer {
    constructor(liveCapacity=30000,historyCapacity=20000) {
      this.live=new QuoteBuffer(liveCapacity);this.historyCapacity=historyCapacity;
      this.history=new QuoteBuffer(historyCapacity);this.rows=[];
    }
    merge(samples,since=0,key=null) {
      const live=this.live.merge(samples,since,key),history=this.history.merge([],since,key);
      const rows=[];let i=0,j=0;
      while(i<history.length||j<live.length) {
        if(i===history.length)rows.push(live[j++]);
        else if(j===live.length||history[i].time_ms<live[j].time_ms)rows.push(history[i++]);
        else {if(history[i].time_ms===live[j].time_ms)i++;rows.push(live[j++]);}
      }
      this.rows=rows;return rows;
    }
    replaceHistory(samples,since,key) {
      this.history=new QuoteBuffer(this.historyCapacity);
      this.history.merge(samples,since,key);
      return this.merge([],since,key);
    }
  }
  // Fixed UTC buckets keep past representatives stable as the right edge grows.
  function renderPoints(rows,windowMs,view=null) {
    if(rows.length<=6000)return rows;
    const step=Math.max(1,Math.ceil(windowMs/6000));let previous=null;
    const liveStart=(rows.at(-1)?.time_ms||0)-60000;
    return rows.filter(q=>{if(q.time_ms>=liveStart)return true;const localStep=view&&q.time_ms>=view.start&&q.time_ms<=view.end?Math.max(1,Math.ceil((view.end-view.start)/6000)):step;const bucket=Math.floor(q.time_ms/localStep);if(bucket===previous)return false;previous=bucket;return true;});
  }
  function chartSeries(rows,windowMs,view=null) {
    // Detect holes before display thinning; never draw through invalid quotes.
    const intervals=[];
    for(let i=1;i<rows.length;i++)if(rows[i].time_ms>rows[i-1].time_ms)intervals.push(rows[i].time_ms-rows[i-1].time_ms);
    intervals.sort((a,b)=>a-b);
    const tolerance=Math.max(10000,Math.min(60000,intervals[Math.floor(intervals.length/2)]||0)*3);
    const gaps=[],valid=[];let previous=null,invalidStart=null,invalidHealth=null;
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
        for(const field of ['reconnects','connection_number','data_messages','book_messages','app_pings',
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
    const finishInvalid=end=>{
      gaps.push({start:invalidStart,end,reason:'报价无效或过期',...(invalidHealth?{quote_health:invalidHealth}:{})});
      invalidStart=null;invalidHealth=null;
    };
    const cadence=row=>Number.isFinite(row?.sample_interval_ms)?Math.max(0,row.sample_interval_ms):0;
    for(const row of rows) {
      if(row.valid===false) {invalidStart??=previous?.time_ms??row.time_ms;invalidHealth=health(row);continue;}
      if(invalidStart!==null)finishInvalid(row.time_ms);
      else if(previous&&row.time_ms-previous.time_ms>Math.max(tolerance,3*cadence(previous),3*cadence(row)))gaps.push({start:previous.time_ms,end:row.time_ms,reason:'本机采样缺失'});
      valid.push(row);previous=row;
    }
    if(invalidStart!==null)finishInvalid(rows.at(-1).time_ms);
    const samples=renderPoints(valid,windowMs,view),lines=[];let gapIndex=0;
    for(const row of samples) {
      while(gapIndex<gaps.length&&gaps[gapIndex].end<=row.time_ms){
        const gap=gaps[gapIndex++];lines.push({time_ms:gap.start+1,entry:null,exit:null});
      }
      lines.push(row);
    }
    if(gapIndex<gaps.length)lines.push({time_ms:gaps[gapIndex].start+1,entry:null,exit:null});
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
  const api={QuoteBuffer,ChartBuffer,renderPoints,chartSeries,referenceSeries,sameChartMarket,markGroups,chartAxisScale};
  if(typeof module!=='undefined')module.exports=api;
  else root.GoldPairQuotes=api;
})(typeof window!=='undefined'?window:globalThis);
