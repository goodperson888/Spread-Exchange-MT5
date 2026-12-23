const {test}=require('node:test');
const assert=require('node:assert/strict');
const {QuoteBuffer,ChartBuffer,renderPoints,chartSeries,referenceSeries,sameChartMarket,markGroups,chartAxisScale}=require('../quote-stream.js');

test('exchange long and MT5 short mark to closing bid and ask with the locked close commission',()=>{
 const basis={key:'long',time_ms:1000,usdt_usd:1,binance:{bid:90,ask:90.1},mt5:{bid:99.9,ask:100}};
 const latest={...basis,time_ms:1250,binance:{bid:94,ask:94.1}};
 const group={key:'long',status:'open',direction:'reverse',contract:100,pair:{type:'exchange_mt5'},
  commission_estimates:{mt5_close:6},costs:{usdt_usd:1,binance_taker_percent:0,mt5_commission_per_lot_side:100},
  valuation:{binance_pnl_usdt:-.1,mt5_pnl_usd:-.1,gross:-.2,fees:.04,carry:0,remaining:{binance:1,mt5:1}}};
 const value=markGroups([group],basis,latest)[0].valuation;
 assert.ok(Math.abs(value.gross-3.8)<1e-8);assert.equal(value.estimated_exit_fee_mt5,.06);
 assert.ok(Math.abs(value.net-3.7)<1e-8);
});
const q=(t,entry=1,key='a')=>({time_ms:t,entry,exit:entry+.2,key});
test('zoom axis follows visible line segments without reaching across missing quotes',()=>{
 const rows=[[0,-100],[100,-.00004],[200,.00004],[300,100]],before=JSON.stringify(rows);
 const scale=chartAxisScale([{name:'spread',data:rows}],{start:125,end:175});
 assert.ok(scale.min<-.00002&&scale.min>-.0001);
 assert.ok(scale.max>.00002&&scale.max<.0001);
 assert.ok(scale.interval<=.00002);assert.ok(scale.precision>=5);
 assert.equal(JSON.stringify(rows),before);
 const broken=[{name:'spread',data:[[0,2],[100,null],[200,3]]}];
 assert.equal(chartAxisScale(broken,{start:110,end:190}),null);
 assert.equal(chartAxisScale([{name:'trade',line:false,data:[[0,2],[200,3]]}],{start:50,end:150}),null);
});
test('zoom axis excludes hidden lines and stays finite for constant and empty slices',()=>{
 const series=[{name:'spread',data:[[0,-7.90001],[100,-7.89999]]},
  {name:'reference',data:[[0,100],[100,200]]}];
 const scale=chartAxisScale(series,{start:0,end:100},{reference:false});
 assert.ok(scale.min< -7.90001);assert.ok(scale.max> -7.89999&&scale.max< -7.89);
 for(const value of [-100,0,100]){
  const flat=chartAxisScale([{name:'flat',data:[[1,value]]}],{start:0,end:2});
  assert.ok(Number.isFinite(flat.min)&&Number.isFinite(flat.max)&&flat.min<value&&flat.max>value);
  assert.ok(flat.interval>0);
 }
 assert.equal(chartAxisScale(series,{start:101,end:102},{reference:false}),null);
 assert.equal(chartAxisScale(series,{start:0,end:100},{spread:false,reference:false}),null);
});
test('reference lines preserve gaps, yield to local quotes and never change executable samples',()=>{
 const reference={interval_ms:60000,samples:[{time_ms:60000,spread:10},{time_ms:120000,spread:11},{time_ms:240000,spread:12}]};
 const local=[q(120100,2)],before=JSON.stringify(local);
 assert.deepEqual(referenceSeries(reference,local,0),[[60000,10],[120000,null],[240000,12]]);
 assert.equal(JSON.stringify(local),before);
 assert.deepEqual(referenceSeries(reference,[{...local[0],valid:false}],100000),[[120000,11],[180000,null],[240000,12]]);
 assert.deepEqual(referenceSeries(null,local,0),[]);
});
test('Lighter chart accepts an executable relocation only for the same market and accounts',()=>{
 const key='lighter|123|3|live|main|PAXG|native|C:/old.exe|1001|broker|XAUUSD|42';
 const moved=key.replace('C:/old.exe','D:/new.exe');
 assert.ok(sameChartMarket(key,moved));
 for(const i of [1,2,3,4,5,6,8,9,10,11]){
  const parts=moved.split('|');parts[i]+='-other';assert.equal(sameChartMarket(key,parts.join('|')),false);
 }
});
test('same terminal pair chart keeps identity and both symbols isolated on relocation',()=>{
 const key='mt5_mt5|live|native|C:/old.exe|123|broker|GOLD-FUT|GOLD-SPOT|42|p1';
 assert.equal(sameChartMarket(key,key.replace('C:/old.exe','D:/new.exe')),true);
 for(const index of [1,2,4,5,6,7,8,9]) {
  const parts=key.split('|');parts[index]+='-different';assert.equal(sameChartMarket(key,parts.join('|')),false);
 }
});
test('equal lot MT5 pairs project each contract multiplier and preserve commissions and rebates',()=>{
 const basis={key:'native',time_ms:100,binance:{ask:100},mt5:{bid:90}};
 const latest={...basis,time_ms:101,binance:{ask:102},mt5:{bid:93}};
 const group={key:'native',status:'open',pair:{type:'mt5_mt5'},leg_contracts:{binance:100,mt5:10},costs:{},
  valuation:{gross:10,net_before_rebate:8,net:8.5,fees:1,estimated_exit_fee:1,estimated_rebate:.5,
   binance_pnl_usdt:7,mt5_pnl_usd:3,remaining:{binance:.01,mt5:.01}}};
 const value=markGroups([group],basis,latest)[0].valuation;
 assert.equal(value.gross,8.3);assert.equal(value.net,6.8);
 assert.equal(value.fees,1);assert.equal(value.estimated_exit_fee,1);assert.equal(value.estimated_rebate,.5);
 assert.equal(group.valuation.gross,10);
 assert.deepEqual(markGroups([{...group,status:'closed'}],basis,latest)[0].valuation,group.valuation);
});
test('duplicate timestamps never rewrite history; resync retains received live points',()=>{
 const b=new QuoteBuffer();b.merge([q(100),q(102,2)]);
 const rows=b.replaceHistory([q(100,99),q(101)],0,'a');
 assert.deepEqual(rows.map(x=>x.time_ms),[100,101,102]);assert.equal(rows[0].entry,1);
});
test('buffer bounds and account switch discard unrelated samples',()=>{
 const b=new QuoteBuffer(2);assert.equal(b.merge([q(1),q(2),q(3)]).length,2);
 const rows=b.merge([q(4,2,'b')],0,'b');assert.deepEqual(rows.map(x=>x.key),['b']);
});
test('live capacity never evicts selected archived history and total memory stays bounded',()=>{
 const b=new ChartBuffer(3,4);
 b.merge([q(100,7)],0,'a');
 b.replaceHistory([q(1),q(2),q(3),q(4),q(100,99)],0,'a');
 for(let t=101;t<120;t++)b.merge([q(t)],0,'a');
 assert.deepEqual(b.rows.map(x=>x.time_ms),[2,3,4,100,117,118,119]);
 assert.ok(b.rows.length<=7);
 assert.equal(b.merge([],118,'a').length,2);
 assert.deepEqual(b.merge([q(121,1,'b')],0,'b').map(x=>x.time_ms),[121]);
});
test('chart history merges without duplicates, keeps live values and expands again after narrowing',()=>{
 const b=new ChartBuffer(3,4);
 b.merge([q(100,7)],0,'a');
 assert.equal(b.replaceHistory([q(1),q(100,99)],0,'a').at(-1).entry,7);
 assert.deepEqual(b.merge([],50,'a').map(x=>x.time_ms),[100]);
 assert.deepEqual(b.replaceHistory([q(1),q(2),q(100,99)],0,'a').map(x=>x.time_ms),[1,2,100]);
 assert.equal(b.rows.at(-1).entry,7);
});
test('every new live tick is rendered; closed UTC buckets remain stable',()=>{
 const rows=Array.from({length:7000},(_,i)=>q(i*1000));
 const first=renderPoints(rows,86400000);const next=renderPoints([...rows,q(6999001,2)],86400000);
 assert.equal(next.at(-1).time_ms,6999001);
 assert.deepEqual(first.filter(x=>x.time_ms<6900000),next.filter(x=>x.time_ms<6900000));
 assert.ok(next.some(x=>x.time_ms===6999000));
});

test('thinning keeps both real quote extrema and both sides of brief waits inside one bucket',()=>{
 const rows=Array.from({length:7100},(_,i)=>q(i*100));
 rows[10].entry=-5;rows[11].exit=12;rows[12].entry=7;rows[12].exit=8;
 rows[13].entry=-4;rows[13].exit=-3;
 rows[25]={kind:'quote_wait',valid:false,time_ms:2500,key:'a'};
 const {samples,lines}=chartSeries(rows,86400000);
 assert.ok(samples.length<rows.length);
 for(const i of [10,11,12,13,24,26])assert.ok(samples.includes(rows[i]));
 const index=lines.findIndex(row=>row.entry===null);
 assert.equal(lines[index-1],rows[24]);assert.equal(lines[index+1],rows[26]);
});

test('zoom detail survives archive reloads without replacing live prices or leaking to another pair',()=>{
 const b=new ChartBuffer();b.merge([q(3,30)],0,'a');
 b.replaceFocus([q(2,20),q(3,99)],0,'a');
 assert.deepEqual(b.replaceHistory([q(1),q(2,7)],0,'a').map(x=>x.entry),[1,20,30]);
 assert.deepEqual(b.merge([q(4,4,'b')],0,'b').map(x=>x.entry),[4]);
});

test('zoomed viewport retains subsecond historical quotes',()=>{
 const rows=Array.from({length:7000},(_,i)=>q(i*50));
 const visible=renderPoints(rows,86400000,{start:100000,end:101000});
 assert.equal(visible.filter(x=>x.time_ms>=100000&&x.time_ms<=101000).length,21);
});

test('terminal relocation retains market history while identity changes stay isolated',()=>{
 const key='live|native|XAUUSDT|native|C:/old.exe|123|broker|XAUUSD|42';
 const moved=key.replace('C:/old.exe','D:/new.exe');
 assert.equal(sameChartMarket(key,moved),true);
 for(const index of [0,1,2,3,5,6,7,8]){
  const parts=key.split('|');parts[index]+='-different';
  assert.equal(sameChartMarket(key,parts.join('|')),false);
 }
 const b=new QuoteBuffer();b.merge([q(1,1,key)],0,key);
 b.replaceHistory([q(2,2,moved),q(3,3,key.replace('|123|','|456|'))],0,moved);
 assert.deepEqual(b.rows.map(x=>x.entry),[1,2]);
});

test('long sample gaps insert a null and never synthesize executable prices',()=>{
 const rows=[0,1000,2000,300000,301000].map(t=>q(t));
 const series=chartSeries(rows,86400000);
 assert.deepEqual(series.gaps,[{start:2000,end:300000,reason:'本机采样缺失'}]);
 assert.deepEqual(series.lines.filter(x=>x.entry===null),[{time_ms:2001,entry:null,exit:null}]);
 assert.deepEqual(series.samples,rows);
 assert.ok(series.lines.every((x,i,a)=>i===0||x.time_ms>=a[i-1].time_ms));
});

test('waiting markers preserve a real gap without inventing executable prices',()=>{
 const marker={key:'a',kind:'quote_wait',time_ms:1000,valid:false,quote_health:{
  issues:['A_STALE'],stage:'waiting_exchange',refresh_in_flight:true,
  refresh_error_code:'NONE',refresh_elapsed_ms:250,refresh_request_ms:90,refresh_retry_ms:0,wait_elapsed_ms:1000,
  raw_error:'PRIVATE',refresh_token:'PRIVATE'}};
 const rows=[q(0),marker,q(2000)],before=JSON.stringify(rows),buffer=new QuoteBuffer();
 buffer.merge([...rows,{time_ms:3000,key:'a'}, {...marker,time_ms:4000,kind:'quote'}],0,'a');
 assert.deepEqual(buffer.rows,rows);
 const series=chartSeries(buffer.rows,86400000);
 assert.deepEqual(series.samples,[rows[0],rows[2]]);
 assert.equal(series.lines.filter(x=>x.entry===null).length,1);
 assert.deepEqual(series.gaps[0].quote_health,{issues:['A_STALE'],stage:'waiting_exchange',
  refresh_in_flight:true,refresh_error_code:'NONE',refresh_elapsed_ms:250,refresh_request_ms:90,
  refresh_retry_ms:0,wait_elapsed_ms:1000});
 assert.doesNotMatch(JSON.stringify(series.gaps),/PRIVATE/);
 assert.equal(JSON.stringify(rows),before);
});

test('a short wait coalesced with recovery is restored once from history',()=>{
 const gap={key:'a',kind:'quote_wait',time_ms:1000,valid:false},
  rows=[q(0),{...q(1100),gap_before:gap}],before=JSON.stringify(rows),buffer=new ChartBuffer();
 buffer.merge([rows[1]],0,'a');buffer.replaceHistory(rows,0,'a');
 assert.deepEqual(buffer.rows.map(x=>x.time_ms),[0,1000,1100]);
 assert.deepEqual(chartSeries(buffer.rows,86400000).samples.map(x=>x.time_ms),[0,1100]);
 assert.equal(chartSeries(buffer.rows,86400000).gaps.length,1);
 assert.equal(JSON.stringify(rows),before);
 for(const change of [{key:'b'},{time_ms:1100},{time_ms:1200},{time_ms:NaN},{valid:true},{kind:'quote'}]) {
  const b=new QuoteBuffer();b.merge([q(0),{...q(1100),gap_before:{...gap,...change}}],0,'a');
  assert.deepEqual(b.rows.map(x=>x.time_ms),[0,1100]);
 }
});

test('gray gaps retain allowlisted socket and HTTP cause evidence without raw responses',()=>{
 const marker={key:'a',kind:'quote_wait',time_ms:1000,valid:false,quote_health:{
  issues:['A_STALE'],stage:'waiting_exchange',a_quote_role:'rest_cache',a_age_ms:60000,
  refresh_trigger:'ALIGNMENT_HEADROOM',exchange_stream:{state:'streaming',route:'proxy',
   since_last_book_ms:3200,pong_age_ms:1000,book_messages:20,token:'PRIVATE'},
  refresh_policy:{reason:'RECOVERY_PRIORITY',needed:true,allowed:true,urgent:true,
   budget_used:34,budget_read_limit:46,reserved_reads:6,budget_backoff_ms:0,token:'PRIVATE'},
  refresh_failure:{error_code:'LIGHTER_PUBLIC',http_status:503,exception_type:'ApiError',raw:'PRIVATE'},
  refresh_cause:{error_code:'TIMEOUT',exception_type:'TimeoutError',url:'PRIVATE'}}};
 const health=chartSeries([q(0),marker,q(2000)],86400000).gaps[0].quote_health;
 assert.equal(health.a_quote_role,'rest_cache');assert.equal(health.exchange_stream.since_last_book_ms,3200);
 assert.equal(health.exchange_stream.pong_age_ms,1000);assert.equal(health.refresh_failure.http_status,503);
 assert.equal(health.refresh_policy.reason,'RECOVERY_PRIORITY');assert.equal(health.refresh_policy.urgent,true);
 assert.equal(health.refresh_policy.reserved_reads,6);assert.equal(health.refresh_policy.budget_used,34);
 assert.equal(health.refresh_cause.exception_type,'TimeoutError');assert.doesNotMatch(JSON.stringify(health),/PRIVATE/);
 marker.quote_health.refresh_cause={http_status:900,exception_type:'PRIVATE',error_code:'PRIVATE'};
 marker.quote_health.refresh_policy={reason:'PRIVATE',urgent:'PRIVATE',budget_used:-1,budget_read_limit:Infinity};
 const filtered=chartSeries([q(0),marker,q(2000)],86400000).gaps[0].quote_health;
 assert.equal(filtered.refresh_cause,undefined);
 assert.equal(filtered.refresh_policy,undefined);
});

test('invalid leading middle and trailing quotes cannot appear as executable lines',()=>{
 for(const rows of [
  [{...q(0),valid:false},q(1000),q(2000)],
  [q(0),{...q(1000),valid:false},q(2000)],
  [q(0),q(1000),{...q(2000),valid:false}],
  [{...q(0),valid:false},{...q(1000),valid:false}]
 ]){
  const series=chartSeries(rows,86400000);
  assert.equal(series.gaps.length,1);
  assert.match(series.gaps[0].reason,/无效/);
  assert.deepEqual(series.samples,rows.filter(x=>x.valid!==false));
  assert.equal(series.lines.filter(x=>x.entry===null).length,1);
  assert.ok(series.lines.every((x,i,a)=>i===0||x.time_ms>=a[i-1].time_ms));
 }
});

test('a short invalid tick does not shade the preceding valid period or conceal missing history',()=>{
 const rows=[q(0),q(1000),q(2000),{...q(2900),valid:false},q(2910)];
 const series=chartSeries(rows,86400000);
 assert.deepEqual(series.gaps,[{start:2900,end:2910,reason:'报价无效或过期'}]);
 assert.deepEqual(series.lines.map(x=>x.time_ms),[0,1000,2000,2900,2910]);
 assert.equal(series.lines.at(-2).entry,null);
 const paused=chartSeries([...rows.slice(0,3),{...q(60000),valid:false}],86400000);
 assert.deepEqual(paused.gaps,[{start:2000,end:60000,reason:'本机采样缺失'},
  {start:60000,end:60000,reason:'报价无效或过期',open:true}]);
 assert.equal(paused.lines.at(-1).time_ms,60000);
});

test('detect gaps before thinning while retaining normal minute archive cadence',()=>{
 const rows=Array.from({length:7000},(_,i)=>q(i*1000+(i>=1000?600000:0)));
 const series=chartSeries(rows,30*86400000);
 assert.equal(series.gaps.length,1);
 assert.ok(series.samples.length<rows.length);
 assert.equal(series.lines.filter(x=>x.entry===null).length,1);
 assert.equal(chartSeries(Array.from({length:100},(_,i)=>q(i*60000)),30*86400000).gaps.length,0);
});

test('invalid chart interval keeps only the latest invalid sample diagnostic and leaves source rows intact',()=>{
 const first={issues:['A_STALE'],checked_ms:1000,a_age_ms:4000,b_age_ms:0},
  latest={issues:['LOCAL_SKEW','LOCAL_SKEW','<img src=x>'],checked_ms:2000,
   a_age_ms:2500,b_age_ms:0,local_skew_ms:2500,max_quote_age_ms:3000,max_clock_skew_ms:2000,
   raw_error:'PRIVATE',account:'PRIVATE',a_bid:100};
 const rows=[q(0),{...q(1000),valid:false,quote_health:first},
  {...q(2000),valid:false,quote_health:latest},q(3000)];
 const before=JSON.stringify(rows),series=chartSeries(rows,86400000);
 assert.deepEqual(series.gaps,[{start:1000,end:3000,reason:'报价无效或过期',quote_health:{
  issues:['LOCAL_SKEW'],checked_ms:2000,a_age_ms:2500,b_age_ms:0,local_skew_ms:2500,
  max_quote_age_ms:3000,max_clock_skew_ms:2000}}]);
 assert.deepEqual(series.samples,[rows[0],rows[3]]);
 assert.equal(series.lines.filter(x=>x.entry===null).length,1);
 assert.equal(JSON.stringify(rows),before);
 assert.doesNotMatch(JSON.stringify(series.gaps),/PRIVATE|img|a_bid/);
});

test('malformed or absent health metadata does not fabricate a diagnostic for a legacy gap',()=>{
 for(const health of [undefined,{}, {issues:'A_STALE'},{issues:['<script>']},
  {issues:['B_STALE'],a_age_ms:NaN,b_age_ms:'PRIVATE',local_skew_ms:Infinity}]) {
  const series=chartSeries([q(0),{...q(1000),valid:false,quote_health:health},q(2000)],86400000);
  const gap=series.gaps[0];
  if(health?.issues?.[0]==='B_STALE')assert.deepEqual(gap.quote_health,{issues:['B_STALE']});
  else assert.deepEqual(gap,{start:1000,end:2000,reason:'报价无效或过期'});
 }
 const series=chartSeries([q(0),{...q(1000),valid:false,quote_health:{issues:['A_STALE']}},
  {...q(2000),valid:false},q(3000)],86400000);
 assert.equal(series.gaps[0].quote_health,undefined); // Do not mislabel the latest legacy sample.
});

test('open group mark-to-market moves with the latest quote while closed group stays fixed',()=>{
 const basis={key:'a',time_ms:1000,usdt_usd:1,binance:{ask:100},mt5:{bid:99}};
 const latest={key:'a',time_ms:1250,usdt_usd:1,binance:{ask:101},mt5:{bid:100}};
 const open={id:'open',key:'a',status:'open',contract:100,qty:1,costs:{usdt_usd:1,binance_taker_percent:0,mt5_commission_per_lot_side:0},valuation:{gross:-1,fees:0,carry:0,estimated_exit_fee:1,net:-2,remaining:{binance:1,mt5:1}}};
 const closed={id:'closed',key:'a',status:'closed',valuation:{gross:7,net:6}};
 const rows=markGroups([open,closed],basis,latest);
 assert.equal(rows[0].valuation.gross,-1);
 assert.equal(rows[0].valuation.net,-1);
 assert.deepEqual(rows[1],closed);
 const unverified={...open,valuation_status:'unverified'};
 assert.deepEqual(markGroups([unverified],basis,latest)[0],unverified);
});
test('minute archives remain continuous when recent live ticks dominate the window',()=>{
 const archive=Array.from({length:101},(_,i)=>({...q(i*60000),sample_interval_ms:60000}));
 const live=Array.from({length:1000},(_,i)=>q(6000000+(i+1)*1000));
 assert.equal(chartSeries([...archive,...live],7*86400000).gaps.length,0);
 const interrupted=archive.filter((_,i)=>i<20||i>30);
 const series=chartSeries([...interrupted,...live],7*86400000);
 assert.equal(series.gaps.length,1);
 assert.equal(series.lines.filter(x=>x.entry===null).length,1);
 const month=archive.map(row=>({...row,time_ms:row.time_ms*4,sample_interval_ms:180000}));
 assert.equal(chartSeries([...month,...live.map(row=>({...row,time_ms:row.time_ms+18000000}))],30*86400000).gaps.length,0);
});

test('live projected profit preserves incurred rebates and reprices future fee rebates',()=>{
 const basis={key:'a',time_ms:1000,usdt_usd:1,binance:{ask:100},mt5:{bid:99}};
 const latest={key:'a',time_ms:1250,usdt_usd:1,binance:{ask:110},mt5:{bid:102}};
 const group={key:'a',status:'open',contract:100,costs:{usdt_usd:1,binance_taker_percent:1,mt5_commission_per_lot_side:100,binance_rebate_percent:30,mt5_rebate_percent:50},
   valuation:{gross:10,fees:10,carry:1,rebate_fee_base_binance:6,rebate_fee_base_mt5:4,remaining:{binance:1,mt5:1}}};
 const v=markGroups([group],basis,latest)[0].valuation;
 assert.equal(v.gross,3);assert.equal(v.estimated_exit_fee,2.1);
 assert.equal(v.estimated_rebate_binance,2.13);assert.equal(v.estimated_rebate_mt5,2.5);
 assert.ok(Math.abs(v.net_before_rebate-(-8.1))<1e-9);
 assert.ok(Math.abs(v.net-(-3.47))<1e-9);
 assert.equal(group.valuation.net,undefined);
});


test('USDT futures PnL projection converts price differences, never contract notional',()=>{
 const basis={key:'a',usdt_usd:1,binance:{ask:3990},mt5:{bid:3991}};
 const latest={key:'a',usdt_usd:.99,binance:{ask:3990},mt5:{bid:3991}};
 const group={key:'a',status:'open',contract:100,costs:{usdt_usd:1,binance_taker_percent:0,mt5_commission_per_lot_side:0},
  valuation:{gross:1,binance_pnl_usdt:10,mt5_pnl_usd:-9,fees:0,carry:0,remaining:{binance:1,mt5:1}}};
 const v=markGroups([group],basis,latest)[0].valuation;
 assert.ok(Math.abs(v.gross-.9)<1e-9);assert.equal(v.binance_pnl_usdt,10);
 const moved={...latest,binance:{ask:3989},mt5:{bid:3992}};
 const next=markGroups([group],basis,moved)[0].valuation;
 assert.ok(Math.abs(next.gross-(11*.99-8))<1e-9);
 const legacy={...group,valuation:{...group.valuation}};
 delete legacy.valuation.binance_pnl_usdt;delete legacy.valuation.mt5_pnl_usd;
 assert.equal(markGroups([legacy],basis,latest)[0].valuation.gross,1);
});


test('reverse MT5 profit projection uses A bid and B ask with their own multipliers',()=>{
 const basis={key:'a',time_ms:1000,binance:{bid:90,ask:90.1},mt5:{bid:99.9,ask:100}};
 const latest={...basis,time_ms:1100,binance:{bid:93,ask:94},mt5:{bid:97,ask:98}};
 const group={key:'a',status:'open',pair:{type:'mt5_mt5'},direction:'reverse',costs:{},leg_contracts:{binance:100,mt5:10},
   valuation:{gross:0,net_before_rebate:-.1,net:-.08,binance_pnl_usdt:0,mt5_pnl_usd:0,remaining:{binance:.01,mt5:.01}}};
 const v=markGroups([group],basis,latest)[0].valuation;
 assert.ok(Math.abs(v.gross-3.2)<1e-8);assert.ok(Math.abs(v.net-3.12)<1e-8);
 assert.ok(Math.abs(v.binance_pnl_usdt-3)<1e-8);assert.ok(Math.abs(v.mt5_pnl_usd-.2)<1e-8);
 assert.equal(group.valuation.gross,0);
});

test('speed windows isolate pair, mode and dispatch, count spread drift once and exclude external exits',()=>{
 const {executionStats}=require('../quote-stream.js');
 const g={id:'a',mode:'live',key:'pair',opened_ms:500,entry_dispatch:'serial',execution_open:{confirmed_ms:700,elapsed_ms:200,quote_to_execution_ms:13}};
 const groups=[g,{...g,id:'b',mode:'paper'},{...g,id:'c',key:'other'},{...g,id:'d',entry_dispatch:'parallel'}];
 const order={action:'open',group:'a',leg:'binance',dispatch_ms:520,execution_to_dispatch_ms:20,requested:1,result:{status:'done',qty:1,request_ms:130},spread_slippage:-.2};
 const orders=[order,{...order,leg:'mt5',result:{status:'done',qty:1,request_ms:50}},
  {...order,action:'close',source:'external'}, {...order,action:'close',leg:'mt5',result:{status:'done',qty:.6,request_ms:60}},
  {...order,group:'b'},{...order,group:'c'},{...order,group:'d'}];
 const stats=executionStats({groups,orders},'pair','live',10,'serial');
 assert.equal(stats.count,1);assert.equal(stats.values.binance_open.samples,1);assert.equal(stats.values.mt5_open.p95,50);
 assert.equal(stats.values.open.avg,200);assert.equal(stats.values.binance_close,undefined);
 assert.equal(stats.partial,1);assert.equal(stats.terminal,3);assert.equal(stats.adverse,.2);
 assert.equal(stats.values.open_signal.avg,33);assert.equal(stats.values.close_signal,undefined);
 assert.equal(executionStats({groups:[{...g,status:'opening'}],orders:[order]},'pair','live').settled,0);
 assert.equal(executionStats({groups,orders},'pair','live',10,'parallel').oneSided,1);
});

test('price break-even uses current FX-adjusted net, matched exposure and the executable close quote',()=>{
 const {positionSummary}=require('../quote-stream.js');
 const group={key:'p',entry:-22.032,qty:1,parameters:{target_mode:'contraction',take_contraction_usd:1},
   valuation:{net:-.99,remaining:{binance:1,mt5:1}}};
 const q={entry:-23.05,exit:-21.1};
 const f=positionSummary([group],[group],q);
 assert.equal(f.price,-21.1);assert.equal(f.target,-23.032);assert.ok(Math.abs(f.even+22.09)<1e-8);
 assert.ok(Math.abs(f.distance-1.932)<1e-8);
 const rev={...group,direction:'reverse',entry:22.032,pair:{type:'mt5_mt5'},leg_contracts:{binance:100,mt5:100},
   valuation:{net:-.5,remaining:{binance:.02,mt5:.02}}};
 const r=positionSummary([rev],[rev],q);
 assert.equal(r.field,'entry');assert.equal(r.target,-21.032);assert.equal(r.even,-22.8);
 rev.leg_contracts.mt5=10;assert.equal(positionSummary([rev],[rev],q).even,undefined);
});

test('a basket target is based on all open members even when only one group is selected',()=>{
 const {positionSummary}=require('../quote-stream.js');
 const first={key:'p',entry:4,qty:1,parameters:{exit_mode:'basket',target_mode:'contraction',take_contraction_usd:1},
   valuation:{net:1,remaining:{binance:1,mt5:1}}};
 const second={...first,entry:8,qty:3,valuation:{net:2,remaining:{binance:3,mt5:3}}};
 const all=[first,second],q={entry:6,exit:7};
 assert.equal(positionSummary([first],all,q).target,6);
 const result=positionSummary(all,all,q);
 assert.equal(result.entry,7);assert.equal(result.even,7.75);assert.equal(result.total,3);
});

test('position history leaves gaps and never joins totals after group membership changes',()=>{
 const {PositionHistory}=require('../quote-stream.js'),history=new PositionHistory();
 const a={key:'pair',id:'a',net:-1},b={key:'pair',id:'b',net:3};
 const record=(rows,at,selected=rows)=>history.update(rows,selected,at).map(p=>p[1]);
 assert.deepEqual(record([a,b],1000),[2]);
 assert.deepEqual(record([a,b],2000,[a]),[-1,-1]);
 assert.deepEqual(record([a,{...b,net:null}],3000),[2,2,null]);
 assert.deepEqual(record([a,b],4000),[2,2,null,2]);
 assert.deepEqual(record([a,b],14000),[2,2,null,2,null,2]);
 assert.deepEqual(record([a,{...b,id:'c'}],15000),[2]);
 assert.deepEqual(record([{...a,key:'new'}],16000),[-1]);
});
