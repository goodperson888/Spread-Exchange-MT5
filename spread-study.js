'use strict';
// Display only. Settings are submitted explicitly; this module never places orders.
window.GoldPairStudy = (() => {
  const el=id=>document.getElementById('study-'+id);
  const methods={quantile:'分位数',touch:'高频触及',z:'Z-Score',trend:'趋势通道',ema:'EMA 通道',off:'已关闭'};
  const policies={reference:'仅供参考',alert:'页面提醒',confirm:'手动确认',filter:'自动附加过滤'};
  const tips={quantile:'分别取卖出线的高分位和买入线的低分位，中心为各自的中位数。',
    touch:'在高分位至 99% 和 1% 至低分位之间逐档寻找独立触及最多的价位。连续停留只算一次。',
    z:'以各线均值为中心，边界距离为标准差乘设定倍数。',trend:'以各线的线性趋势为中心，用趋势残差标准差画边界。',
    ema:'以各线的指数移动均值为中心，按窗口标准差画边界。',off:'保留原策略阈值。'};
  const policy={reference:'不影响原有开平仓。',alert:'仅在页面打开时提示，不改变原策略。',
    confirm:'需先切换到手动开仓模式。点击对应按钮后确认，后台再次核对信号；不限制原有自动策略。',
    filter:'须另行启动自动开仓。边界、回归空间和原策略条件都通过才允许新开仓；预热或数据缺失时拦截。手动开仓不受该过滤限制。'};
  const fmt=x=>Number.isFinite(x)?Number(x.toFixed(Math.abs(x)<.01?6:3)).toString():'—';
  const cash=x=>Number.isFinite(x)?(x>0?'+':'')+x.toFixed(2)+' USD':'—';
  const fields=['preset','method','minutes','upper','lower','z','mode','pullback','horizon','reserve'];
  const strings=new Set(['preset','method','mode']);
  let study=null,dirty=false,revision='',lastAlert='',reviewStamp='',previousRows='';
  function explain(){
    const preset=study.presets[el('preset').value],method=el('method').value;
    const quantile=['quantile','touch'].includes(method);
    for(const k of ['upper','lower'])el(k+'-label').hidden=!quantile;
    el('z-label').hidden=quantile||method==='off';
    if(method==='off')el('mode').value='reference';
    el('mode').disabled=method==='off';
    el('why').textContent=preset.why+' '+tips[method];
    el('policy').textContent=policy[el('mode').value]+' 回头幅度大于 0 时须在本分钟触及后退回指定幅度，且仍在边界外。仅当前组合或终端对生效。';
    el('choice').textContent='推荐：'+study.presets[study.suggested].label+' · '+methods[study.presets[study.suggested].rule.method]+(dirty?' ｜ 有未保存修改':'');
    el('save').disabled=!dirty;
  }
  function fill(rule){for(const k of fields)el(k).value=rule[k];explain();}
  function change(){dirty=true;el('result').textContent='';explain();}
  function bind(save,redraw){
    for(const k of fields)el(k).addEventListener(strings.has(k)?'change':'input',change);
    el('preset').addEventListener('change',()=>{
      const p=study.presets[el('preset').value].rule;
      fill({...p,mode:el('mode').value,reserve:el('reserve').value,pullback:el('pullback').value});
    });
    el('restore').onclick=()=>{change();fill(study.presets[study.suggested].rule);};
    el('save').onclick=async()=>{
      const rule={};
      for(const k of fields){
        if(!strings.has(k)&&(!el(k).value.trim()||!el(k).reportValidity())){el('result').textContent='请核对指标参数';return;}
        rule[k]=strings.has(k)?el(k).value:Number(el(k).value);
      }
      if((rule.mode==='filter'||study.rule.mode==='filter')&&!window.confirm('将本组合的指标使用方式设为「'+policies[rule.mode]+'」。'+policy[rule.mode]+' 确认保存？'))return;
      const id=study.id;
      el('save').disabled=true;
      try{await save({id,rule});if(study?.id===id){dirty=false;fill(study.rule);el('result').textContent='当前组合已保存';}}
      catch(e){if(study?.id===id){el('result').textContent=e.message;el('save').disabled=false;}}
    };
    el('lines').onchange=el('center').onchange=redraw;
  }
  let preview=null;
  function reference(history){
    const note=el('reference'),ref=history?.study_reference;
    preview=null;
    const active=study?.warming&&!study.ready&&study.rule.method!=='off'&&history?.state==='ready'&&
      history.reference_only===true&&ref?.id===study.id&&JSON.stringify(ref.rule)===JSON.stringify(study.rule)&&
      Math.floor(study.minute/ref.step)*ref.step*60000===ref.as_of;
    note.hidden=!active;
    if(!active){note.textContent='';return;}
    const prefix='紫线参考 · '+ref.count+' 根 '+ref.step+' 分钟收盘价';
    if(ref.reason){note.textContent=prefix+' · '+ref.reason;return;}
    preview=ref;
    const time=ms=>new Date(ms).toLocaleString('zh-CN',{month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false});
    note.textContent=prefix+'（'+time(ref.start)+' 至 '+time(ref.end)+'）'+(ref.fallback?' · '+ref.fallback:'')+
      ' · 参考上界 '+fmt(ref.high)+' ｜ 中心 '+fmt(ref.center)+' ｜ 下界 '+fmt(ref.low)+
      '。仅供观察，不触发信号；本机双边采样充足后自动切换。';
  }
  function load(data,history){
    const root=document.getElementById('spread-study');root.hidden=!data;
    if(!data?.rule){study=null;reference(null);}
    if(!data){revision='';return;}
    el('config').hidden=!data.rule;
    if(!data.rule){el('basis').hidden=true;el('summary').textContent=data.reason;el('rows').textContent='';el('alert').hidden=el('history').hidden=true;study=null;revision='';return;}
    const next=data.id+JSON.stringify(data.rule);
    study=data;reference(history);
    if(next!==revision){
      revision=next;dirty=false;lastAlert='';reviewStamp='';previousRows='';el('alert').hidden=true;
      el('result').textContent='';el('preset').replaceChildren();
      for(const [key,p] of Object.entries(data.presets))el('preset').add(new Option(p.label+(key===data.suggested?' · 推荐':''),key));
      fill(data.rule);
    }
    const r=data.rule;
    el('summary').textContent=[data.presets[r.preset].label,methods[r.method],r.minutes+' 分钟',policies[r.mode],
      data.ready?data.count+' 个有效分钟':data.reason].join(' · ');
    el('history').hidden=!data.ready;
    if(!data.ready){reviewStamp='';el('chart').textContent='';el('review').textContent='';}
  }
  function series(showEntry,showExit,start,end){
    if(study?.minute!==Math.floor(end/60000))return [];
    if(preview){
      const entries=[['high','上界',el('lines').checked],['low','下界',el('lines').checked],['center','中心',el('center').checked]];
      return entries.filter(([, ,visible])=>visible).map(([field,label])=>({
        id:'study-ref-'+field,name:'紫线参考'+label,type:'line',showSymbol:false,silent:true,tooltip:{show:false},
        data:[[Math.max(start,preview.start),preview[field]],[preview.end,preview[field]]],
        lineStyle:{color:'#8656ae',width:1.5,type:field==='center'?'dotted':'dashed'},itemStyle:{color:'#8656ae'},z:3
      }));
    }
    if(!study.ready||!study.lines?.length)return [];
    const result=[];
    for(const [index,name,color,visible] of [[1,'卖出高边界','#b66a24',showEntry],[2,'买入低边界','#834eab',showExit],
        [3,'卖出线中心','#246b92',showEntry],[4,'买入线中心','#247b68',showExit]]){
      if(!visible||!el(index<=2?'lines':'center').checked)continue;
      const data=[];let prev;
      for(const row of study.lines){
        if(row[0]<start-60000||row[0]>end)continue;
        if(prev&&row[0]-prev>60000)data.push([prev+60000,null]);
        data.push([row[0],row[index]]);prev=row[0];
      }
      if(prev===study.minute*60000)data.push([end,data.at(-1)[1]]);
      if(data.length)result.push({id:'study-'+index,name,data,type:'line',step:'end',showSymbol:false,connectNulls:false,
        lineStyle:{color,width:index<=2?1.7:1.2,type:index<=2?'dashed':'dotted'},itemStyle:{color},z:3});
    }
    return result;
  }
  function spark(lines,mult){
    const scale=Math.max(3,mult+.5),end=lines.at(-1)?.[0];
    const y=z=>50-Math.max(-scale,Math.min(scale,z))*45/scale;
    function path(i,color){let prev,d='';
      for(const row of lines){if(!Number.isFinite(row[i]))continue;
        d+=(row[0]-prev===60000?'L':'M')+((row[0]-end)/36000+600).toFixed(2)+' '+y(row[i]).toFixed(2);prev=row[0];}
      return '<path d="'+d+'" fill="none" stroke="'+color+'" stroke-width="1.6" vector-effect="non-scaling-stroke"/>';
    }
    return '距各自中心的标准差倍数 · 蓝：卖出线 / 绿：买入线 · 最近 6 小时（纵轴 ±'+scale+'，超出截顶）'+
      '<svg viewBox="0 0 600 100" preserveAspectRatio="none" role="img" aria-label="双边标准差偏离走势">'+
      [-mult,0,mult].map(v=>'<path stroke="#bbcbd6" stroke-dasharray="4 3" d="M0 '+y(v)+'h600"/>').join('')+
      path(5,'#246b92')+path(6,'#247b68')+'</svg>';
  }
  function opportunity(snapshot,d,preview){
    const econ=snapshot.entry_economics,scale=econ?.usd_per_spread;
    const costs=econ?.rows?.find(x=>x.direction===d),row=preview?.rows?.find(x=>x.direction===d);
    const lighter=snapshot.pair?.exchange==='lighter'&&snapshot.pair.type!=='mt5_mt5';
    const price=lighter?row?.estimated_spread:row?.quote_spread;
    const target=study[d==='forward'?'reverse':'forward'].center;
    const valid=scale>0&&econ?.quote_fresh&&econ?.balanced&&Number.isFinite(costs?.total_fees)&&Number.isFinite(costs?.buffer_usd);
    const fee=valid?costs.total_fees+costs.buffer_usd+study.rule.reserve:null;
    const net=valid&&Number.isFinite(price)&&(!lighter||row.state==='ready')?
      (d==='forward'?price-target:target-price)*scale-fee:null;
    return {price,target,net,fee,scale,lighter,blocked:lighter&&row?.state==='blocked'};
  }
  function review(snapshot,labels,escape){
    if(!study?.ready||!el('history').open)return;
    const stamp=revision+study.minute+JSON.stringify(snapshot.entry_economics?.rows?.map(x=>[x.direction,x.total_fees,x.buffer_usd]));
    if(reviewStamp===stamp)return;
    reviewStamp=stamp;
    el('chart').innerHTML=spark(study.lines,['quantile','touch'].includes(study.rule.method)?2:study.rule.z);
    el('review').innerHTML=(study.rule.pullback?'回头条件按连续分钟近似，不能还原分钟内的触及和回头。<br>':'')+['forward','reverse'].map(d=>{
      const a=study[d].review,{fee,scale}=opportunity(snapshot,d);
      let detail='独立触及 '+a.touches+' · 信号 '+a.signals+' · 可评估 '+a.complete+' · 缺口 '+a.gaps+' · 未到期 '+a.pending;
      if(a.complete){
        detail+=' · 回归 '+a.hits+'/'+a.complete+' · 中位持仓 '+fmt(a.median_minutes)+' 分钟 · 最差浮动 '+fmt(a.worst)+' 价差';
        if(Number.isFinite(fee))detail+=' · 费用后为正 '+a.returns.filter(x=>x*scale>fee).length+'/'+a.complete+' · 每组均值 '+cash(a.mean*scale-fee);
      }
      return '<b>'+escape(d==='forward'?labels.sell:labels.buy)+'</b> '+detail;
    }).join('<br>');
  }
  function render(snapshot,q,preview,labels,escape){
    if(!study)return;
    const ready=study.ready&&study.minute===Math.floor(Date.now()/60000)&&q?.key===snapshot.quote?.key;
    el('basis').hidden=!ready;
    if(!ready){previousRows='';el('rows').textContent=study.ready?'等待新鲜报价或下一分钟指标…':'';el('alert').hidden=true;return;}
    const notices=[];
    const html=['forward','reverse'].map(d=>{
      const forward=d==='forward',name=forward?labels.sell:labels.buy,m=study[d],value=forward?q.entry:q.exit;
      const gap=(forward?1:-1)*(m.bound-value),hit=gap<=0;
      const allowed=['auto',d].includes(snapshot.strategy_runtime?.direction_mode||'forward');
      const match=hit&&(!study.rule.pullback||m.matched);
      if(match&&allowed)notices.push(name+' 已到指标条件');
      const o=opportunity(snapshot,d,preview);
      const space=!allowed?'该方向未启用':o.blocked?'盘口检查未通过':Number.isFinite(o.net)?
        (o.lighter?'吃单均价差 ':'一档价差 ')+fmt(o.price)+' → 反侧中心 '+fmt(o.target)+' · 预计净空间 '+cash(o.net):'等待盘口、配比或费用核验';
      const state=hit?(match?'已触及':'等待回头'):'还差 '+fmt(gap);
      const drift=Math.abs(m.slope_hour)*study.rule.minutes/60;
      const trend=drift<m.sigma?'震荡参考':m.slope_hour>0?'趋势向上':'趋势向下';
      return '<div class="study-row" data-hit="'+(match&&allowed)+'"><b>'+escape(name)+' · '+(forward?'↓':'↑')+' '+state+'</b>'+
        '当前 '+fmt(value)+(forward?' ｜ 高边界 ≥ ':' ｜ 低边界 ≤ ')+fmt(m.bound)+(m.percentile?' · P'+m.percentile:'')+
        ' · 偏离 '+fmt((value-m.center)/m.sigma)+'σ'+(m.touches!=null?' · '+m.touches+' 次触及':'')+
        '<small>'+space+' · '+trend+'</small></div>';
    }).join('');
    if(previousRows!==html){el('rows').innerHTML=html;previousRows=html;}
    const notice=study.rule.mode==='alert'?notices.join('；'):'';
    if(notice!==lastAlert){el('alert').textContent=notice+' · 仅提醒，不代表可成交';lastAlert=notice;}
    el('alert').hidden=!notice;
    review(snapshot,labels,escape);
  }
  return {bind,load,render,series,reference};
})();
