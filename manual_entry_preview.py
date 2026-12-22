"""Cached manual-entry estimates; no platform reads, writes or order decisions."""
from commission_reference import fee_rate
from entry_economics import finite
from liquidity_guard import assess, safe_evidence
from pair_instruments import native_pair, pair_info
from trading_config import pair_key
from trading_engine import Engine, valid_quote


def preview(config, plan, quote, book, now, *, available=False, references=None, orders=(), groups=()):
    if not config or not plan:return None
    s=config['strategy'];q=quote or {};native=native_pair(config)
    valid=bool(available and valid_quote(q,config,now=now))
    if plan.get('conversion'):
        from native_points import stale
        valid=valid and not stale(q.get('conversion'),now)
    parallel=Engine._parallel_entry(config)
    completion=s.get('entry_completion_enabled') is True and not parallel
    recovery=s.get('entry_recovery_ms',0) if completion else 0
    total=s['max_unhedged_ms']+recovery
    out=dict(checked_ms=now,quote_time_ms=q.get('time_ms'),key=pair_key(config),quote_valid=valid,
             max_slippage_usd=s['max_slippage_usd'],max_unhedged_ms=s['max_unhedged_ms'],
             dispatch='parallel' if parallel else 'serial',entry_completion_enabled=completion,
             entry_recovery_ms=recovery,entry_completion_slippage_usd=s.get('entry_completion_slippage_usd',s['max_slippage_usd']),
             entry_total_window_ms=total,rows=[])
    owned={g['id'] for g in groups if not native and g.get('key')==out['key'] and
           g.get('mode',config['execution']['mode'])==config['execution']['mode'] and
           0<=now-g.get('opened_ms',0)<=86400000}
    for order in reversed(orders):
        result=order.get('result',{})
        if order.get('group') not in owned or order.get('leg')!='binance' or order.get('action')!='open':continue
        start=order.get('dispatch_ms');end=result.get('reconcile_time_ms',result.get('fill_time_ms',result.get('response_received_ms')))
        if result.get('status')=='done' and result.get('qty',0)>0 and finite(start) and finite(end) and end>=start:
            out.update(last_confirmation_ms=end-start,window_risk=end-start>=total)
            break
    books=[q.get(k,{}) for k in ('binance','mt5')]
    if valid:
        timestamps=[b.get('observed_ms',b.get('time_ms')) for b in books]
        if book and finite(book.get('received_ms')):timestamps.append(book['received_ms'])
        out['valid_until_ms']=min(timestamps)+s['max_quote_age_ms']
    prices=all(finite(b.get('bid')) and finite(b.get('ask')) and 0<b['bid']<=b['ask'] for b in books)
    fx=1 if native else q.get('usdt_usd',config['costs']['usdt_usd'])
    if not prices or not finite(fx) or fx<=0:valid=False;out['quote_valid']=False
    for direction in ('forward','reverse'):
        reverse=direction=='reverse';row=dict(direction=direction,state='unavailable')
        if valid:
            a,b=books;ex_price=a['ask' if reverse else 'bid'];mt_price=b['bid' if reverse else 'ask']
            raw=ex_price*fx-plan.get('index_factor',1)*mt_price;row.update(quote_spread=raw,exchange_price=ex_price,mt5_price=mt_price,
                worst_spread=raw+(1 if reverse else -1)*2*s['max_slippage_usd'],state='quote_only')
            if not native and config.get('pair',{}).get('exchange')=='lighter':
                g=dict(pair=pair_info(config),direction=direction,costs=config['costs'],lots=plan['lots'],
                       symbol=config['symbol'],mt5_symbol=config['mt5']['symbol'],commission_reference=references or {})
                depth=assess(book,q,plan['qty'],s,'open',now,costs=config['costs'],contract=plan['contract'],
                    mt5_open_fee=fee_rate(g,'mt5','open'),mt5_close_fee=fee_rate(g,'mt5','close'),direction=direction,manual=True)
                row.update(state='ready' if depth['ready'] else 'blocked',depth=safe_evidence(depth))
                # Compare the same snapshot in both directions. Bid/ask already
                # includes the spread; only add incremental book impact once.
                if (finite(depth.get('exit_vwap')) and finite(depth.get('estimated_round_trip_fees'))
                        and a['bid']==max(p for p,size in book['bids'] if size>0)
                        and a['ask']==min(p for p,size in book['asks'] if size>0)):
                    qty=plan['qty'];units=plan['lots']*plan['contract']
                    top=(a['ask']-a['bid'])*fx*qty+(b['ask']-b['bid'])*units
                    impact=max(0.,(abs(depth['exit_vwap']-depth['vwap'])-(a['ask']-a['bid']))*fx*qty)
                    fees=depth['estimated_round_trip_fees'];rebate=depth['estimated_rebate']
                    row['round_trip']=dict(top=top,impact=impact,fees=fees,rebate=rebate,
                                           loss=top+impact+fees-rebate,qty=qty,lots=plan['lots'])
                if finite(depth.get('executable_spread')):row['estimated_spread']=(-1 if reverse else 1)*depth['executable_spread']
                # The actual IOC limit is tightened to the last consumed level.
                if finite(depth.get('limit')):row['worst_spread']=depth['limit']*fx-mt_price+(1 if reverse else -1)*s['max_slippage_usd']
                row['allowed_qty']=(depth['available']*s.get('liquidity_max_usage_percent',80)/100 if finite(depth.get('available')) else None)
                row['required_qty']=plan['qty']
        out['rows'].append(row)
    return out
