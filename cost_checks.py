"""Closed Lighter positions: exact trade evidence and safe progress for the UI/export."""
from opening_costs import number

STAGES = ('binance_fees', 'mt5_fees', 'binance_funding')
CODES = {'verified','FEE_FIELDS_MISSING','FEE_UNITS_UNVERIFIED','NO_FILLS','INCOMPLETE_FILLS',
         'ORDER_MISMATCH','PRICE_MISMATCH','MISSING_TICKET','RATE_LIMIT','TIMEOUT','HISTORY_ERROR',
         'INVALID_DATA','MT5_HISTORY_PENDING','FUNDING_PENDING','SDK_SCHEMA','HISTORY_HTTP_ERROR'}


class Pending(ValueError):
    pass


def failure(exc, default='HISTORY_ERROR'):
    if isinstance(exc, Pending) and str(exc) in CODES: return str(exc)
    code=getattr(exc,'code',None)
    if code in ('LIGHTER_RATE_LIMIT','RATE_LIMIT'): return 'RATE_LIMIT'
    if isinstance(exc, TimeoutError) or code=='TIMEOUT': return 'TIMEOUT'
    if code in ('SDK_SCHEMA','HISTORY_HTTP_ERROR'): return code
    if isinstance(exc,(TypeError,KeyError,ArithmeticError)): return 'INVALID_DATA'
    return default


def checked_fee(order, rows, commissions):
    saved=order['result']
    if not rows: raise Pending('NO_FILLS')
    sell=(order.get('position_side','SHORT')=='SHORT') == (order['action']=='open')
    seen=set(); qty=notional=0.
    for row in rows:
        key=str(row.get('id') or '')
        if (not key or key in seen or str(row.get('orderId'))!=str(saved['ticket'])
                or row.get('symbol')!=order['symbol'] or row.get('side')!=('SELL' if sell else 'BUY')
                or row.get('positionSide')!='BOTH' or row.get('commissionAsset')!='USDC'):
            raise Pending('ORDER_MISMATCH')
        seen.add(key)
        size=number(row['qty']); price=number(row['price'])
        if size<=0 or price<=0: raise Pending('INVALID_DATA')
        qty+=size;notional+=size*price
    if abs(qty-number(saved['qty']))>1e-7: raise Pending('INCOMPLETE_FILLS')
    if abs(number(notional/qty)-number(saved['price']))>1e-7: raise Pending('PRICE_MISMATCH')
    if order.get('source')=='external':
        ids=order.get('external_deal_ids') or []
        if len(ids)!=len(seen) or set(map(str,ids))!=seen: raise Pending('ORDER_MISMATCH')
    for row in rows:
        if row.get('commission') is None:
            raise Pending('FEE_UNITS_UNVERIFIED' if row.get('commission_status')=='unverified' else 'FEE_FIELDS_MISSING')
        number(row['commission'])
    return number(commissions(rows))


def safe_checks(checks):
    if not isinstance(checks,dict): return {}
    result={k:checks[k] for k in STAGES if isinstance(checks.get(k),str) and checks[k] in CODES}
    for k in ('attempts','retry_ms','verified_orders','total_orders','fallback_orders'):
        if type(checks.get(k)) is int and checks[k]>=0: result[k]=checks[k]
    return result
