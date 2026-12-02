"""Choose a legal reduce-only MT5 quantity from cached contract rules."""
from decimal import Decimal, ROUND_FLOOR, ROUND_CEILING


def legal_reduction(requested, remaining, minimum, step):
    want, owned, low, unit = map(lambda x: Decimal(str(x)), (requested, remaining, minimum, step))
    if not all(x.is_finite() and x>0 for x in (want,owned,low,unit)) or want>owned+Decimal('0.00000001'):
        raise ValueError('MT5 平仓数量规则无效，须重新核对合约规格')
    snapped=(owned/unit).to_integral_value()*unit
    if abs(snapped-owned)<=Decimal('0.00000001'):owned=snapped
    # Prefer removing only the excess. If it is smaller than one legal lot,
    # reduce the smallest legal amount instead; never increase a position.
    floor=(want/unit).to_integral_value(rounding=ROUND_FLOOR)*unit
    if floor<owned and owned-floor<low:
        floor=((owned-low)/unit).to_integral_value(rounding=ROUND_FLOOR)*unit
    ceil=(max(want,low)/unit).to_integral_value(rounding=ROUND_CEILING)*unit
    for qty in (floor,ceil,owned):
        left=owned-qty
        if qty>=low and qty<=owned and qty%unit==0 and (left==0 or (left>=low and left%unit==0)):
            return float(qty)
    raise ValueError('MT5 剩余持仓不符合最小手数或步长，须重新对账')
