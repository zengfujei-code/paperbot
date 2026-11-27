"""Read the verified paper portfolio for bounded analysis scheduling."""

import math
from pathlib import Path

from .alpaca import decode_json
from .risk import _symbol


MAX_SNAPSHOT_AGE_SECONDS=1020
MAX_POSITIONS=20


def held_symbols(path,now):
    """Return current paper holdings without treating stale or partial data as flat."""
    if path is None:return ()
    from .replay_bridge import regular_bytes
    value=decode_json(regular_bytes(Path(path).absolute(),131072))
    timestamp=value.get('generated_at');holdings=value.get('holdings');count=value.get('positions_count')
    if (type(value) is not dict or value.get('schema')!=1 or value.get('mode')!='paper'
            or value.get('phase')!='experimental_pilot' or value.get('live_authorized') is not False
            or value.get('formal_strategy_accepted') is not False
            or value.get('accounting_ok') is not True
            or type(timestamp) not in (int,float) or not math.isfinite(timestamp)
            or not 0<=now.timestamp()-timestamp<=MAX_SNAPSHOT_AGE_SECONDS
            or type(count) is not int or not 0<=count<=MAX_POSITIONS
            or type(holdings) is not list or len(holdings)!=count):
        raise ValueError('verified_paper_positions_required')
    symbols=[]
    for holding in holdings:
        if type(holding) is not dict:raise ValueError('verified_paper_positions_required')
        symbol=holding.get('symbol');quantity=holding.get('quantity')
        _symbol(symbol)
        if type(quantity) is not int or quantity<=0:raise ValueError('verified_paper_positions_required')
        symbols.append(symbol)
    if len(set(symbols))!=len(symbols):raise ValueError('verified_paper_positions_required')
    return tuple(symbols)
