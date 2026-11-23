"""Shared deterministic indicator formulas. No network, orders or confidence.

RSI here is explicitly the simple-window variant, not Wilder's recursive RSI.
Returns/volatility are fractions per 15-minute interval, never percentages or
annualized values. Caller-specific availability checks stay outside the math.
"""
from dataclasses import dataclass,fields,replace
import math
import statistics
from .data import Bar,Calendar,DataQualityError,finite_number,utc_time,validate_series


SAME_DAY_FORMULA = 'simple-window-v1'
PRIOR_SESSION_FORMULA = 'regular-session-window-v1'


@dataclass(frozen=True)
class IndicatorSpec:
    fast: int=5
    slow: int=20
    rsi: int=14
    momentum: int=4
    volatility: int=20
    volume: int=20

    def __post_init__(self):
        if any(type(getattr(self,f.name)) is not int or not 1<=getattr(self,f.name)<=500 for f in fields(IndicatorSpec)):
            raise DataQualityError('invalid indicator window')
        if self.fast>=self.slow or self.rsi<2 or self.volatility<2:
            raise DataQualityError('invalid indicator relationship')

    @property
    def required_bars(self):
        return max(self.slow,self.rsi+1,self.momentum+1,self.volatility+1,self.volume+1)


@dataclass(frozen=True)
class Indicators:
    last_price_usd: float
    sma_fast_usd: float
    sma_slow_usd: float
    rsi_sma: float
    momentum_fraction: float
    volatility_15m_fraction: float
    volume_ratio: float
    interval_seconds: int=900
    volatility_annualized: bool=False
    formula_version: str=SAME_DAY_FORMULA


def _mean(values):
    return math.fsum(value/len(values) for value in values)


def indicators(closes,volumes,*,spec):
    if not isinstance(spec,IndicatorSpec) or not isinstance(closes,(list,tuple)) or not isinstance(volumes,(list,tuple)):
        raise DataQualityError('explicit indicator inputs required')
    if not spec.required_bars<=len(closes)<=10000 or len(closes)!=len(volumes):
        raise DataQualityError('insufficient or mismatched indicator input')
    closes=[finite_number(value,positive=True) for value in closes]
    volumes=[finite_number(value) for value in volumes]
    try:
        fast,slow=_mean(closes[-spec.fast:]),_mean(closes[-spec.slow:])
        changes=[b-a for a,b in zip(closes[-spec.rsi-1:-1],closes[-spec.rsi:])]
        gain=_mean([max(change,0) for change in changes])
        loss=_mean([max(-change,0) for change in changes])
        scale=max(gain,loss)
        rsi=50.0 if scale==0 else 100*(gain/scale)/(gain/scale+loss/scale)
        momentum=closes[-1]/closes[-spec.momentum-1]-1
        returns=[b/a-1 for a,b in zip(closes[-spec.volatility-1:-1],closes[-spec.volatility:])]
        if not all(math.isfinite(r) for r in returns): raise ValueError('return overflow')
        volatility=statistics.pstdev(returns)
        volume_base=_mean(volumes[-spec.volume-1:-1])
        if volume_base<=0: raise ValueError('zero prior-volume baseline')
        ratio=volumes[-1]/volume_base
        values=(closes[-1],fast,slow,rsi,momentum,volatility,ratio)
        if not all(math.isfinite(value) for value in values): raise ValueError('feature overflow')
        return Indicators(*values)
    except (ValueError,OverflowError,ZeroDivisionError):
        raise DataQualityError('indicators unavailable for numeric input') from None


def live_indicators(bars,*,calendar,as_of,spec,prior_sessions=False):
    """Use only closed regular-session bars available at the decision time."""
    if type(prior_sessions) is not bool:
        raise DataQualityError('explicit session history mode required')
    if not prior_sessions:
        validate_series(bars,calendar=calendar,as_of=as_of)
        return indicators([bar.close for bar in bars],[bar.volume for bar in bars],spec=spec)

    if (not isinstance(calendar,Calendar) or not isinstance(bars,(list,tuple))
            or not bars or not isinstance(bars[0],Bar)):
        raise DataQualityError('regular-session history and calendar required')
    now = utc_time(as_of)
    current = calendar.at(now)
    sessions = sorted(calendar.sessions.values(),key=lambda session: session.opens)
    previous_closes = {later.opens:earlier.closes for earlier,later in zip(sessions,sessions[1:])}
    symbol,feed = bars[0].symbol,bars[0].feed
    previous = None
    for bar in bars:
        if not isinstance(bar,Bar) or (bar.symbol,bar.feed)!=(symbol,feed):
            raise DataQualityError('mixed market-data contract')
        session = calendar.at(bar.starts)
        bar.validate(as_of=now,session=session)
        if previous is not None and previous.ends!=bar.starts and previous.ends!=previous_closes.get(bar.starts):
            raise DataQualityError('duplicate, unordered or missing bar')
        previous = bar
    if current is None or session!=current or not 0<=(now-bars[-1].ends).total_seconds()<=1020:
        raise DataQualityError('fresh current-session bar required')

    # Express past closes on the current price scale. At a session boundary,
    # the first 15-minute return starts at the observed opening price.
    adjusted = [bars[-1].close]
    scale = 1.0
    for earlier,later in zip(reversed(bars[:-1]),reversed(bars[1:])):
        if earlier.ends!=later.starts:
            scale *= later.open / earlier.close
        adjusted.append(earlier.close*scale)
    adjusted.reverse()
    # Close times shares approximates turnover in USD across share splits.
    turnover = [bar.close*bar.volume for bar in bars]
    return replace(indicators(adjusted,turnover,spec=spec),formula_version=PRIOR_SESSION_FORMULA)
