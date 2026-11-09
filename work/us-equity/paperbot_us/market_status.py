"""Publish private regular-session IEX candles for visible Paperbot symbols."""

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from paperbot_us.alpaca import AlpacaDataClient
from paperbot_us.data import utc_time
from paperbot_us.monitor import _publish


MAX_SYMBOLS = 12


def dashboard_symbols(snapshot):
    if snapshot.get('mode') != 'paper':
        return ()
    positions = snapshot['holdings'] if snapshot.get('details_ok') else ()
    analyses = snapshot['analysis']['decisions']
    model = snapshot['model']['decisions']
    symbols = dict.fromkeys(row['symbol'] for rows in (positions, analyses, model) for row in rows)
    return tuple(symbols)[:MAX_SYMBOLS]


def market_snapshot(client, symbols, *, clock):
    now = utc_time(clock())
    if (len(symbols) > MAX_SYMBOLS or len(set(symbols)) != len(symbols)
            or any(not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',symbol) for symbol in symbols)):
        raise ValueError('invalid chart symbol list')
    result = dict(schema=1, mode='paper', source='alpaca_iex', status='ok',
                  interval_seconds=900, generated_at=now.timestamp(), series={})
    if not symbols:
        return result
    day = now.astimezone(ZoneInfo('America/New_York')).date()
    calendar = client.calendar((day-timedelta(days=10)).isoformat(),day.isoformat())
    eligible = sorted((session for session in calendar.sessions.values()
                       if session.opens+timedelta(minutes=15)<=now),key=lambda session:session.opens)[-2:]
    if not eligible:
        return result
    end = min(now,eligible[-1].closes)
    fetched = client.bars(symbols,start=eligible[0].opens,end=end)
    received = utc_time(clock())
    if received < now:
        raise ValueError('chart clock regressed')
    result['generated_at'] = received.timestamp()
    for symbol in symbols:
        sessions = {}
        last = None
        for bar in fetched.get(symbol,()):
            if (bar.symbol!=symbol or bar.feed!='iex' or bar.ends>end
                    or last is not None and bar.starts<=last):
                raise ValueError('invalid chart bar identity')
            last = bar.starts
            session = calendar.at(bar.starts)
            if session not in eligible:
                continue
            bar.validate(as_of=received,session=session)
            sessions.setdefault(session,[]).append(
                [bar.ends.timestamp(),bar.open,bar.high,bar.low,bar.close,bar.volume])
        if sessions:
            session = max(sessions,key=lambda item:item.opens)
            rows = sessions[session]
            if len(rows)>26:
                raise ValueError('chart session exceeded bounds')
            result['series'][symbol] = dict(session_date=session.day.isoformat(),
                session_opens_at=session.opens.timestamp(),session_closes_at=session.closes.timestamp(),bars=rows)
    return result


def publish_market_status(path, client, symbols, *, clock=None):
    clock = clock or (lambda:datetime.now(timezone.utc))
    try:
        report = market_snapshot(client,symbols,clock=clock)
    except Exception:
        report = dict(schema=1,mode='paper',source='alpaca_iex',status='unavailable')
    _publish(Path(path),report)
    return report


def main():
    from dashboard import read_us_snapshot

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--publish',required=True)
    args = parser.parse_args()
    try:
        report = publish_market_status(args.publish,AlpacaDataClient.from_environment(max_pages=2),
                                       dashboard_symbols(read_us_snapshot()))
    except Exception:
        return 1
    return 0 if report['status']=='ok' else 1


if __name__ == '__main__':
    raise SystemExit(main())
