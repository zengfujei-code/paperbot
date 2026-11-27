"""Read the running Paperbot paper pilot's pinned authorization and audit receipts."""

from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import re
import shlex
from pathlib import Path
import sqlite3
import subprocess
import sys
from zoneinfo import ZoneInfo


UNIT = 'paperbot-us-pilot.service'


def unit_property(name):
    return subprocess.check_output(['systemctl', 'show', '--value', '-p', name, UNIT], text=True, timeout=5).strip()


def pinned_authorization():
    """Read the same live config and paper-only authorization used by the pilot."""
    pid = int(unit_property('MainPID'))
    release = Path(unit_property('WorkingDirectory')).resolve()
    assert release.is_relative_to(Path('/opt/ai-papertrade/us-pilot/releases'))
    declared, = re.findall(r'argv\[\]=(.*?) ; ignore_errors=', unit_property('ExecStart'))
    argv = shlex.split(declared)
    assert 'paperbot_us.pilot_runner' in argv
    config_path = argv[argv.index('--config')+1]
    config_sha256 = argv[argv.index('--config-sha256')+1]
    if pid:
        running = Path(f'/proc/{pid}/cmdline').read_bytes().decode().rstrip('\0').split('\0')
        assert 'paperbot_us.pilot_runner' in running
        assert running[running.index('--config')+1] == config_path
        assert running[running.index('--config-sha256')+1] == config_sha256
    sys.path.insert(0, str(release))
    from paperbot_us.data import utc_time
    from paperbot_us.execution_policy import PolicyFile
    from paperbot_us.pilot import PilotAuthorization
    from paperbot_us.pilot_runner import configuration
    from paperbot_us.risk import RiskLimits

    now = datetime.now(timezone.utc)
    config = configuration(config_path,config_sha256)
    policy = PolicyFile(config['policy'], config['policy_sha256']).read()
    approval = PilotAuthorization(config['authorization'], config['authorization_sha256']).verify(
        policy=policy, limits=RiskLimits(), now=now, allow_expired=True)
    start, end = (utc_time(approval[key]) for key in ('approved_at', 'expires_at'))
    return dict(pid=pid,release=release,config_path=config_path,config_sha256=config_sha256,
                config=config,policy=policy,approval=approval,start=start,end=end,now=now)


def audit():
    pinned = pinned_authorization()
    pid, release, now = pinned['pid'], pinned['release'], pinned['now']
    config, approval, start, end = pinned['config'], pinned['approval'], pinned['start'], pinned['end']
    sys.path.insert(0, str(release))
    from paperbot_us.accountbook import AccountBook
    from paperbot_us.data import utc_time
    from paperbot_us.orders import OrderLedger
    from paperbot_us.risk_baselines import RiskBaselineStore, _parse_calendar, _checkpoint_matches

    state = Path(config['state']).resolve()
    assert state == Path('/var/lib/paperbot-us-pilot')
    cutoff = min(now, end)
    risk_store = RiskBaselineStore(state/'baselines.sqlite')
    risk = risk_store.replay()
    orders = OrderLedger(state/'orders.sqlite').verify()

    zone = ZoneInfo('America/New_York')
    first_day, last_day = (stamp.astimezone(zone).date() for stamp in (start,cutoff))
    opinions = defaultdict(set)
    checkpoints = {}
    checkpoint_sources = {}
    with closing(sqlite3.connect(risk_store.path.as_uri()+'?mode=ro', uri=True, timeout=5)) as database:
        database.execute('BEGIN')
        matching = database.execute('SELECT seq FROM observations WHERE digest=? LIMIT 2', (risk.audit_sha256,)).fetchall()
        assert len(matching)==1
        for (payload,) in database.execute('SELECT payload FROM observations WHERE seq<=? ORDER BY seq',matching[0]):
            row = json.loads(payload)
            if not start.timestamp() <= row['generated_at'] <= cutoff.timestamp() or row['kind'] != 'risk_observation':
                continue
            inputs = row['inputs']
            calendar = _parse_calendar(inputs['calendar'])
            day = max(first_day, calendar.start)
            while day <= min(last_day,calendar.end):
                opinions[day].add(calendar.sessions.get(day))
                day += timedelta(days=1)
            cp = row['state']['checkpoint']
            if cp is not None:
                checkpoints[cp['day']] = cp
                src = inputs['source']
                if src['account_at']==cp['observed_at']:
                    checkpoint_sources.setdefault((cp['day'],cp['observed_at']), (src['sequence'],src['digest']))

    book = AccountBook(state/'book.sqlite')
    observed_days = []
    missing_close_days = []
    calendar_disputed = []
    with book._db(False) as database:
        validated = book._validate(database)
        assert validated[0].cash_usd == approval['capital_usd']
        for day, possibilities in sorted(opinions.items()):
            if len(possibilities) != 1:
                calendar_disputed.append(day.isoformat())
                continue
            session = next(iter(possibilities))
            if session is None or session.opens < start or session.closes > cutoff:
                continue
            day_key = day.isoformat()
            cp = checkpoints.get(day_key)
            if cp is None or cp['disputed'] or not _checkpoint_matches(cp, session):
                missing_close_days.append(day_key)
                continue
            seq, digest = checkpoint_sources[day_key,cp['observed_at']]
            snapshot = book._snapshot(database,seq,validated)
            assert snapshot.receipt.digest == digest and snapshot.receipt.result.reconciled
            assert snapshot.account.received_at == utc_time(cp['observed_at'])
            assert snapshot.account.equity_usd == snapshot.receipt.result.equity_usd == Decimal(cp['equity_usd'])
            assert start <= snapshot.receipt.as_of <= cutoff
            observed_days.append(dict(day=day_key, observed_at=cp['observed_at'], book_sequence=seq,
                                      seconds_before_close=(session.closes-snapshot.account.received_at).total_seconds()))
        last = next((seq for seq,raw in database.execute('SELECT sequence,payload FROM snapshots ORDER BY sequence DESC')
                     if start <= utc_time(json.loads(raw)['inputs']['now']) <= cutoff), None)
        assert last is not None
        latest = book._snapshot(database,last,validated)
        result = latest.receipt.result
        fills = [event for event,_ in validated[1][:latest.activity_count] if event.kind == 'FILL'
                 and start <= event.occurred_at <= cutoff]

    assert int(unit_property('MainPID'))==pid
    day_count=(last_day-first_day).days+1
    calendar_unknown=[day.isoformat() for day in (first_day+timedelta(days=i) for i in range(day_count)) if day not in opinions]
    return dict(mode=approval['mode'], capital_usd=approval['capital_usd'],
                observed_at=now.isoformat(), approved_at=start.isoformat(), expires_at=end.isoformat(),
                authorized_days=(end-start).total_seconds()/86400, elapsed_days=(cutoff-start).total_seconds()/86400,
                authorization_elapsed=now>=end, formal_strategy_accepted=approval['formal_strategy_accepted'],
                live_authorized=approval['live_authorized'], order_ledger_integrity_at_observation=orders,
                fill_events_by_side=dict(Counter(fill.side for fill in fills)),
                orders_with_fills=len({fill.broker_order_id for fill in fills}),
                completed_verified_calendar_sessions=len(observed_days)+len(missing_close_days),
                near_close_observations=observed_days, missing_close_days=missing_close_days,
                disputed_calendar_days=calendar_disputed, unknown_calendar_days=calendar_unknown,
                latest_account=dict(book_sequence=last,observed_at=latest.receipt.as_of.isoformat(),
                                    reconciled=result.reconciled,open_positions=len(latest.account.positions),
                                    profit_usd=str(result.profit_usd) if result.reconciled else None),
                latest_operational_risk_at_observation=dict(book_sequence=risk.book_sequence,session_day=risk.session_day,
                                 reference_kind=risk.reference_kind,entries_ready=risk.entries_ready,findings=list(risk.findings)))


if __name__ == '__main__':
    try:
        print(json.dumps(audit(), sort_keys=True))
    except Exception as exc:
        print(json.dumps({'audit_unavailable': True, 'error_type': type(exc).__name__}))
        raise SystemExit(1)
