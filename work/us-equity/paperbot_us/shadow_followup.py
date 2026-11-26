"""Follow a prospectively registered shadow cohort on the next complete IEX bar."""

import argparse
from contextlib import closing
from dataclasses import asdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
import re
import sqlite3
from zoneinfo import ZoneInfo

from .alpaca import AlpacaDataClient, ProviderError, decode_json
from .backtest import CostModel, ReferencePolicy, policy_record
from .data import Bar, Calendar, DataQualityError, Session, finite_number, utc_time
from .monitor import MonitorError, ObservationArchive, _hash, _json, _publish
from .quant import Indicators
from .runner import _exclusive, _save_json
from .shadow import AGGRESSIVE_MAX_ANALYSIS_SYMBOLS, AGGRESSIVE_RESEARCH_POLICY, _summary, replay_decision


MARK_INTERVAL = timedelta(minutes=15)
MAX_RECEIPT_DELAY = timedelta(minutes=5)
EXCLUDED_RESEARCH_SYMBOLS = frozenset(('AAPL', 'MSFT', 'SPY'))
CAPITAL_USD = 10000
TRIAL_LIMIT_USD = Decimal('1000')
PARTICIPATION = Decimal('.01')
SCENARIOS = {'2': CostModel(.005, 2), '10': CostModel(.005, 10)}
POLICIES = ('reference', 'aggressive')
METHOD = 'paired_shadow_next_regular_bar'
SETTINGS = dict(capital_usd=CAPITAL_USD,trial_limit_usd=float(TRIAL_LIMIT_USD),
                participation_fraction=float(PARTICIPATION), excluded_symbols=sorted(EXCLUDED_RESEARCH_SYMBOLS),
                cost_scenarios={name:asdict(cost) for name,cost in SCENARIOS.items()},
                max_receipt_delay_seconds=int(MAX_RECEIPT_DELAY.total_seconds()))


def _read(path, limit=65536):
    path = Path(path)
    if path.is_symlink():
        raise ValueError('research_link_refused')
    with path.open('rb') as stream:
        raw = stream.read(limit+1)
    if len(raw)>limit:
        raise ValueError('research_record_too_large')
    return decode_json(raw)


def read_sealed(path):
    value = _read(path)
    if (not isinstance(value, dict) or set(value)!={'content','sha256'}
            or value['sha256']!=_hash(_json(value['content']))):
        raise ValueError('shadow_followup_integrity_mismatch')
    return value


def _seal(path, content):
    value = dict(content=content, sha256=_hash(_json(content)))
    _save_json(path, value)
    return value


def _at(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc)


def _records(source, projection):
    expected = {row['identity']:row for row in projection['decisions']}
    count = len(expected)
    if count!=len(projection['decisions']) or not 1<=count<=AGGRESSIVE_MAX_ANALYSIS_SYMBOLS:
        raise ValueError('invalid_shadow_cohort')
    archive = ObservationArchive(source)
    if archive.path.is_symlink():
        raise ValueError('shadow_source_link_refused')
    found = {}
    with closing(sqlite3.connect(archive.path.as_uri()+'?mode=ro', uri=True, timeout=5)) as db:
        db.execute('BEGIN')
        archive._verify_chain(db)
        for payload, seal in db.execute('SELECT payload,digest FROM observations ORDER BY seq DESC LIMIT 1024'):
            record = decode_json(payload)
            key = record.get('identity')
            if key in expected:
                if key in found or record.get('kind')!='decision' or _summary(record)!=expected[key]:
                    raise ValueError('shadow_source_record_mismatch')
                found[key] = (record, seal)
    if set(found)!=set(expected) or projection['audit_sha256'] not in {seal for _,seal in found.values()}:
        raise ValueError('shadow_source_not_bound')
    return [found[row['identity']] for row in projection['decisions']]


def _calendar(value):
    sessions = [Session(date.fromisoformat(s['day']),s['opens'],s['closes']) for s in value['sessions']]
    return Calendar(sessions,start=value['start'],end=value['end'])


def _plan(source, analysis, now):
    view = _read(analysis)
    if (view['mode']!='paper' or view['phase']!='shadow' or view['execution_enabled'] is not False):
        raise ValueError('paper_shadow_source_required')
    if (view['status']!='analyzing' or not view['decisions']
            or not 0<=now.timestamp()-view['generated_at']<=120):
        return None
    items = _records(source, view)
    trials = []
    session = None
    for record, seal in items:
        if record['reason']!='rules_evaluated' or record['symbol'] in EXCLUDED_RESEARCH_SYMBOLS:
            continue
        if not 0<=now.timestamp()-record['generated_at']<=1020:
            continue
        current = _calendar(record['calendar']).at(now)
        if current is None:
            continue
        if session is not None and session!=current:
            raise ValueError('shadow_session_mismatch')
        session = current
        replayed = replay_decision(record)
        if record['policy']!=policy_record(AGGRESSIVE_RESEARCH_POLICY):
            raise ValueError('designated_challenger_source_required')
        last = Bar(**record['input_bars'][-1])
        if not 0<=(now-last.ends).total_seconds()<=1020:
            continue
        quantity = _quantity(last.close,last.volume)
        trials.append(dict(symbol=record['symbol'], source_identity=record['identity'],source_sha256=seal,
            signal_at=record['generated_at'], signal_anchor_ends_at=last.ends.isoformat(),
            signal_anchor_close_usd=last.close, signal_anchor_volume_shares=last.volume, quantity=quantity,
            reference=ReferencePolicy().action(Indicators(**replayed['features']),False)=='buy',
            aggressive=replayed['entry_candidate']))
    if not trials:
        return None
    if len({t['symbol'] for t in trials})!=len(trials):
        raise ValueError('duplicate_shadow_symbol')
    target = session.opens + (((now-session.opens)//MARK_INTERVAL)+1)*MARK_INTERVAL
    if target-now<timedelta(seconds=20) or target+MARK_INTERVAL>session.closes:
        return None
    return dict(schema=1, method=METHOD, settings=SETTINGS, source_audit_sha256=view['audit_sha256'],
                planned_at=now.timestamp(), target_at=target.timestamp(), session_day=session.day.isoformat(),
                opens=session.opens.isoformat(), closes=session.closes.isoformat(), trials=trials)


def _session(plan):
    return Session(date.fromisoformat(plan['session_day']),plan['opens'],plan['closes'])


def _entry_per_share(price):
    value = Decimal(str(price))
    commission, slippage = SCENARIOS['10'].components(value,1)
    return value+commission+slippage


def _quantity(anchor, volume):
    anchor = finite_number(anchor, positive=True)
    volume = finite_number(volume)
    return min(int(TRIAL_LIMIT_USD/_entry_per_share(anchor)), int(Decimal(str(volume))*PARTICIPATION))


def _check_plan(plan, path):
    session, target = _session(plan), _at(plan['target_at'])
    symbols = [t['symbol'] for t in plan['trials']]
    if (plan['schema']!=1 or plan['method']!=METHOD or plan['settings']!=SETTINGS
            or not session.opens<=_at(plan['planned_at'])<target or target+MARK_INTERVAL>session.closes
            or (target-session.opens)%MARK_INTERVAL or path.parent.name!=plan['session_day']
            or path.name!=str(int(plan['target_at']))+'.plan.json'
            or not 1<=len(symbols)==len(set(symbols))<=AGGRESSIVE_MAX_ANALYSIS_SYMBOLS
            or EXCLUDED_RESEARCH_SYMBOLS.intersection(symbols)):
        raise ValueError('invalid_shadow_followup_plan')
    for trial in plan['trials']:
        if (not isinstance(trial['symbol'],str) or not re.fullmatch(r'[A-Z][A-Z0-9.\-/]{0,19}',trial['symbol'])
                or type(trial['quantity']) is not int
                or trial['quantity']!=_quantity(trial['signal_anchor_close_usd'],trial['signal_anchor_volume_shares'])
                or not utc_time(trial['signal_anchor_ends_at'])<=_at(trial['signal_at'])<=_at(plan['planned_at'])
                or any(type(trial[policy]) is not bool for policy in POLICIES)):
            raise ValueError('invalid_shadow_followup_trial')


def _mark(plan, trial, bar):
    if bar is None:
        return dict(symbol=trial['symbol'], status='closed_bar_unavailable')
    target = _at(plan['target_at'])
    bar.validate(as_of=target+MARK_INTERVAL+MAX_RECEIPT_DELAY,session=_session(plan))
    if bar.symbol!=trial['symbol'] or bar.starts!=target or bar.feed!='iex':
        raise ValueError('shadow_mark_source_mismatch')
    start, end = Decimal(str(bar.open)), Decimal(str(bar.close))
    size = trial['quantity']
    if not size or _entry_per_share(start)*size>TRIAL_LIMIT_USD:
        return dict(symbol=trial['symbol'], status='position_size_unavailable')
    scenarios = {}
    gross = (end-start)*size
    for name,costs in SCENARIOS.items():
        commission_in, slippage_in = costs.components(start,size)
        commission_out, slippage_out = costs.components(end,size)
        commission = commission_in+commission_out
        slippage = slippage_in+slippage_out
        scenarios[name] = dict(cost_usd=float(commission+slippage),net_pnl_usd=float(gross-commission-slippage))
    return dict(symbol=trial['symbol'],status='priced',shares=size,open_usd=bar.open,close_usd=bar.close,
                reference=trial['reference'],aggressive=trial['aggressive'],scenarios=scenarios)


def _confirm(path, sealed, now):
    start = _at(sealed['content']['target_at'])
    if now.timestamp()<sealed['content']['planned_at']:
        raise ValueError('shadow_followup_clock_regressed')
    if not path.exists() and now<start:
        return _seal(path,dict(plan_sha256=sealed['sha256'],commit_observed_at=now.timestamp()))
    if not path.exists():
        return None
    receipt = read_sealed(path)
    content = receipt['content']
    if (content['plan_sha256']!=sealed['sha256']
            or not sealed['content']['planned_at']<=content['commit_observed_at']<start.timestamp()):
        raise ValueError('shadow_plan_confirmation_invalid')
    return receipt


def _price_payload(bar):
    return {**asdict(bar),'starts':bar.starts.isoformat(),'received_at':bar.received_at.isoformat()}


def _prices(rows, plan, no_later_than):
    target, session = _at(plan['target_at']), _session(plan)
    parsed = [Bar(**raw) for raw in rows]
    prices = {bar.symbol:bar for bar in parsed}
    if (len(prices)!=len(parsed) or prices.keys()-{t['symbol'] for t in plan['trials']}
            or any(bar.starts!=target or bar.feed!='iex' for bar in parsed)):
        raise ValueError('invalid_shadow_price_evidence')
    for bar in parsed:
        bar.validate(as_of=no_later_than, session=session)
    return prices


def _settle(*, client, path, sealed, at, clock):
    plan = sealed['content']
    _check_plan(plan,path)
    target = _at(plan['target_at'])
    end, deadline = target+MARK_INTERVAL, target+MARK_INTERVAL+MAX_RECEIPT_DELAY
    stem = path.name.split('.')[0]
    confirmation = _confirm(path.with_name(stem+'.receipt.json'),sealed,at)
    confirmation_sha = confirmation['sha256'] if confirmation else None
    result_path = path.with_name(stem+'.result.json')
    if result_path.exists():
        result = read_sealed(result_path)['content']
        if (result['plan_sha256']!=sealed['sha256'] or result['confirmation_sha256']!=confirmation_sha
                or not end<=_at(result['settled_at'])<=at or not confirmation and result['price_bars']):
            raise ValueError('shadow_result_plan_mismatch')
        prices = _prices(result['price_bars'],plan,min(deadline,_at(result['settled_at'])))
        if result['trials']!=[_mark(plan,trial,prices.get(trial['symbol'])) for trial in plan['trials']]:
            raise ValueError('shadow_result_replay_mismatch')
        return result
    if at<end:
        return None
    captures = path.with_name(stem+'.prices.json')
    prices = {}
    if captures.exists():
        saved = read_sealed(captures)['content']
        if (not confirmation or saved['plan_sha256']!=sealed['sha256']
                or saved['confirmation_sha256']!=confirmation_sha):
            raise ValueError('shadow_price_plan_mismatch')
        prices = _prices(saved['rows'],plan,min(deadline,at))
    symbols = {t['symbol'] for t in plan['trials']}
    missing = symbols-prices.keys()
    if confirmation and missing and at<=deadline:
        try:
            received = client.bars(sorted(missing),start=target,end=end)
        except (ProviderError,OSError):
            received = {}
        at = utc_time(clock())
        for symbol in sorted(missing):
            bar, *extra = [b for b in received.get(symbol,()) if isinstance(b,Bar) and b.starts==target] or [None]
            if bar is None or extra or bar.symbol!=symbol or bar.feed!='iex' or bar.received_at>deadline:
                continue
            try:
                bar.validate(as_of=at,session=_session(plan))
            except DataQualityError:
                continue
            prices[symbol] = bar
        if prices:
            _seal(captures,dict(plan_sha256=sealed['sha256'],confirmation_sha256=confirmation_sha,
                                rows=[_price_payload(b) for b in prices.values()]))
    if confirmation and symbols-prices.keys() and at<=deadline:
        return None
    result = dict(plan_sha256=sealed['sha256'],confirmation_sha256=confirmation_sha,
                  session_day=plan['session_day'],settled_at=at.timestamp(),
                  price_bars=[_price_payload(b) for b in prices.values()],
                  trials=[_mark(plan,trial,prices.get(trial['symbol'])) for trial in plan['trials']])
    _seal(result_path,result)
    return result


def _report(at, pending, results, source_ready):
    trials = [trial for result in results for trial in result['trials']]
    priced = [trial for trial in trials if trial['status']=='priced']
    policies = {}
    for policy in POLICIES:
        selected = [trial for trial in priced if trial[policy]]
        policies[policy] = dict(sampled_entries=len(selected),scenarios={name:dict(
            net_pnl_usd=round(sum(t['scenarios'][name]['net_pnl_usd'] for t in selected),6),
            cost_usd=round(sum(t['scenarios'][name]['cost_usd'] for t in selected),6)) for name in SCENARIOS})
    return dict(schema=1,mode='paper',scope='per_signal_closed_bar_cost_comparison',execution_enabled=False,
        generated_at=at.timestamp(), source_ready=source_ready, report_session_days=sorted({r['session_day'] for r in results}),
        status='collecting' if pending or results else 'waiting_for_registered_cohort',
        capital_usd=CAPITAL_USD,pending_cohorts=pending,settled_cohorts=len(results),priced_trials=len(priced),
        missing_trials=sum(t['status']=='closed_bar_unavailable' for t in trials),
        size_refusals=sum(t['status']=='position_size_unavailable' for t in trials),policies=policies)


def run_once(*, client, source, analysis, directory, clock=None):
    clock = clock or (lambda:datetime.now(timezone.utc))
    directory,analysis = Path(directory).absolute(),Path(analysis)
    with _exclusive(directory/'shadow-followup'):
        sessions = sorted(p for p in directory.iterdir() if p.is_dir() and re.fullmatch(r'\d{4}-\d{2}-\d{2}',p.name))[-2:]
        results = []
        pending = 0
        for day in sessions:
            if day.is_symlink():
                raise ValueError('shadow_followup_session_link_refused')
            for path in sorted(day.glob('*.plan.json')):
                sealed = read_sealed(path)
                result = _settle(client=client,path=path,sealed=sealed,at=utc_time(clock()),clock=clock)
                if result is None:
                    pending += 1
                else:
                    results.append(result)
        now = utc_time(clock())
        current_day = now.astimezone(ZoneInfo('America/New_York')).date().isoformat()
        next_grid = (int(now.timestamp())//900+1)*900
        source_ready = True
        if not (directory/current_day/(str(next_grid)+'.plan.json')).is_file():
            try:
                plan = _plan(source,analysis,now)
            except (OSError,ValueError,MonitorError,ProviderError,sqlite3.Error,KeyError,TypeError):
                plan,source_ready = None,False
            if plan is not None:
                parent = directory/plan['session_day']
                if parent.is_symlink():
                    raise ValueError('shadow_followup_session_link_refused')
                parent.mkdir(exist_ok=True)
                stem = str(int(plan['target_at']))
                path = parent/(stem+'.plan.json')
                if not path.exists():
                    _check_plan(plan,path)
                    sealed = _seal(path,plan)
                    _confirm(parent/(stem+'.receipt.json'),sealed,utc_time(clock()))
                    pending += 1
        return _report(utc_time(clock()),pending,results,source_ready)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for item in ('source','analysis','directory','publish'):
        parser.add_argument('--'+item,required=True)
    args = parser.parse_args()
    try:
        report = run_once(client=AlpacaDataClient.from_environment(max_pages=3),source=args.source,
                          analysis=args.analysis,directory=args.directory)
        _publish(args.publish,report)
        print(json.dumps(dict(status=report['status'],pending_cohorts=report['pending_cohorts'],
                              priced_trials=report['priced_trials'],orders_submitted=0),sort_keys=True),flush=True)
        return 0
    except Exception as error:
        print(json.dumps(dict(status='shadow_followup_unavailable',error_type=type(error).__name__,
                              orders_submitted=0),sort_keys=True),flush=True)
        return 1


if __name__=='__main__':
    raise SystemExit(main())
