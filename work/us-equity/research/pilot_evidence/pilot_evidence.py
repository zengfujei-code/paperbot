"""Preserve verified account evidence after each close and at paper authorization end."""

import argparse
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

from pilot_coverage import audit


APPROVED = datetime.fromisoformat('2026-10-25T13:42:54.847069+00:00')
EXPIRES = APPROVED+timedelta(days=30)
FINAL_RUN = datetime.fromisoformat('2026-11-24T13:50:00+00:00')


def _require(value, reason):
    if not value:
        raise ValueError(reason)


def _slot(now):
    if now >= FINAL_RUN:
        return 'authorization_end','authorization-end.json',FINAL_RUN
    zone = ZoneInfo('America/New_York')
    day = now.astimezone(zone).date()
    if not date(2026,11,12)<=day<=date(2026,11,23) or day.weekday()>=5:
        return None
    due = datetime.combine(day,time(17,5),zone).astimezone(timezone.utc)
    if now >= due:
        return 'after_close',f'{day}.json',due
    return None


def _canonical(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def _digest(value):
    return hashlib.sha256(_canonical(value)).hexdigest()


def _read_existing(path, kind, due):
    _require(path.is_file() and not path.is_symlink() and path.stat().st_size<=262144,
             'invalid_existing_report_file')
    value = json.loads(path.read_bytes())
    body = value['body']
    _require(value['sha256']==_digest(body) and body['schema']==1
             and body['kind']==kind and body['scheduled_at']==due.isoformat(),
             'existing_report_changed')
    return dict(status='retained',kind=kind,report_sha256=value['sha256'])


def _validate(evidence, now, due, kind):
    observed = datetime.fromisoformat(evidence['observed_at'])
    _require(evidence['mode']=='paper' and type(evidence['capital_usd']) is int and evidence['capital_usd']==10000
             and evidence['live_authorized'] is False and evidence['formal_strategy_accepted'] is False
             and datetime.fromisoformat(evidence['approved_at'])==APPROVED
             and datetime.fromisoformat(evidence['expires_at'])==EXPIRES
             and due<=observed<=now+timedelta(seconds=30)
             and evidence['authorization_elapsed'] is (kind=='authorization_end'),
             'paper_evidence_binding_mismatch')
    covered = len(evidence['near_close_observations'])
    missing = len(evidence['missing_close_days'])
    _require(covered+missing==evidence['completed_verified_calendar_sessions'],
             'inconsistent_close_coverage')
    return bool(covered and not missing and not evidence['unknown_calendar_days']
                and not evidence['disputed_calendar_days'])


def publish_due(directory, now, read_audit):
    _require(isinstance(now,datetime) and now.utcoffset() is not None,'aware_clock_required')
    slot = _slot(now)
    if slot is None:
        return dict(status='awaiting_window')
    kind,name,due = slot
    directory = Path(directory).absolute()
    _require(directory.resolve()==directory and directory.is_dir(),'private_report_directory_required')
    path = directory/name
    if path.exists() or path.is_symlink():
        return _read_existing(path,kind,due)

    evidence = read_audit(now)
    complete = _validate(evidence,now,due,kind)
    body = dict(schema=1,kind=kind,scheduled_at=due.isoformat(),session_coverage_complete=complete,
                evidence=evidence)
    report_sha = _digest(body)
    fd, staging_name = tempfile.mkstemp(prefix='.pilot-evidence-',dir=directory)
    staging = Path(staging_name)
    try:
        with os.fdopen(fd,'wb') as stream:
            stream.write(_canonical(dict(body=body,sha256=report_sha)))
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(staging,path)
        except FileExistsError:
            return _read_existing(path,kind,due)
        if os.name!='nt':
            parent_fd = os.open(directory,os.O_RDONLY|os.O_DIRECTORY)
            try:
                os.fsync(parent_fd)
            finally:
                os.close(parent_fd)
    finally:
        staging.unlink()
    return dict(status='written',kind=kind,report_sha256=report_sha)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output')
    parser.add_argument('--check',action='store_true')
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    try:
        _require(bool(args.output)!=args.check,'select_one_evidence_mode')
        if args.check:
            evidence = audit()
            result = dict(status='audit_verified',paper=evidence['mode']=='paper',
                          close_observations=len(evidence['near_close_observations']),
                          completed_sessions=evidence['completed_verified_calendar_sessions'],
                          reconciliation=evidence['latest_account']['reconciled'])
        else:
            result = publish_due(args.output,now,lambda _:audit())
    except Exception as error:
        print(json.dumps(dict(status='audit_unavailable',error_type=type(error).__name__)),flush=True)
        return 1
    print(json.dumps(result,sort_keys=True),flush=True)
    return 0


if __name__=='__main__':
    raise SystemExit(main())
