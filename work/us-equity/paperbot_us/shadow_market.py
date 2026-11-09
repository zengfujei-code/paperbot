"""Publish the closed IEX bars underlying the current audited shadow decisions."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
import math
from pathlib import Path
import sqlite3

from .data import Bar, utc_time
from .monitor import ObservationArchive, _hash, _publish
from .replay_bridge import identity, regular_bytes, strict_json
from .shadow import _summary, replay_decision


def _chart(archive, analysis, now):
    value = strict_json(regular_bytes(analysis, 65536))
    generated = value.get('generated_at')
    if (value.get('schema') != 1 or value.get('mode') != 'paper'
            or value.get('phase') != 'shadow' or value.get('status') != 'analyzing'
            or value.get('execution_enabled') is not False or type(generated) not in (int, float)
            or not math.isfinite(generated) or not 0 <= now.timestamp() - generated <= 75):
        raise ValueError('current shadow summary required')

    decisions = value.get('decisions')
    if not isinstance(decisions, list) or not 1 <= len(decisions) <= 3:
        raise ValueError('bounded decision summary required')
    expected = {identity(row['identity']): row for row in decisions}
    if len(expected) != len(decisions):
        raise ValueError('duplicate decision identity')
    anchor = identity(value['audit_sha256'])

    journal = ObservationArchive(archive)
    if journal.path.is_symlink() or not journal.path.is_file():
        raise ValueError('private observation archive required')
    matches = {}
    with closing(sqlite3.connect(journal.path.as_uri() + '?mode=ro', uri=True, timeout=3)) as db:
        db.execute('BEGIN')
        _, sequence, head = journal._head(db)
        # Current decisions can be reused within a bar. Walk a bounded suffix
        # from the committed head, rather than fetching an unauthenticated row
        # by symbol or reading the entire private journal on each refresh.
        for seq, payload, previous, digest in db.execute(
            'SELECT seq,payload,previous_digest,digest FROM observations ORDER BY seq DESC LIMIT 128'
        ):
            if (seq != sequence or digest != head or len(payload) > 16384
                    or _hash(previous + '\0' + payload) != digest):
                raise ValueError('market projection source integrity failure')
            sequence -= 1
            head = previous
            record = strict_json(payload)
            key = record.get('identity')
            if key in expected:
                if key in matches or record.get('kind') != 'decision' or _summary(record) != expected[key]:
                    raise ValueError('market projection summary mismatch')
                matches[key] = (record, digest)
        if set(matches) != set(expected) or anchor not in {seal for _, seal in matches.values()}:
            raise ValueError('current decisions not bound to the archive')

    series = {}
    for record, _ in matches.values():
        if record['reason'] != 'rules_evaluated':
            continue
        replay_decision(record)
        bars = tuple(Bar(**row) for row in record['input_bars'])
        if (not 2 <= len(bars) <= 26 or any(bar.feed != 'iex' for bar in bars)
                or record['symbol'] in series):
            raise ValueError('unsupported chart inputs')
        series[record['symbol']] = [[bar.ends.timestamp(), bar.open, bar.high, bar.low, bar.close, bar.volume]
                                    for bar in bars]
    return dict(schema=1, analysis_sha256=anchor, analysis_generated_at=generated, series=series)


def publish_market(archive, analysis, publish, *, now=None):
    archive, analysis, publish = map(Path, (archive, analysis, publish))
    if publish.resolve() in {archive.resolve(), analysis.resolve()}:
        raise ValueError('market output overlaps source')
    now = datetime.now(timezone.utc) if now is None else utc_time(now)
    try:
        result = _chart(archive, analysis, now)
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError, RuntimeError, sqlite3.Error):
        result = dict(schema=1, analysis_sha256=None, analysis_generated_at=None, series={})
    _publish(publish, result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('archive', 'analysis', 'publish'):
        parser.add_argument('--' + name, required=True)
    args = parser.parse_args()
    try:
        publish_market(args.archive, args.analysis, args.publish)
    except (OSError, ValueError, RuntimeError):
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
