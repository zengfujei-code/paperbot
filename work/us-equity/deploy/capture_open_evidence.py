#!/usr/bin/env python3
"""Publish a bounded, public-safe snapshot of the first regular-session cycle."""
from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

MAX_BYTES = 65536


def _read(path: Path) -> dict:
    if path.is_symlink():
        raise ValueError("evidence source link refused")
    with path.open("rb") as handle:
        raw = handle.read(MAX_BYTES + 1)
    if len(raw) > MAX_BYTES:
        raise ValueError("evidence source too large")

    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate evidence field")
            result[key] = value
        return result

    def constant(_value):
        raise ValueError("nonfinite evidence number")

    value = json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)
    if not isinstance(value, dict):
        raise ValueError("evidence object required")
    return value


def _pilot(value: dict) -> dict:
    fields = (
        "status",
        "generated_at",
        "accounting_ok",
        "execution_authorized",
        "execution_enabled",
        "live_authorized",
        "equity_usd",
        "cash_usd",
        "profit_usd",
        "positions_count",
        "open_orders_count",
        "entries_used_today",
        "max_daily_entries",
        "review_cursor_sequence",
        "review_head_sequence",
        "review_backlog",
        "reconciliation_status",
        "reconciliation_findings",
        "holdings",
        "open_orders",
        "recent_trades",
    )
    return {name: value.get(name) for name in fields}


def _model(value: dict) -> dict:
    rows = value.get("decisions")
    decisions = []
    if isinstance(rows, list):
        for row in rows[:3]:
            if not isinstance(row, dict):
                continue
            decisions.append(
                {
                    name: row.get(name)
                    for name in (
                        "symbol",
                        "action",
                        "final_action",
                        "bar_ends_at",
                        "reviewed_at",
                        "input_current_at_review",
                        "vetoes",
                    )
                }
            )
    return {
        "status": value.get("status"),
        "generated_at": value.get("generated_at"),
        "attempts_today": value.get("attempts_today"),
        "daily_limit": value.get("daily_limit"),
        "decisions": decisions,
    }


def _analysis(value: dict) -> dict:
    rows = value.get("decisions")
    decisions = []
    if isinstance(rows, list):
        for row in rows[:3]:
            if not isinstance(row, dict):
                continue
            decisions.append(
                {
                    name: row.get(name)
                    for name in (
                        "symbol",
                        "generated_at",
                        "bar_ends_at",
                        "entry_candidate",
                        "exit_candidate",
                        "reason",
                    )
                }
            )
    return {
        "status": value.get("status"),
        "generated_at": value.get("generated_at"),
        "decisions": decisions,
    }


def _scan(value: dict) -> dict:
    scan = value.get("scan")
    if not isinstance(scan, dict):
        return {}
    return {
        name: scan.get(name)
        for name in ("status", "as_of", "pool_size", "checked_count", "candidate_count")
    }


def _publish(path: Path, value: dict) -> None:
    raw = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode()
    if len(raw) > MAX_BYTES:
        raise ValueError("evidence output too large")
    temporary = path.with_name(path.name + "." + os.urandom(8).hex() + ".tmp")
    fd = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        0o644,
    )
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        if path.is_symlink():
            raise ValueError("evidence output link refused")
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pilot", type=Path, required=True)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--analysis", type=Path, required=True)
    parser.add_argument("--status", type=Path, required=True)
    parser.add_argument("--publish", type=Path, required=True)
    args = parser.parse_args()
    pilot = _read(args.pilot)
    model = _read(args.model)
    analysis = _read(args.analysis)
    status = _read(args.status)
    evidence = {
        "schema": 1,
        "mode": "paper",
        "phase": "market_open_evidence",
        "generated_at": time.time(),
        "pilot": _pilot(pilot),
        "model": _model(model),
        "analysis": _analysis(analysis),
        "scan": _scan(status),
    }
    _publish(args.publish, evidence)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
